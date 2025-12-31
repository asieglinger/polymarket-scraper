use crate::api::types::{
    ClobSubscription, ClobWsMessage, Event, OrderBookLevel, OrderBookSnapshotEvent,
    OrderBookUpdateEvent,
};
use crate::config::Token;
use crate::config::urls;
use crate::error::{Error, Result};
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tokio::time::{interval, Duration};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

/// Tracks which token IDs belong to which market and side
#[derive(Debug, Clone)]
pub struct TokenMapping {
    pub market_id: i64,
    pub side: String, // "UP" or "DOWN"
    pub token: Token,
}

/// Command to add new subscriptions
#[derive(Debug, Clone)]
pub struct SubscriptionCommand {
    pub token_up_id: String,
    pub token_down_id: String,
    pub market_id: i64,
    pub token: Token,
}

pub struct ClobWebSocket {
    event_tx: mpsc::Sender<Event>,
    subscribed_tokens: Arc<RwLock<HashMap<String, TokenMapping>>>,
    subscription_rx: mpsc::Receiver<SubscriptionCommand>,
}

impl ClobWebSocket {
    pub fn new(
        event_tx: mpsc::Sender<Event>,
        subscription_rx: mpsc::Receiver<SubscriptionCommand>,
        subscribed_tokens: Arc<RwLock<HashMap<String, TokenMapping>>>,
    ) -> Self {
        Self {
            event_tx,
            subscribed_tokens,
            subscription_rx,
        }
    }

    /// Add tokens to the internal mapping
    async fn add_tokens_to_mapping(&self, cmd: &SubscriptionCommand) {
        let mut tokens = self.subscribed_tokens.write().await;
        tokens.insert(
            cmd.token_up_id.clone(),
            TokenMapping {
                market_id: cmd.market_id,
                side: "UP".to_string(),
                token: cmd.token,
            },
        );
        tokens.insert(
            cmd.token_down_id.clone(),
            TokenMapping {
                market_id: cmd.market_id,
                side: "DOWN".to_string(),
                token: cmd.token,
            },
        );
    }

    pub async fn connect_and_run(&mut self) -> Result<()> {
        info!("Connecting to CLOB WebSocket: {}", urls::WS_CLOB);

        let (ws_stream, _) = connect_async(urls::WS_CLOB).await?;
        let (mut write, mut read) = ws_stream.split();

        // Get initial subscriptions
        let token_ids: Vec<String> = {
            let tokens = self.subscribed_tokens.read().await;
            tokens.keys().cloned().collect()
        };

        if !token_ids.is_empty() {
            let sub = ClobSubscription {
                assets_ids: token_ids.clone(),
                sub_type: "market".to_string(),
            };
            let msg = serde_json::to_string(&sub)?;
            write.send(Message::Text(msg.into())).await?;
            info!("Subscribed to {} tokens initially", token_ids.len());
        } else {
            info!("CLOB WebSocket connected, waiting for subscriptions...");
        }

        // Set up ping interval (every 10 seconds)
        let mut ping_interval = interval(Duration::from_secs(10));

        loop {
            tokio::select! {
                // Handle incoming messages
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            if let Err(e) = self.handle_message(&text).await {
                                warn!("Failed to handle CLOB message: {}", e);
                            }
                        }
                        Some(Ok(Message::Ping(data))) => {
                            if let Err(e) = write.send(Message::Pong(data)).await {
                                error!("Failed to send pong: {}", e);
                            }
                        }
                        Some(Ok(Message::Close(_))) => {
                            warn!("CLOB WebSocket closed by server");
                            return Err(Error::ConnectionClosed);
                        }
                        Some(Err(e)) => {
                            error!("CLOB WebSocket error: {}", e);
                            return Err(e.into());
                        }
                        None => {
                            warn!("CLOB WebSocket stream ended");
                            return Err(Error::ConnectionClosed);
                        }
                        _ => {}
                    }
                }

                // Handle new subscription commands
                cmd = self.subscription_rx.recv() => {
                    if let Some(cmd) = cmd {
                        info!("Received subscription command for {} market (up={}, down={})",
                            cmd.token, cmd.token_up_id, cmd.token_down_id);

                        // Add to mapping
                        self.add_tokens_to_mapping(&cmd).await;

                        // Send subscription to server
                        let sub = ClobSubscription {
                            assets_ids: vec![cmd.token_up_id.clone(), cmd.token_down_id.clone()],
                            sub_type: "market".to_string(),
                        };
                        let msg = serde_json::to_string(&sub)?;
                        if let Err(e) = write.send(Message::Text(msg.into())).await {
                            error!("Failed to send subscription: {}", e);
                        } else {
                            info!("Subscribed to order books for {} (up={}, down={})",
                                cmd.token, cmd.token_up_id, cmd.token_down_id);
                        }
                    }
                }

                // Send PING heartbeat
                _ = ping_interval.tick() => {
                    debug!("Sending CLOB PING");
                    if let Err(e) = write.send(Message::Text("PING".into())).await {
                        error!("Failed to send PING: {}", e);
                        return Err(e.into());
                    }
                }
            }
        }
    }

    async fn handle_message(&self, text: &str) -> Result<()> {
        // Ignore PONG responses
        if text == "PONG" {
            return Ok(());
        }

        let msg: ClobWsMessage = serde_json::from_str(text)?;

        match msg.event_type.as_deref() {
            Some("book") => {
                self.handle_book_snapshot(&msg).await?;
            }
            Some("price_change") => {
                self.handle_price_change(&msg).await?;
            }
            Some("last_trade_price") => {
                debug!("Last trade price update: {:?}", msg);
            }
            _ => {
                debug!("Unhandled CLOB event: {:?}", msg.event_type);
            }
        }

        Ok(())
    }

    async fn handle_book_snapshot(&self, msg: &ClobWsMessage) -> Result<()> {
        let asset_id = match &msg.asset_id {
            Some(id) => id,
            None => return Ok(()),
        };

        let mapping = {
            let tokens = self.subscribed_tokens.read().await;
            tokens.get(asset_id).cloned()
        };

        let mapping = match mapping {
            Some(m) => m,
            None => {
                debug!("Received book for unknown asset: {}", asset_id);
                return Ok(());
            }
        };

        let bids = msg.bids.clone().unwrap_or_default();
        let asks = msg.asks.clone().unwrap_or_default();

        let event = OrderBookSnapshotEvent {
            market_id: mapping.market_id,
            side: mapping.side.clone(),
            token_id: asset_id.clone(),
            bids,
            asks,
            timestamp: chrono::Utc::now().timestamp_millis(),
            token: Some(mapping.token),
        };

        info!(
            "Order book snapshot: {} {} - {} bids, {} asks",
            mapping.token,
            mapping.side,
            event.bids.len(),
            event.asks.len()
        );

        self.event_tx
            .send(Event::OrderBookSnapshot(event))
            .await
            .map_err(|_| Error::ChannelSend)?;

        Ok(())
    }

    async fn handle_price_change(&self, msg: &ClobWsMessage) -> Result<()> {
        let asset_id = match &msg.asset_id {
            Some(id) => id,
            None => return Ok(()),
        };

        // Look up the mapping to get token info
        let mapping = {
            let tokens = self.subscribed_tokens.read().await;
            tokens.get(asset_id).cloned()
        };

        if let (Some(price), Some(size), Some(side)) = (&msg.price, &msg.size, &msg.side) {
            let event = OrderBookUpdateEvent {
                token_id: asset_id.clone(),
                price: price.clone(),
                size: size.clone(),
                side: side.clone(),
                timestamp: chrono::Utc::now().timestamp_millis(),
                token: mapping.as_ref().map(|m| m.token),
                up_or_down: mapping.as_ref().map(|m| m.side.clone()),
            };

            debug!(
                "Order book update: {} {} {} @{}",
                asset_id, event.side, event.size, event.price
            );

            self.event_tx
                .send(Event::OrderBookUpdate(event))
                .await
                .map_err(|_| Error::ChannelSend)?;
        }

        Ok(())
    }
}

/// In-memory order book state
#[derive(Debug, Clone, Default)]
pub struct OrderBookState {
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
    pub last_update: i64,
}

impl OrderBookState {
    pub fn apply_snapshot(&mut self, bids: Vec<OrderBookLevel>, asks: Vec<OrderBookLevel>) {
        self.bids = bids;
        self.asks = asks;

        // Sort bids descending (highest price first)
        self.bids.sort_by(|a, b| {
            let pa: f64 = b.price.parse().unwrap_or(0.0);
            let pb: f64 = a.price.parse().unwrap_or(0.0);
            pa.partial_cmp(&pb).unwrap_or(std::cmp::Ordering::Equal)
        });

        // Sort asks ascending (lowest price first)
        self.asks.sort_by(|a, b| {
            let pa: f64 = a.price.parse().unwrap_or(0.0);
            let pb: f64 = b.price.parse().unwrap_or(0.0);
            pa.partial_cmp(&pb).unwrap_or(std::cmp::Ordering::Equal)
        });

        self.last_update = chrono::Utc::now().timestamp_millis();
    }

    pub fn apply_update(&mut self, side: &str, price: &str, size: &str) {
        let levels = if side == "bid" {
            &mut self.bids
        } else {
            &mut self.asks
        };

        let size_f: f64 = size.parse().unwrap_or(0.0);

        if size_f == 0.0 {
            // Remove level
            levels.retain(|l| l.price != price);
        } else {
            // Update or add level
            if let Some(level) = levels.iter_mut().find(|l| l.price == price) {
                level.size = size.to_string();
            } else {
                levels.push(OrderBookLevel {
                    price: price.to_string(),
                    size: size.to_string(),
                });
            }
        }

        // Sort bids descending, asks ascending by price
        if side == "bid" {
            levels.sort_by(|a, b| {
                let pa: f64 = b.price.parse().unwrap_or(0.0);
                let pb: f64 = a.price.parse().unwrap_or(0.0);
                pa.partial_cmp(&pb).unwrap_or(std::cmp::Ordering::Equal)
            });
        } else {
            levels.sort_by(|a, b| {
                let pa: f64 = a.price.parse().unwrap_or(0.0);
                let pb: f64 = b.price.parse().unwrap_or(0.0);
                pa.partial_cmp(&pb).unwrap_or(std::cmp::Ordering::Equal)
            });
        }

        self.last_update = chrono::Utc::now().timestamp_millis();
    }
}
