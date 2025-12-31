use crate::api::types::{
    ActivityEvent, ActivityPayload, ChainlinkPricePayload, CryptoPriceEvent, CryptoPricePayload,
    Event, RtdsMessage, RtdsSubscription, RtdsSubscriptionItem,
};
use crate::config::{urls, Token};
use crate::error::{Error, Result};
use futures_util::{SinkExt, StreamExt};
use std::collections::HashSet;
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn};

pub struct RtdsWebSocket {
    event_tx: mpsc::Sender<Event>,
    enabled_tokens: HashSet<Token>,
}

impl RtdsWebSocket {
    pub fn new(event_tx: mpsc::Sender<Event>, enabled_tokens: HashSet<Token>) -> Self {
        Self {
            event_tx,
            enabled_tokens,
        }
    }

    pub async fn connect_and_run(&self) -> Result<()> {
        info!("Connecting to RTDS WebSocket: {}", urls::WS_RTDS);

        let (ws_stream, _) = connect_async(urls::WS_RTDS).await?;
        let (mut write, mut read) = ws_stream.split();

        // Subscribe to activity feed
        let activity_sub = RtdsSubscription {
            action: "subscribe".to_string(),
            subscriptions: vec![RtdsSubscriptionItem {
                topic: "activity".to_string(),
                sub_type: "trades".to_string(),
                filters: None,
            }],
        };
        let msg = serde_json::to_string(&activity_sub)?;
        write.send(Message::Text(msg.into())).await?;
        info!("Subscribed to activity feed");

        // Subscribe to Binance crypto prices
        let binance_symbols: Vec<&str> = self
            .enabled_tokens
            .iter()
            .map(|t| t.binance_symbol())
            .collect();
        let price_sub = RtdsSubscription {
            action: "subscribe".to_string(),
            subscriptions: vec![RtdsSubscriptionItem {
                topic: "crypto_prices".to_string(),
                sub_type: "update".to_string(),
                filters: Some(binance_symbols.join(",")),
            }],
        };
        let msg = serde_json::to_string(&price_sub)?;
        write.send(Message::Text(msg.into())).await?;
        info!("Subscribed to Binance crypto prices: {:?}", binance_symbols);

        // Subscribe to Chainlink prices for each token
        for token in &self.enabled_tokens {
            let chainlink_sub = RtdsSubscription {
                action: "subscribe".to_string(),
                subscriptions: vec![RtdsSubscriptionItem {
                    topic: "crypto_prices_chainlink".to_string(),
                    sub_type: "*".to_string(),
                    filters: Some(format!("{{\"symbol\":\"{}\"}}", token.chainlink_symbol())),
                }],
            };
            let msg = serde_json::to_string(&chainlink_sub)?;
            write.send(Message::Text(msg.into())).await?;
            info!("Subscribed to Chainlink prices for {}", token);
        }

        // Process incoming messages
        while let Some(msg) = read.next().await {
            match msg {
                Ok(Message::Text(text)) => {
                    if let Err(e) = self.handle_message(&text).await {
                        warn!("Failed to handle RTDS message: {}", e);
                    }
                }
                Ok(Message::Ping(data)) => {
                    if let Err(e) = write.send(Message::Pong(data)).await {
                        error!("Failed to send pong: {}", e);
                    }
                }
                Ok(Message::Close(_)) => {
                    warn!("RTDS WebSocket closed by server");
                    return Err(Error::ConnectionClosed);
                }
                Err(e) => {
                    error!("RTDS WebSocket error: {}", e);
                    return Err(e.into());
                }
                _ => {}
            }
        }

        Ok(())
    }

    async fn handle_message(&self, text: &str) -> Result<()> {
        let msg: RtdsMessage = serde_json::from_str(text)?;

        match (msg.topic.as_deref(), msg.msg_type.as_deref()) {
            (Some("activity"), Some("trades")) => {
                if let Some(payload) = msg.payload {
                    self.handle_activity(payload).await?;
                }
            }
            (Some("crypto_prices"), Some("update")) => {
                if let Some(payload) = msg.payload {
                    self.handle_crypto_price(payload).await?;
                }
            }
            (Some("crypto_prices_chainlink"), _) => {
                if let Some(payload) = msg.payload {
                    self.handle_chainlink_price(payload).await?;
                }
            }
            _ => {
                debug!("Unhandled RTDS message: {:?}", msg);
            }
        }

        Ok(())
    }

    async fn handle_activity(&self, payload: serde_json::Value) -> Result<()> {
        let activity: ActivityPayload = serde_json::from_value(payload)?;

        // Filter by enabled tokens
        let is_relevant = self.enabled_tokens.iter().any(|t| {
            activity.slug.to_lowercase().contains(t.slug_pattern())
        });

        if !is_relevant {
            return Ok(());
        }

        let price_cents = (activity.price * 100.0).round() as u32;
        let total_usd = activity.price * activity.size;

        let event = ActivityEvent {
            market_slug: activity.slug,
            username: activity.name.unwrap_or_else(|| "anonymous".to_string()),
            action: activity.side.to_lowercase(),
            side: activity.outcome.to_uppercase(),
            shares: activity.size,
            price_cents,
            total_usd,
            timestamp: activity.timestamp,
            tx_hash: activity.transaction_hash,
        };

        debug!(
            "Activity: {} {} {} {} @{}¢",
            event.username, event.action, event.shares, event.side, event.price_cents
        );

        self.event_tx
            .send(Event::Activity(event))
            .await
            .map_err(|_| Error::ChannelSend)?;

        Ok(())
    }

    async fn handle_crypto_price(&self, payload: serde_json::Value) -> Result<()> {
        let price_data: CryptoPricePayload = serde_json::from_value(payload)?;

        let event = CryptoPriceEvent {
            symbol: price_data.symbol,
            price: price_data.value,
            source: "binance".to_string(),
            timestamp: price_data.timestamp,
        };

        debug!(
            "Binance price: {} = ${:.2}",
            event.symbol, event.price
        );

        self.event_tx
            .send(Event::CryptoPrice(event))
            .await
            .map_err(|_| Error::ChannelSend)?;

        Ok(())
    }

    async fn handle_chainlink_price(&self, payload: serde_json::Value) -> Result<()> {
        let price_data: ChainlinkPricePayload = serde_json::from_value(payload)?;

        if let (Some(symbol), Some(price)) = (price_data.symbol, price_data.price) {
            let event = CryptoPriceEvent {
                symbol,
                price,
                source: "chainlink".to_string(),
                timestamp: price_data.timestamp.unwrap_or_else(|| {
                    chrono::Utc::now().timestamp_millis()
                }),
            };

            debug!(
                "Chainlink price: {} = ${:.2}",
                event.symbol, event.price
            );

            self.event_tx
                .send(Event::CryptoPrice(event))
                .await
                .map_err(|_| Error::ChannelSend)?;
        }

        Ok(())
    }
}
