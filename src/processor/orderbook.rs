use crate::api::types::{OrderBookLevel, OrderBookSnapshotEvent, OrderBookUpdateEvent};
use crate::api::OrderBookState;
use crate::config::Token;
use crate::db::DbCommand;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tokio::time::{Duration, Instant};
use tracing::{debug, info};

/// Processes order book events and maintains in-memory state
pub struct OrderBookProcessor {
    db_tx: mpsc::Sender<DbCommand>,
    /// In-memory order books keyed by token_id
    order_books: HashMap<String, OrderBookState>,
    /// Token ID to (market_id, side, token) mapping
    token_mapping: HashMap<String, (i64, String, Token)>,
    /// Last snapshot time per token
    last_snapshot: HashMap<String, Instant>,
    /// Snapshot interval (5 seconds)
    snapshot_interval: Duration,
    /// Shared order book state for UI (Token -> (UP book, DOWN book))
    pub shared_order_books: Arc<RwLock<HashMap<Token, (OrderBookState, OrderBookState)>>>,
}

impl OrderBookProcessor {
    pub fn new(db_tx: mpsc::Sender<DbCommand>) -> Self {
        Self {
            db_tx,
            order_books: HashMap::new(),
            token_mapping: HashMap::new(),
            last_snapshot: HashMap::new(),
            snapshot_interval: Duration::from_secs(5),
            shared_order_books: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Get shared order books for UI
    pub fn get_shared_order_books(&self) -> Arc<RwLock<HashMap<Token, (OrderBookState, OrderBookState)>>> {
        Arc::clone(&self.shared_order_books)
    }

    /// Register a token for tracking
    pub fn register_token(&mut self, token_id: String, market_id: i64, side: String, token: Token) {
        info!("Registering token {} for {} {} (market_id={})", token_id, token, side, market_id);
        self.token_mapping.insert(token_id.clone(), (market_id, side, token));
        self.order_books.insert(token_id.clone(), OrderBookState::default());
        self.last_snapshot.insert(token_id, Instant::now());
    }

    /// Unregister a token
    pub fn unregister_token(&mut self, token_id: &str) {
        self.token_mapping.remove(token_id);
        self.order_books.remove(token_id);
        self.last_snapshot.remove(token_id);
    }

    /// Process a full order book snapshot
    pub async fn process_snapshot(&mut self, snapshot: OrderBookSnapshotEvent) {
        let token_id = &snapshot.token_id;

        // Get the crypto token from the event or from our mapping
        let crypto_token = snapshot.token.or_else(|| {
            self.token_mapping.get(token_id).map(|(_, _, t)| *t)
        });

        // Update in-memory state
        let book = if let Some(existing) = self.order_books.get_mut(token_id) {
            existing.apply_snapshot(snapshot.bids.clone(), snapshot.asks.clone());
            existing.clone()
        } else {
            // New token, create entry
            let mut book = OrderBookState::default();
            book.apply_snapshot(snapshot.bids.clone(), snapshot.asks.clone());
            self.order_books.insert(token_id.clone(), book.clone());

            // Also register if we have token info
            if let Some(token) = crypto_token {
                self.token_mapping.insert(
                    token_id.clone(),
                    (snapshot.market_id, snapshot.side.clone(), token),
                );
            }
            book
        };

        info!(
            "Order book snapshot for {:?} {}: {} bids, {} asks",
            crypto_token,
            snapshot.side,
            book.bids.len(),
            book.asks.len()
        );

        // Update shared state for UI
        if let Some(token) = crypto_token {
            let mut shared = self.shared_order_books.write().await;
            let (up_book, down_book) = shared.entry(token).or_insert_with(Default::default);
            if snapshot.side == "UP" {
                *up_book = book;
            } else {
                *down_book = book;
            }
        }

        // Store snapshot in database
        self.db_tx
            .send(DbCommand::InsertOrderBookSnapshot {
                market_id: snapshot.market_id,
                side: snapshot.side,
                bids: snapshot.bids,
                asks: snapshot.asks,
                timestamp: snapshot.timestamp,
            })
            .await
            .ok();

        self.last_snapshot.insert(token_id.clone(), Instant::now());
    }

    /// Process an incremental order book update
    pub async fn process_update(&mut self, update: OrderBookUpdateEvent) {
        let token_id = &update.token_id;

        // Get the crypto token from the event or from our mapping
        let crypto_token = update.token.or_else(|| {
            self.token_mapping.get(token_id).map(|(_, _, t)| *t)
        });
        let up_or_down = update.up_or_down.clone().or_else(|| {
            self.token_mapping.get(token_id).map(|(_, s, _)| s.clone())
        });

        // Update in-memory state
        if let Some(book) = self.order_books.get_mut(token_id) {
            book.apply_update(&update.side, &update.price, &update.size);

            // Update shared state for UI
            if let (Some(token), Some(side)) = (crypto_token, &up_or_down) {
                let mut shared = self.shared_order_books.write().await;
                let (up_book, down_book) = shared.entry(token).or_insert_with(Default::default);
                if side == "UP" {
                    *up_book = book.clone();
                } else {
                    *down_book = book.clone();
                }
            }
        }

        // Check if we should snapshot
        if let Some((market_id, side, _)) = self.token_mapping.get(token_id).cloned() {
            if let Some(last) = self.last_snapshot.get(token_id) {
                if last.elapsed() >= self.snapshot_interval {
                    self.take_snapshot(token_id, market_id, side).await;
                }
            }
        }
    }

    /// Take a snapshot of the current order book state
    async fn take_snapshot(&mut self, token_id: &str, market_id: i64, side: String) {
        if let Some(book) = self.order_books.get(token_id) {
            debug!(
                "Taking order book snapshot for {} (side={}): {} bids, {} asks",
                token_id,
                side,
                book.bids.len(),
                book.asks.len()
            );

            self.db_tx
                .send(DbCommand::InsertOrderBookSnapshot {
                    market_id,
                    side,
                    bids: book.bids.clone(),
                    asks: book.asks.clone(),
                    timestamp: chrono::Utc::now().timestamp_millis(),
                })
                .await
                .ok();

            self.last_snapshot.insert(token_id.to_string(), Instant::now());
        }
    }

    /// Get order book state for a token
    pub fn get_order_book(&self, token_id: &str) -> Option<&OrderBookState> {
        self.order_books.get(token_id)
    }

    /// Get all order books
    pub fn get_all_order_books(&self) -> &HashMap<String, OrderBookState> {
        &self.order_books
    }

    /// Force snapshot all order books (e.g., on shutdown)
    pub async fn snapshot_all(&mut self) {
        let snapshots: Vec<_> = self
            .token_mapping
            .iter()
            .map(|(token_id, (market_id, side, _token))| {
                (token_id.clone(), *market_id, side.clone())
            })
            .collect();

        for (token_id, market_id, side) in snapshots {
            self.take_snapshot(&token_id, market_id, side).await;
        }
    }
}
