use crate::api::{GammaClient, MarketInfo, SubscriptionCommand};
use crate::config::Token;
use crate::db::DbCommand;
use crate::error::Result;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tokio::time::{interval, Duration};
use tracing::{debug, error, info, warn};

/// Market state in its lifecycle
#[derive(Debug, Clone, PartialEq)]
pub enum MarketState {
    Pending,  // Not yet started
    Active,   // Currently running
    Resolved, // Ended
}

/// Extended market info with runtime state
#[derive(Debug, Clone)]
pub struct TrackedMarket {
    pub info: MarketInfo,
    pub state: MarketState,
    pub db_id: Option<i64>,
    pub price_to_beat: Option<f64>,
}

/// Manages market discovery and lifecycle
pub struct MarketManager {
    gamma_client: GammaClient,
    db_tx: mpsc::Sender<DbCommand>,
    /// Current market per token
    current_markets: Arc<RwLock<HashMap<Token, TrackedMarket>>>,
    /// Next market per token (pre-market)
    next_markets: Arc<RwLock<HashMap<Token, TrackedMarket>>>,
    /// Enabled tokens
    enabled_tokens: Vec<Token>,
    /// Sender for CLOB WebSocket subscriptions
    subscription_tx: Option<mpsc::Sender<SubscriptionCommand>>,
    /// Track which markets we've already sent subscriptions for
    subscribed_slugs: RwLock<std::collections::HashSet<String>>,
}

impl MarketManager {
    pub fn new(db_tx: mpsc::Sender<DbCommand>, enabled_tokens: Vec<Token>) -> Self {
        Self {
            gamma_client: GammaClient::new(),
            db_tx,
            current_markets: Arc::new(RwLock::new(HashMap::new())),
            next_markets: Arc::new(RwLock::new(HashMap::new())),
            enabled_tokens,
            subscription_tx: None,
            subscribed_slugs: RwLock::new(std::collections::HashSet::new()),
        }
    }

    /// Set the subscription sender for CLOB WebSocket
    pub fn set_subscription_tx(&mut self, tx: mpsc::Sender<SubscriptionCommand>) {
        self.subscription_tx = Some(tx);
    }

    /// Send subscription for a market if not already subscribed
    async fn send_subscription(&self, token: Token, info: &MarketInfo, db_id: i64) {
        // Check if already subscribed
        {
            let subscribed = self.subscribed_slugs.read().await;
            if subscribed.contains(&info.slug) {
                return;
            }
        }

        if let Some(tx) = &self.subscription_tx {
            let cmd = SubscriptionCommand {
                token_up_id: info.token_up_id.clone(),
                token_down_id: info.token_down_id.clone(),
                market_id: db_id,
                token,
            };

            if tx.send(cmd).await.is_ok() {
                info!(
                    "Sent order book subscription for {} market {} (db_id={})",
                    token, info.slug, db_id
                );
                let mut subscribed = self.subscribed_slugs.write().await;
                subscribed.insert(info.slug.clone());
            } else {
                error!("Failed to send subscription for {} market", token);
            }
        }
    }

    /// Get shared reference to current markets
    pub fn current_markets(&self) -> Arc<RwLock<HashMap<Token, TrackedMarket>>> {
        Arc::clone(&self.current_markets)
    }

    /// Get shared reference to next markets
    pub fn next_markets(&self) -> Arc<RwLock<HashMap<Token, TrackedMarket>>> {
        Arc::clone(&self.next_markets)
    }

    /// Run the market discovery loop
    pub async fn run(&self) -> Result<()> {
        info!("Starting market discovery for tokens: {:?}", self.enabled_tokens);

        // Initial discovery
        self.discover_markets().await;

        // Poll every 30 seconds
        let mut poll_interval = interval(Duration::from_secs(30));

        loop {
            poll_interval.tick().await;
            self.discover_markets().await;
            self.check_market_transitions().await;
        }
    }

    /// Discover markets for all enabled tokens
    async fn discover_markets(&self) {
        for token in &self.enabled_tokens {
            match self.gamma_client.find_markets_for_token(*token).await {
                Ok((current, next)) => {
                    if let Some(market_info) = current {
                        self.update_current_market(*token, market_info).await;
                    }
                    if let Some(market_info) = next {
                        self.update_next_market(*token, market_info).await;
                    }
                }
                Err(e) => {
                    error!("Failed to discover {} markets: {}", token, e);
                }
            }
        }
    }

    async fn update_current_market(&self, token: Token, info: MarketInfo) {
        let mut markets = self.current_markets.write().await;

        // Check if this is a new market
        if let Some(existing) = markets.get(&token) {
            if existing.info.slug == info.slug {
                return; // Same market, no update needed
            }
            debug!("Current {} market changed: {} -> {}", token, existing.info.slug, info.slug);
        }

        // Insert new market into database
        self.db_tx
            .send(DbCommand::InsertMarket(info.clone()))
            .await
            .ok();

        let tracked = TrackedMarket {
            info,
            state: MarketState::Active,
            db_id: None, // Will be set after DB insert
            price_to_beat: None,
        };

        info!("Tracking current {} market: {}", token, tracked.info.slug);
        markets.insert(token, tracked);
    }

    async fn update_next_market(&self, token: Token, info: MarketInfo) {
        let mut markets = self.next_markets.write().await;

        // Check if this is a new market
        if let Some(existing) = markets.get(&token) {
            if existing.info.slug == info.slug {
                return;
            }
            debug!("Next {} market changed: {} -> {}", token, existing.info.slug, info.slug);
        }

        // Insert new market into database (for pre-market tracking)
        self.db_tx
            .send(DbCommand::InsertMarket(info.clone()))
            .await
            .ok();

        let tracked = TrackedMarket {
            info,
            state: MarketState::Pending,
            db_id: None,
            price_to_beat: None,
        };

        info!("Tracking next {} market: {}", token, tracked.info.slug);
        markets.insert(token, tracked);
    }

    /// Check for market state transitions
    async fn check_market_transitions(&self) {
        let now = chrono::Utc::now().timestamp();

        // Check if any next markets should become current
        let mut promotions = Vec::new();

        {
            let next = self.next_markets.read().await;
            let current = self.current_markets.read().await;

            for (token, market) in next.iter() {
                if now >= market.info.start_time {
                    // Check if current market has ended
                    if let Some(curr) = current.get(token) {
                        if now >= curr.info.end_time {
                            promotions.push((*token, market.clone()));
                        }
                    } else {
                        promotions.push((*token, market.clone()));
                    }
                }
            }
        }

        // Promote next markets to current
        for (token, market) in promotions {
            info!(
                "Promoting {} market {} from next to current",
                token, market.info.slug
            );

            {
                let mut current = self.current_markets.write().await;

                // Mark old current market as resolved
                if let Some(old) = current.get(&token) {
                    if let Some(db_id) = old.db_id {
                        // Resolution will be determined by price comparison
                        debug!("Old {} market {} ended", token, old.info.slug);
                    }
                }

                // Promote new market
                let mut promoted = market.clone();
                promoted.state = MarketState::Active;
                current.insert(token, promoted);
            }

            // Remove from next markets
            {
                let mut next = self.next_markets.write().await;
                next.remove(&token);
            }
        }
    }

    /// Get market ID for a slug (looks in both current and next)
    pub async fn get_market_id_for_slug(&self, slug: &str) -> Option<i64> {
        // Check current markets
        {
            let current = self.current_markets.read().await;
            for market in current.values() {
                if market.info.slug == slug {
                    return market.db_id;
                }
            }
        }

        // Check next markets
        {
            let next = self.next_markets.read().await;
            for market in next.values() {
                if market.info.slug == slug {
                    return market.db_id;
                }
            }
        }

        None
    }

    /// Set database ID for a market and trigger order book subscription
    pub async fn set_market_db_id(&self, slug: &str, db_id: i64) {
        // Check current markets
        {
            let mut current = self.current_markets.write().await;
            for (token, market) in current.iter_mut() {
                if market.info.slug == slug {
                    market.db_id = Some(db_id);
                    let token = *token;
                    let info = market.info.clone();
                    drop(current); // Release lock before async operation
                    self.send_subscription(token, &info, db_id).await;
                    return;
                }
            }
        }

        // Check next markets
        {
            let mut next = self.next_markets.write().await;
            for (token, market) in next.iter_mut() {
                if market.info.slug == slug {
                    market.db_id = Some(db_id);
                    let token = *token;
                    let info = market.info.clone();
                    drop(next); // Release lock before async operation
                    self.send_subscription(token, &info, db_id).await;
                    return;
                }
            }
        }
    }

    /// Set price to beat for a market
    pub async fn set_price_to_beat(&self, token: Token, price: f64) -> Option<i64> {
        let mut current = self.current_markets.write().await;

        if let Some(market) = current.get_mut(&token) {
            if market.price_to_beat.is_none() {
                market.price_to_beat = Some(price);
                info!(
                    "Captured price_to_beat=${:.2} for {} market {}",
                    price, token, market.info.slug
                );

                if let Some(db_id) = market.db_id {
                    self.db_tx
                        .send(DbCommand::SetPriceToBeat {
                            market_id: db_id,
                            price,
                        })
                        .await
                        .ok();
                    return Some(db_id);
                }
            }
        }

        None
    }

    /// Check if a market needs price_to_beat capture
    pub async fn needs_price_to_beat(&self, token: Token) -> bool {
        let now = chrono::Utc::now().timestamp();
        let current = self.current_markets.read().await;

        if let Some(market) = current.get(&token) {
            // Market has started but doesn't have price_to_beat yet
            now >= market.info.start_time && market.price_to_beat.is_none()
        } else {
            false
        }
    }

    /// Get all token IDs that need order book subscriptions
    pub async fn get_subscription_token_ids(&self) -> Vec<(String, String, i64)> {
        let mut result = Vec::new();

        let current = self.current_markets.read().await;
        let next = self.next_markets.read().await;

        for market in current.values() {
            if let Some(db_id) = market.db_id {
                result.push((
                    market.info.token_up_id.clone(),
                    market.info.token_down_id.clone(),
                    db_id,
                ));
            }
        }

        for market in next.values() {
            if let Some(db_id) = market.db_id {
                result.push((
                    market.info.token_up_id.clone(),
                    market.info.token_down_id.clone(),
                    db_id,
                ));
            }
        }

        result
    }
}
