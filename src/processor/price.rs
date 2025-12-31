use crate::api::types::CryptoPriceEvent;
use crate::config::Token;
use crate::db::DbCommand;
use crate::processor::market::MarketManager;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info};

/// Processes crypto price events and captures "price to beat"
pub struct PriceProcessor {
    db_tx: mpsc::Sender<DbCommand>,
    market_manager: Arc<MarketManager>,
    /// Latest price per token
    latest_prices: HashMap<Token, f64>,
    /// Prefer chainlink for 15-min markets
    prefer_chainlink: bool,
}

impl PriceProcessor {
    pub fn new(db_tx: mpsc::Sender<DbCommand>, market_manager: Arc<MarketManager>) -> Self {
        Self {
            db_tx,
            market_manager,
            latest_prices: HashMap::new(),
            prefer_chainlink: true, // 15-min markets use Chainlink
        }
    }

    /// Process a crypto price event
    pub async fn process(&mut self, price: CryptoPriceEvent) {
        let token = self.symbol_to_token(&price.symbol);

        if let Some(token) = token {
            // Update latest price
            self.latest_prices.insert(token, price.price);

            // Store in database (every tick as requested)
            self.db_tx
                .send(DbCommand::InsertPriceFeed(price.clone()))
                .await
                .ok();

            // Check if we need to capture price_to_beat
            self.check_price_to_beat(token, &price).await;
        }
    }

    /// Check if this price should be captured as "price to beat"
    async fn check_price_to_beat(&self, token: Token, price: &CryptoPriceEvent) {
        // For 15-min markets, prefer Chainlink prices
        if self.prefer_chainlink && price.source != "chainlink" {
            return;
        }

        // Check if market needs price_to_beat
        if self.market_manager.needs_price_to_beat(token).await {
            info!(
                "Capturing price_to_beat for {}: ${:.2} (source: {})",
                token, price.price, price.source
            );

            self.market_manager
                .set_price_to_beat(token, price.price)
                .await;
        }
    }

    /// Convert price symbol to token enum
    fn symbol_to_token(&self, symbol: &str) -> Option<Token> {
        let s = symbol.to_lowercase();

        if s.contains("btc") {
            Some(Token::Btc)
        } else if s.contains("eth") {
            Some(Token::Eth)
        } else if s.contains("sol") {
            Some(Token::Sol)
        } else if s.contains("xrp") {
            Some(Token::Xrp)
        } else {
            None
        }
    }

    /// Get the latest price for a token
    pub fn get_latest_price(&self, token: Token) -> Option<f64> {
        self.latest_prices.get(&token).copied()
    }

    /// Get all latest prices
    pub fn get_all_prices(&self) -> &HashMap<Token, f64> {
        &self.latest_prices
    }
}
