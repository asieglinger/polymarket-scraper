use crate::api::types::OrderBook;
use crate::config::urls;
use crate::error::Result;
use reqwest::Client;
use tracing::debug;

pub struct ClobClient {
    client: Client,
}

impl ClobClient {
    pub fn new() -> Self {
        Self {
            client: Client::new(),
        }
    }

    /// Fetch order book for a specific token
    pub async fn fetch_order_book(&self, token_id: &str) -> Result<OrderBook> {
        let url = format!("{}/book?token_id={}", urls::CLOB_API, token_id);
        debug!("Fetching order book for token: {}", token_id);

        let response = self.client.get(&url).send().await?;
        let book: OrderBook = response.json().await?;

        debug!(
            "Received order book: {} bids, {} asks",
            book.bids.len(),
            book.asks.len()
        );

        Ok(book)
    }

    /// Fetch current price for a token
    pub async fn fetch_price(&self, token_id: &str, side: &str) -> Result<f64> {
        let url = format!(
            "{}/price?token_id={}&side={}",
            urls::CLOB_API, token_id, side
        );
        debug!("Fetching price for token: {} side: {}", token_id, side);

        let response = self.client.get(&url).send().await?;
        let text = response.text().await?;

        // Parse price from response
        let price: f64 = text.trim().parse().unwrap_or(0.0);
        Ok(price)
    }
}

impl Default for ClobClient {
    fn default() -> Self {
        Self::new()
    }
}
