use serde::{Deserialize, Serialize};

// ============================================================================
// Gamma API Types (Market Discovery)
// ============================================================================

/// Event from Gamma API - we only parse the fields we need
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GammaEvent {
    pub id: String,
    pub slug: String,
    pub title: String,
    #[serde(default)]
    pub markets: Vec<GammaMarket>,
}

/// Market within an event - parse fields we need, ignore the rest
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GammaMarket {
    pub id: String,
    #[serde(default)]
    pub question: String,
    pub condition_id: String,
    #[serde(default)]
    pub slug: String,
    /// Outcomes is a JSON string like "[\"Up\", \"Down\"]"
    #[serde(default)]
    pub outcomes: String,
    #[serde(default)]
    pub outcome_prices: String,
    pub clob_token_ids: Option<String>,
    #[serde(default)]
    pub volume: String,
    #[serde(default)]
    pub liquidity: String,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    #[serde(default)]
    pub closed: bool,
}

impl GammaMarket {
    pub fn token_ids(&self) -> Option<(String, String)> {
        self.clob_token_ids.as_ref().and_then(|ids| {
            // Try parsing as JSON array first (e.g., "[\"token1\", \"token2\"]")
            if let Ok(parsed) = serde_json::from_str::<Vec<String>>(ids) {
                if parsed.len() == 2 {
                    return Some((parsed[0].clone(), parsed[1].clone()));
                }
            }
            // Fallback to comma-separated format
            let parts: Vec<&str> = ids.split(',').collect();
            if parts.len() == 2 {
                Some((parts[0].to_string(), parts[1].to_string()))
            } else {
                None
            }
        })
    }
}

// ============================================================================
// CLOB REST API Types
// ============================================================================

#[derive(Debug, Clone, Deserialize)]
pub struct OrderBook {
    pub asset_id: String,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
    pub timestamp: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OrderBookLevel {
    pub price: String,
    pub size: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PriceResponse {
    pub price: String,
}

// ============================================================================
// RTDS WebSocket Types (Activity + Prices)
// ============================================================================

#[derive(Debug, Clone, Serialize)]
pub struct RtdsSubscription {
    pub action: String,
    pub subscriptions: Vec<RtdsSubscriptionItem>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RtdsSubscriptionItem {
    pub topic: String,
    #[serde(rename = "type")]
    pub sub_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filters: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RtdsMessage {
    pub topic: Option<String>,
    #[serde(rename = "type")]
    pub msg_type: Option<String>,
    pub payload: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ActivityPayload {
    pub name: Option<String>,
    pub side: String,
    pub outcome: String,
    pub price: f64,
    pub size: f64,
    pub slug: String,
    pub timestamp: i64,
    #[serde(rename = "transactionHash")]
    pub transaction_hash: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CryptoPricePayload {
    pub symbol: String,
    pub value: f64,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChainlinkPricePayload {
    pub symbol: Option<String>,
    pub price: Option<f64>,
    pub timestamp: Option<i64>,
}

// ============================================================================
// CLOB WebSocket Types (Order Books)
// ============================================================================

#[derive(Debug, Clone, Serialize)]
pub struct ClobSubscription {
    pub assets_ids: Vec<String>,
    #[serde(rename = "type")]
    pub sub_type: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ClobWsMessage {
    pub event_type: Option<String>,
    pub asset_id: Option<String>,
    pub market: Option<String>,
    pub bids: Option<Vec<OrderBookLevel>>,
    pub asks: Option<Vec<OrderBookLevel>>,
    pub price: Option<String>,
    pub size: Option<String>,
    pub side: Option<String>,
    pub timestamp: Option<String>,
}

// ============================================================================
// Internal Event Types (for channel communication)
// ============================================================================

#[derive(Debug, Clone)]
pub enum Event {
    Activity(ActivityEvent),
    CryptoPrice(CryptoPriceEvent),
    OrderBookSnapshot(OrderBookSnapshotEvent),
    OrderBookUpdate(OrderBookUpdateEvent),
    MarketDiscovered(MarketInfo),
    MarketResolved(String), // market_id
}

#[derive(Debug, Clone)]
pub struct ActivityEvent {
    pub market_slug: String,
    pub username: String,
    pub action: String, // "buy" or "sell"
    pub side: String,   // "UP" or "DOWN"
    pub shares: f64,
    pub price_cents: u32,
    pub total_usd: f64,
    pub timestamp: i64,
    pub tx_hash: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CryptoPriceEvent {
    pub symbol: String,
    pub price: f64,
    pub source: String, // "binance" or "chainlink"
    pub timestamp: i64,
}

#[derive(Debug, Clone)]
pub struct OrderBookSnapshotEvent {
    pub market_id: i64,
    pub side: String, // "UP" or "DOWN"
    pub token_id: String,
    pub bids: Vec<OrderBookLevel>,
    pub asks: Vec<OrderBookLevel>,
    pub timestamp: i64,
    pub token: Option<crate::config::Token>, // Which crypto token this is for
}

#[derive(Debug, Clone)]
pub struct OrderBookUpdateEvent {
    pub token_id: String,
    pub price: String,
    pub size: String,
    pub side: String, // "bid" or "ask"
    pub timestamp: i64,
    pub token: Option<crate::config::Token>, // Which crypto token this is for
    pub up_or_down: Option<String>, // "UP" or "DOWN" - which side of the market
}

#[derive(Debug, Clone)]
pub struct MarketInfo {
    pub slug: String,
    pub token: String,
    pub condition_id: String,
    pub token_up_id: String,
    pub token_down_id: String,
    pub start_time: i64,
    pub end_time: i64,
    pub question: String,
}
