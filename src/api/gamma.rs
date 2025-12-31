use crate::api::types::{GammaEvent, GammaMarket, MarketInfo};
use crate::config::{urls, Token};
use crate::error::{Error, Result};
use chrono::{DateTime, Utc};
use reqwest::Client;
use tracing::{debug, info, warn};

pub struct GammaClient {
    client: Client,
}

impl GammaClient {
    pub fn new() -> Self {
        Self {
            client: Client::new(),
        }
    }

    /// Fetch all open events from Gamma API
    pub async fn fetch_open_events(&self) -> Result<Vec<GammaEvent>> {
        let url = format!(
            "{}/events?closed=false&order=startDate&ascending=true&limit=100",
            urls::GAMMA_API
        );

        debug!("Fetching events from: {}", url);

        let response = self.client.get(&url).send().await?;
        let events: Vec<GammaEvent> = response.json().await?;

        debug!("Fetched {} events", events.len());
        Ok(events)
    }

    /// Fetch a specific event by slug
    pub async fn fetch_event_by_slug(&self, slug: &str) -> Result<GammaEvent> {
        let url = format!("{}/events/slug/{}", urls::GAMMA_API, slug);

        debug!("Fetching event by slug: {}", slug);

        let response = self.client.get(&url).send().await?;

        if !response.status().is_success() {
            return Err(Error::MarketNotFound(slug.to_string()));
        }

        let event: GammaEvent = response.json().await?;
        Ok(event)
    }

    /// Find current and next 15-minute markets for a token
    pub async fn find_markets_for_token(&self, token: Token) -> Result<(Option<MarketInfo>, Option<MarketInfo>)> {
        let now = Utc::now().timestamp();

        // 15-minute markets: timestamps are on 15-minute boundaries (900 seconds)
        let interval: i64 = 900;

        // Current market: round down to nearest 15-minute boundary
        let current_start = (now / interval) * interval;
        let current_slug = format!("{}-{}", token.slug_pattern(), current_start);

        // Next market: current + 15 minutes
        let next_start = current_start + interval;
        let next_slug = format!("{}-{}", token.slug_pattern(), next_start);

        debug!("Looking for {} markets: current={}, next={}", token, current_slug, next_slug);

        let mut current_market: Option<MarketInfo> = None;
        let mut next_market: Option<MarketInfo> = None;

        // Fetch current market
        match self.fetch_event_by_slug(&current_slug).await {
            Ok(event) => {
                if let Some(market) = event.markets.first() {
                    if let Some(market_info) = self.parse_market(market, token) {
                        info!(
                            "Found current {} market: {} (ends at {})",
                            token,
                            market_info.slug,
                            DateTime::from_timestamp(market_info.end_time, 0)
                                .map(|dt| dt.to_string())
                                .unwrap_or_default()
                        );
                        current_market = Some(market_info);
                    }
                }
            }
            Err(e) => {
                debug!("Current {} market not found: {}", token, e);
            }
        }

        // Fetch next market
        match self.fetch_event_by_slug(&next_slug).await {
            Ok(event) => {
                if let Some(market) = event.markets.first() {
                    if let Some(market_info) = self.parse_market(market, token) {
                        debug!(
                            "Found next {} market: {} (starts at {})",
                            token,
                            market_info.slug,
                            DateTime::from_timestamp(market_info.start_time, 0)
                                .map(|dt| dt.to_string())
                                .unwrap_or_default()
                        );
                        next_market = Some(market_info);
                    }
                }
            }
            Err(e) => {
                debug!("Next {} market not found (may not be created yet): {}", token, e);
            }
        }

        if current_market.is_none() && next_market.is_none() {
            warn!("No {} markets found", token);
        }

        Ok((current_market, next_market))
    }

    /// Parse a GammaMarket into our internal MarketInfo
    fn parse_market(&self, market: &GammaMarket, token: Token) -> Option<MarketInfo> {
        let (token_up_id, token_down_id) = market.token_ids()?;

        let start_time = market.start_date.as_ref().and_then(|s| {
            DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.timestamp())
        })?;

        let end_time = market.end_date.as_ref().and_then(|s| {
            DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.timestamp())
        })?;

        Some(MarketInfo {
            slug: market.slug.clone(),
            token: token.as_str().to_string(),
            condition_id: market.condition_id.clone(),
            token_up_id,
            token_down_id,
            start_time,
            end_time,
            question: market.question.clone(),
        })
    }
}

impl Default for GammaClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_fetch_events() {
        let client = GammaClient::new();
        let events = client.fetch_open_events().await;
        assert!(events.is_ok());
    }
}
