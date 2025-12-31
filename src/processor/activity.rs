use crate::api::types::{ActivityEvent, Event};
use crate::db::DbCommand;
use crate::processor::market::MarketManager;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

/// Processes activity events from RTDS WebSocket
pub struct ActivityProcessor {
    db_tx: mpsc::Sender<DbCommand>,
    market_manager: Arc<MarketManager>,
    /// Track seen transaction hashes for deduplication
    seen_tx_hashes: HashSet<String>,
    /// Cache slug -> market_id mapping
    slug_to_id: HashMap<String, i64>,
    /// Database path for lookups
    db_path: String,
}

impl ActivityProcessor {
    pub fn new(db_tx: mpsc::Sender<DbCommand>, market_manager: Arc<MarketManager>, db_path: String) -> Self {
        Self {
            db_tx,
            market_manager,
            seen_tx_hashes: HashSet::new(),
            slug_to_id: HashMap::new(),
            db_path,
        }
    }

    /// Process an activity event
    pub async fn process(&mut self, activity: ActivityEvent) {
        // Deduplicate by tx_hash
        if let Some(ref tx_hash) = activity.tx_hash {
            if self.seen_tx_hashes.contains(tx_hash) {
                return;
            }
            self.seen_tx_hashes.insert(tx_hash.clone());
        }

        // Look up market ID (from cache or database)
        let (market_id, is_new) = self.lookup_market_id_with_flag(&activity.market_slug);

        if let Some(market_id) = market_id {
            // If this is a newly discovered market ID, notify MarketManager to trigger subscriptions
            if is_new {
                self.market_manager.set_market_db_id(&activity.market_slug, market_id).await;
            }

            info!(
                "{} {} {:.0} {} @{}¢ ${:.0}",
                activity.username,
                activity.action.to_uppercase(),
                activity.shares,
                activity.side,
                activity.price_cents,
                activity.total_usd
            );

            self.db_tx
                .send(DbCommand::InsertActivity(activity, market_id))
                .await
                .ok();
        } else {
            // Market not in cache, try to look it up from DB
            debug!(
                "Market not found for activity slug: {}",
                activity.market_slug
            );
        }

        // Periodically clean up old tx hashes to prevent unbounded memory growth
        if self.seen_tx_hashes.len() > 10000 {
            let to_remove: Vec<_> = self
                .seen_tx_hashes
                .iter()
                .take(5000)
                .cloned()
                .collect();
            for hash in to_remove {
                self.seen_tx_hashes.remove(&hash);
            }
        }
    }

    /// Look up market ID and return whether it was newly found (not in cache before)
    fn lookup_market_id_with_flag(&mut self, slug: &str) -> (Option<i64>, bool) {
        // Check cache first
        if let Some(&id) = self.slug_to_id.get(slug) {
            return (Some(id), false); // Was in cache
        }

        // Query database
        if let Ok(conn) = rusqlite::Connection::open(&self.db_path) {
            if let Ok(id) = conn.query_row(
                "SELECT id FROM markets WHERE slug = ?1",
                [slug],
                |row| row.get::<_, i64>(0),
            ) {
                self.slug_to_id.insert(slug.to_string(), id);
                return (Some(id), true); // Newly found
            }
        }

        (None, false)
    }
}

/// Route events to appropriate processors
pub async fn route_event(
    event: Event,
    activity_processor: &mut ActivityProcessor,
    price_processor: &mut super::price::PriceProcessor,
    orderbook_processor: &mut super::orderbook::OrderBookProcessor,
) {
    match event {
        Event::Activity(activity) => {
            activity_processor.process(activity).await;
        }
        Event::CryptoPrice(price) => {
            price_processor.process(price).await;
        }
        Event::OrderBookSnapshot(snapshot) => {
            orderbook_processor.process_snapshot(snapshot).await;
        }
        Event::OrderBookUpdate(update) => {
            orderbook_processor.process_update(update).await;
        }
        Event::MarketDiscovered(info) => {
            debug!("Market discovered: {}", info.slug);
        }
        Event::MarketResolved(market_id) => {
            debug!("Market resolved: {}", market_id);
        }
    }
}
