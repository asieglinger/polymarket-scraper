use crate::api::types::{ActivityEvent, CryptoPriceEvent, MarketInfo, OrderBookLevel};
use crate::error::Result;
use rusqlite::{params, Connection};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{debug, error, info, warn};

/// Commands that can be sent to the database writer
#[derive(Debug)]
pub enum DbCommand {
    InsertMarket(MarketInfo),
    InsertActivity(ActivityEvent, i64), // activity, market_id
    SetPriceToBeat { market_id: i64, price: f64 },
    SetResolution { market_id: i64, resolution: String, final_price: f64 },
    InsertOrderBookSnapshot {
        market_id: i64,
        side: String,
        bids: Vec<OrderBookLevel>,
        asks: Vec<OrderBookLevel>,
        timestamp: i64,
    },
    InsertPriceFeed(CryptoPriceEvent),
    Flush,
    Shutdown,
}

pub struct DatabaseWriter {
    conn: Arc<Mutex<Connection>>,
    rx: mpsc::Receiver<DbCommand>,
    // Buffers for batching
    activity_buffer: Vec<(ActivityEvent, i64)>,
    price_buffer: Vec<CryptoPriceEvent>,
    // Cache slug -> market_id mapping
    market_id_cache: HashMap<String, i64>,
}

impl DatabaseWriter {
    pub fn new(conn: Connection, rx: mpsc::Receiver<DbCommand>) -> Self {
        Self {
            conn: Arc::new(Mutex::new(conn)),
            rx,
            activity_buffer: Vec::new(),
            price_buffer: Vec::new(),
            market_id_cache: HashMap::new(),
        }
    }

    pub async fn run(&mut self) {
        info!("Database writer started");
        let mut flush_interval = interval(Duration::from_millis(100));

        loop {
            tokio::select! {
                Some(cmd) = self.rx.recv() => {
                    match cmd {
                        DbCommand::Shutdown => {
                            info!("Database writer shutting down");
                            self.flush_all();
                            break;
                        }
                        DbCommand::Flush => {
                            self.flush_all();
                        }
                        cmd => {
                            self.handle_command(cmd);
                        }
                    }

                    // Flush if buffers are getting large
                    if self.activity_buffer.len() >= 50 || self.price_buffer.len() >= 100 {
                        self.flush_all();
                    }
                }
                _ = flush_interval.tick() => {
                    self.flush_all();
                }
            }
        }

        info!("Database writer stopped");
    }

    fn handle_command(&mut self, cmd: DbCommand) {
        match cmd {
            DbCommand::InsertMarket(market) => {
                self.insert_market(market);
            }
            DbCommand::InsertActivity(activity, market_id) => {
                self.activity_buffer.push((activity, market_id));
            }
            DbCommand::SetPriceToBeat { market_id, price } => {
                self.set_price_to_beat(market_id, price);
            }
            DbCommand::SetResolution { market_id, resolution, final_price } => {
                self.set_resolution(market_id, &resolution, final_price);
            }
            DbCommand::InsertOrderBookSnapshot { market_id, side, bids, asks, timestamp } => {
                self.insert_orderbook_snapshot(market_id, &side, &bids, &asks, timestamp);
            }
            DbCommand::InsertPriceFeed(price) => {
                self.price_buffer.push(price);
            }
            _ => {}
        }
    }

    fn flush_all(&mut self) {
        self.flush_activity();
        self.flush_prices();
    }

    fn flush_activity(&mut self) {
        if self.activity_buffer.is_empty() {
            return;
        }

        let conn = self.conn.lock().unwrap();
        let activities: Vec<_> = self.activity_buffer.drain(..).collect();

        if let Err(e) = conn.execute("BEGIN", []) {
            error!("Failed to begin transaction: {}", e);
            return;
        }

        let mut inserted = 0;
        for (activity, market_id) in &activities {
            let result = conn.execute(
                "INSERT OR IGNORE INTO activity (market_id, username, action, side, shares, price_cents, total_usd, timestamp, tx_hash)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                params![
                    market_id,
                    activity.username,
                    activity.action,
                    activity.side,
                    activity.shares,
                    activity.price_cents,
                    activity.total_usd,
                    activity.timestamp,
                    activity.tx_hash,
                ],
            );

            match result {
                Ok(n) => inserted += n,
                Err(e) => warn!("Failed to insert activity: {}", e),
            }
        }

        if let Err(e) = conn.execute("COMMIT", []) {
            error!("Failed to commit activity transaction: {}", e);
        } else {
            debug!("Flushed {} activities ({} new)", activities.len(), inserted);
        }
    }

    fn flush_prices(&mut self) {
        if self.price_buffer.is_empty() {
            return;
        }

        let conn = self.conn.lock().unwrap();
        let prices: Vec<_> = self.price_buffer.drain(..).collect();

        if let Err(e) = conn.execute("BEGIN", []) {
            error!("Failed to begin transaction: {}", e);
            return;
        }

        for price in &prices {
            // Convert symbol to token name
            let token = symbol_to_token(&price.symbol);

            let result = conn.execute(
                "INSERT INTO price_feed (token, price, source, timestamp)
                 VALUES (?1, ?2, ?3, ?4)",
                params![token, price.price, price.source, price.timestamp],
            );

            if let Err(e) = result {
                warn!("Failed to insert price: {}", e);
            }
        }

        if let Err(e) = conn.execute("COMMIT", []) {
            error!("Failed to commit price transaction: {}", e);
        } else {
            debug!("Flushed {} prices", prices.len());
        }
    }

    fn insert_market(&mut self, market: MarketInfo) {
        let conn = self.conn.lock().unwrap();

        let result = conn.execute(
            "INSERT OR IGNORE INTO markets (slug, token, condition_id, token_up_id, token_down_id, start_time, end_time)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                market.slug,
                market.token,
                market.condition_id,
                market.token_up_id,
                market.token_down_id,
                market.start_time,
                market.end_time,
            ],
        );

        match result {
            Ok(_) => {
                // Get the market ID
                if let Ok(id) = conn.query_row(
                    "SELECT id FROM markets WHERE slug = ?1",
                    [&market.slug],
                    |row| row.get::<_, i64>(0),
                ) {
                    self.market_id_cache.insert(market.slug.clone(), id);
                    info!("Inserted market: {} (id={})", market.slug, id);
                }
            }
            Err(e) => warn!("Failed to insert market: {}", e),
        }
    }

    fn set_price_to_beat(&self, market_id: i64, price: f64) {
        let conn = self.conn.lock().unwrap();

        match conn.execute(
            "UPDATE markets SET price_to_beat = ?1 WHERE id = ?2",
            params![price, market_id],
        ) {
            Ok(_) => info!("Set price_to_beat={} for market_id={}", price, market_id),
            Err(e) => error!("Failed to set price_to_beat: {}", e),
        }
    }

    fn set_resolution(&self, market_id: i64, resolution: &str, final_price: f64) {
        let conn = self.conn.lock().unwrap();

        match conn.execute(
            "UPDATE markets SET resolution = ?1, final_price = ?2 WHERE id = ?3",
            params![resolution, final_price, market_id],
        ) {
            Ok(_) => info!(
                "Set resolution={}, final_price={} for market_id={}",
                resolution, final_price, market_id
            ),
            Err(e) => error!("Failed to set resolution: {}", e),
        }
    }

    fn insert_orderbook_snapshot(
        &self,
        market_id: i64,
        side: &str,
        bids: &[OrderBookLevel],
        asks: &[OrderBookLevel],
        timestamp: i64,
    ) {
        let conn = self.conn.lock().unwrap();

        let bids_json = serde_json::to_string(bids).unwrap_or_else(|_| "[]".to_string());
        let asks_json = serde_json::to_string(asks).unwrap_or_else(|_| "[]".to_string());

        match conn.execute(
            "INSERT INTO orderbook_snapshots (market_id, side, timestamp, bids, asks)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![market_id, side, timestamp, bids_json, asks_json],
        ) {
            Ok(_) => debug!(
                "Inserted orderbook snapshot for market_id={} side={}",
                market_id, side
            ),
            Err(e) => warn!("Failed to insert orderbook snapshot: {}", e),
        }
    }

    /// Get market ID by slug (from cache or database)
    pub fn get_market_id(&mut self, slug: &str) -> Option<i64> {
        // Check cache first
        if let Some(id) = self.market_id_cache.get(slug) {
            return Some(*id);
        }

        // Query database
        let conn = self.conn.lock().unwrap();
        if let Ok(id) = conn.query_row(
            "SELECT id FROM markets WHERE slug = ?1",
            [slug],
            |row| row.get::<_, i64>(0),
        ) {
            drop(conn);
            self.market_id_cache.insert(slug.to_string(), id);
            return Some(id);
        }

        None
    }
}

/// Create a database writer and return the command sender
pub fn create_writer(db_path: &str) -> Result<(mpsc::Sender<DbCommand>, DatabaseWriter)> {
    let conn = Connection::open(db_path)?;
    crate::db::schema::initialize_database(&conn)?;

    let (tx, rx) = mpsc::channel(1000);
    let writer = DatabaseWriter::new(conn, rx);

    Ok((tx, writer))
}

/// Convert Binance/Chainlink symbol to token name
fn symbol_to_token(symbol: &str) -> &str {
    let s = symbol.to_lowercase();
    if s.contains("btc") {
        "BTC"
    } else if s.contains("eth") {
        "ETH"
    } else if s.contains("sol") {
        "SOL"
    } else if s.contains("xrp") {
        "XRP"
    } else {
        symbol
    }
}

/// Query helper for reading data
pub struct DatabaseReader {
    conn: Connection,
}

impl DatabaseReader {
    pub fn new(db_path: &str) -> Result<Self> {
        let conn = Connection::open(db_path)?;
        Ok(Self { conn })
    }

    pub fn get_market_by_slug(&self, slug: &str) -> Option<(i64, Option<f64>)> {
        self.conn
            .query_row(
                "SELECT id, price_to_beat FROM markets WHERE slug = ?1",
                [slug],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<f64>>(1)?)),
            )
            .ok()
    }

    pub fn get_recent_activity(&self, market_id: i64, limit: usize) -> Vec<ActivityEvent> {
        let mut stmt = match self.conn.prepare(
            "SELECT username, action, side, shares, price_cents, total_usd, timestamp, tx_hash
             FROM activity WHERE market_id = ?1 ORDER BY timestamp DESC LIMIT ?2",
        ) {
            Ok(s) => s,
            Err(_) => return Vec::new(),
        };

        let rows = stmt.query_map(params![market_id, limit as i64], |row| {
            Ok(ActivityEvent {
                market_slug: String::new(), // Not needed for display
                username: row.get(0)?,
                action: row.get(1)?,
                side: row.get(2)?,
                shares: row.get(3)?,
                price_cents: row.get(4)?,
                total_usd: row.get(5)?,
                timestamp: row.get(6)?,
                tx_hash: row.get(7)?,
            })
        });

        match rows {
            Ok(iter) => iter.filter_map(|r| r.ok()).collect(),
            Err(_) => Vec::new(),
        }
    }

    pub fn get_activity_count(&self, market_id: i64) -> i64 {
        self.conn
            .query_row(
                "SELECT COUNT(*) FROM activity WHERE market_id = ?1",
                [market_id],
                |row| row.get(0),
            )
            .unwrap_or(0)
    }

    pub fn get_latest_price(&self, token: &str) -> Option<f64> {
        self.conn
            .query_row(
                "SELECT price FROM price_feed WHERE token = ?1 ORDER BY timestamp DESC LIMIT 1",
                [token],
                |row| row.get(0),
            )
            .ok()
    }

    pub fn get_db_size(&self) -> i64 {
        self.conn
            .query_row("SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()", [], |row| row.get(0))
            .unwrap_or(0)
    }
}
