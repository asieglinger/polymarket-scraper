use rusqlite::Connection;
use tracing::info;

pub fn initialize_database(conn: &Connection) -> rusqlite::Result<()> {
    info!("Initializing database schema");

    // Enable WAL mode for better concurrent access
    conn.execute_batch("PRAGMA journal_mode=WAL;")?;
    conn.execute_batch("PRAGMA synchronous=NORMAL;")?;
    conn.execute_batch("PRAGMA cache_size=10000;")?;
    conn.execute_batch("PRAGMA temp_store=MEMORY;")?;

    // Create markets table
    conn.execute(
        "CREATE TABLE IF NOT EXISTS markets (
            id INTEGER PRIMARY KEY,
            slug TEXT UNIQUE NOT NULL,
            token TEXT NOT NULL,
            condition_id TEXT NOT NULL,
            token_up_id TEXT NOT NULL,
            token_down_id TEXT NOT NULL,
            start_time INTEGER NOT NULL,
            end_time INTEGER NOT NULL,
            price_to_beat REAL,
            resolution TEXT,
            final_price REAL,
            created_at INTEGER DEFAULT (unixepoch())
        )",
        [],
    )?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_markets_token ON markets(token)",
        [],
    )?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_markets_end_time ON markets(end_time)",
        [],
    )?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_markets_slug ON markets(slug)",
        [],
    )?;

    // Create activity table
    conn.execute(
        "CREATE TABLE IF NOT EXISTS activity (
            id INTEGER PRIMARY KEY,
            market_id INTEGER NOT NULL REFERENCES markets(id),
            username TEXT NOT NULL,
            action TEXT NOT NULL,
            side TEXT NOT NULL,
            shares REAL NOT NULL,
            price_cents INTEGER NOT NULL,
            total_usd REAL NOT NULL,
            timestamp INTEGER NOT NULL,
            tx_hash TEXT UNIQUE,
            created_at INTEGER DEFAULT (unixepoch())
        )",
        [],
    )?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_activity_market ON activity(market_id)",
        [],
    )?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_activity_timestamp ON activity(timestamp)",
        [],
    )?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_activity_username ON activity(username)",
        [],
    )?;

    // Create orderbook_snapshots table
    conn.execute(
        "CREATE TABLE IF NOT EXISTS orderbook_snapshots (
            id INTEGER PRIMARY KEY,
            market_id INTEGER NOT NULL REFERENCES markets(id),
            side TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            bids JSON NOT NULL,
            asks JSON NOT NULL,
            created_at INTEGER DEFAULT (unixepoch())
        )",
        [],
    )?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_orderbook_market ON orderbook_snapshots(market_id)",
        [],
    )?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_orderbook_timestamp ON orderbook_snapshots(timestamp)",
        [],
    )?;

    // Create price_feed table
    conn.execute(
        "CREATE TABLE IF NOT EXISTS price_feed (
            id INTEGER PRIMARY KEY,
            token TEXT NOT NULL,
            price REAL NOT NULL,
            source TEXT NOT NULL,
            timestamp INTEGER NOT NULL,
            created_at INTEGER DEFAULT (unixepoch())
        )",
        [],
    )?;

    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_price_token ON price_feed(token)",
        [],
    )?;
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_price_timestamp ON price_feed(timestamp)",
        [],
    )?;

    info!("Database schema initialized successfully");
    Ok(())
}
