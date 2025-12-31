# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build Commands

```bash
# Build (debug)
cargo build

# Build (release - optimized with LTO)
cargo build --release

# Run with default options (tracks BTC,ETH,SOL,XRP)
cargo run --release

# Run with specific tokens
cargo run --release -- --tokens btc,eth

# Run headless (no terminal UI)
cargo run --release -- --headless

# Run with custom database path
cargo run --release -- --db /path/to/data.db
```

## Architecture

This is a Rust application that scrapes real-time data from Polymarket's crypto Up/Down prediction markets (15-minute intervals). It connects to multiple data sources and stores everything in SQLite.

### Module Structure

- **api/** - External API clients and WebSocket handlers
  - `gamma.rs` - REST client for Gamma API (market discovery)
  - `clob.rs` - REST client for CLOB API (order books)
  - `ws_rtds.rs` - WebSocket for RTDS (real-time activity + crypto prices)
  - `ws_clob.rs` - WebSocket for CLOB (order book updates)
  - `types.rs` - All API request/response types and internal event types

- **processor/** - Event processing logic
  - `market.rs` - `MarketManager` discovers and tracks active markets via polling
  - `activity.rs` - Processes trading activity, routes events to processors
  - `price.rs` - Handles crypto price updates from Binance/Chainlink
  - `orderbook.rs` - Maintains order book state from snapshots and deltas

- **db/** - SQLite persistence
  - `schema.rs` - Table definitions (markets, activities, prices, order_books)
  - `writer.rs` - Async database writer using channel-based batching

- **ui/** - Terminal interface using ratatui/crossterm

### Data Flow

1. `MarketManager` polls Gamma API to discover new markets
2. Two WebSocket connections run concurrently:
   - RTDS WS: Streams trading activity and crypto prices
   - CLOB WS: Streams order book updates for tracked token IDs
3. Events flow through an mpsc channel to processors
4. Processors transform and batch data, sending `DbCommand`s to the writer
5. `DatabaseWriter` batches inserts for performance

### Key Types

- `Token` enum: BTC, ETH, SOL, XRP
- `Event` enum: Activity, CryptoPrice, OrderBookSnapshot, OrderBookUpdate, MarketDiscovered
- `DbCommand` enum: Commands sent to database writer for batched persistence
