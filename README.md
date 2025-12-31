# Polymarket Crypto Scraper

Real-time data scraper for Polymarket's 15-minute crypto Up/Down prediction markets.

## Features

- **Live WebSocket Feeds**: Connects to Polymarket RTDS (activity, prices) and CLOB (order books)
- **Multi-Token Support**: BTC, ETH, SOL, XRP
- **SQLite Storage**: Persists all activity, prices, and order book snapshots
- **Terminal UI**: Live visualization with ratatui
- **Algo Trading**: Theoretical BUY-ONLY strategies modeled after successful traders

## Quick Start

### Pre-built Binary (macOS)

Download and run:
```bash
chmod +x polymarket-scraper
./polymarket-scraper
```

### Build from Source

Requires [Rust](https://rustup.rs/):
```bash
cargo build --release
./target/release/polymarket-scraper
```

## Usage

```bash
# Run with terminal UI (default)
./polymarket-scraper

# Run headless (logs only)
./polymarket-scraper --headless

# Track specific tokens
./polymarket-scraper --tokens btc,eth

# Custom database path
./polymarket-scraper --db /path/to/data.db
```

### Keyboard Controls (Terminal UI)

- `1-4`: Switch between BTC, ETH, SOL, XRP
- `Tab`: Cycle through tokens
- `p`: Pause/resume updates
- `q` or `Esc`: Quit

## How It Works

1. **Market Discovery**: Polls Gamma API to find active 15-minute markets
2. **Real-time Data**: Two WebSocket connections stream activity and order books
3. **Algo Analysis**: Strategies analyze order book imbalances and price levels
4. **Database**: All data persisted to SQLite for analysis

## Algo Strategies

Modeled after successful Polymarket traders (Account88888, etc.):

- **ValueBuyer**: Buy cheap shares (< 35¢)
- **WhaleFollower**: Follow large bid depth imbalances
- **EdgeHunter**: Find mispriced shares
- **HedgedArb**: Buy cheap side on extreme pricing (20/80 splits)

All strategies are **BUY-ONLY** - positions are held until market resolution where winners pay $1.00 and losers pay $0.

## Data Stored

- `markets`: Market metadata (slug, token IDs, end times)
- `activity`: All buy/sell activity with usernames
- `price_feed`: Binance and Chainlink price ticks
- `order_books`: Order book snapshots

## License

MIT
