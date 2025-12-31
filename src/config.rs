use clap::Parser;
use std::collections::HashSet;

#[derive(Parser, Debug, Clone)]
#[command(name = "polymarket-scraper")]
#[command(about = "Real-time data scraper for Polymarket crypto Up/Down markets")]
pub struct Config {
    /// Tokens to track (comma-separated: btc,eth,sol,xrp)
    #[arg(short, long, default_value = "btc,eth,sol,xrp")]
    pub tokens: String,

    /// Database file path
    #[arg(short, long, default_value = "polymarket.db")]
    pub db: String,

    /// Run without terminal UI
    #[arg(long, default_value = "false")]
    pub headless: bool,

    /// Log level (trace, debug, info, warn, error)
    #[arg(short, long, default_value = "info")]
    pub log_level: String,
}

impl Config {
    pub fn enabled_tokens(&self) -> HashSet<Token> {
        self.tokens
            .split(',')
            .filter_map(|s| Token::from_str(s.trim()))
            .collect()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Token {
    Btc,
    Eth,
    Sol,
    Xrp,
}

impl Token {
    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "btc" | "bitcoin" => Some(Token::Btc),
            "eth" | "ethereum" => Some(Token::Eth),
            "sol" | "solana" => Some(Token::Sol),
            "xrp" => Some(Token::Xrp),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Token::Btc => "BTC",
            Token::Eth => "ETH",
            Token::Sol => "SOL",
            Token::Xrp => "XRP",
        }
    }

    pub fn slug_pattern(&self) -> &'static str {
        match self {
            Token::Btc => "btc-updown-15m",
            Token::Eth => "eth-updown-15m",
            Token::Sol => "sol-updown-15m",
            Token::Xrp => "xrp-updown-15m",
        }
    }

    pub fn binance_symbol(&self) -> &'static str {
        match self {
            Token::Btc => "btcusdt",
            Token::Eth => "ethusdt",
            Token::Sol => "solusdt",
            Token::Xrp => "xrpusdt",
        }
    }

    pub fn chainlink_symbol(&self) -> &'static str {
        match self {
            Token::Btc => "btc/usd",
            Token::Eth => "eth/usd",
            Token::Sol => "sol/usd",
            Token::Xrp => "xrp/usd",
        }
    }

    pub fn all() -> &'static [Token] {
        &[Token::Btc, Token::Eth, Token::Sol, Token::Xrp]
    }
}

impl std::fmt::Display for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

pub mod urls {
    pub const GAMMA_API: &str = "https://gamma-api.polymarket.com";
    pub const CLOB_API: &str = "https://clob.polymarket.com";
    pub const DATA_API: &str = "https://data-api.polymarket.com";
    pub const WS_RTDS: &str = "wss://ws-live-data.polymarket.com";
    pub const WS_CLOB: &str = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
}
