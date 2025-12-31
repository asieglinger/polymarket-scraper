mod api;
mod config;
mod db;
mod error;
mod processor;
mod ui;

use crate::api::{ClobWebSocket, Event, RtdsWebSocket, SubscriptionCommand, TokenMapping};
use crate::config::{Config, Token};
use crate::db::{create_writer, DatabaseReader, DbCommand};
use crate::processor::{ActivityProcessor, AlgoProcessor, MarketManager, OrderBookProcessor, PriceProcessor};
use crate::ui::{AppState, TerminalUi};
use clap::Parser;
use futures_util::FutureExt;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::signal;
use tokio::sync::{mpsc, Mutex, RwLock};
use tokio::time::{interval, Duration};
use tracing::{error, info, warn, Level};
use tracing_subscriber::FmtSubscriber;

#[tokio::main]
async fn main() -> error::Result<()> {
    // Parse CLI arguments
    let config = Config::parse();

    // Initialize logging - only show logs in headless mode to avoid corrupting TUI
    if config.headless {
        let log_level = match config.log_level.to_lowercase().as_str() {
            "trace" => Level::TRACE,
            "debug" => Level::DEBUG,
            "info" => Level::INFO,
            "warn" => Level::WARN,
            "error" => Level::ERROR,
            _ => Level::INFO,
        };

        let subscriber = FmtSubscriber::builder()
            .with_max_level(log_level)
            .with_target(false)
            .without_time()
            .finish();

        tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

        info!("Starting Polymarket Scraper");
        info!("Tokens: {}", config.tokens);
        info!("Database: {}", config.db);
        info!("Headless: {}", config.headless);
    } else {
        // Use a no-op subscriber for UI mode to completely silence all logs
        use tracing_subscriber::layer::SubscriberExt;
        let subscriber = tracing_subscriber::registry();
        tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");
    }

    // Get enabled tokens
    let enabled_tokens = config.enabled_tokens();
    if enabled_tokens.is_empty() {
        if config.headless {
            error!("No valid tokens specified");
        } else {
            eprintln!("Error: No valid tokens specified");
        }
        return Err(error::Error::Config("No valid tokens".to_string()));
    }

    if config.headless {
        info!("Enabled tokens: {:?}", enabled_tokens);
    }

    // Initialize database
    let (db_tx, mut db_writer) = create_writer(&config.db)?;
    if config.headless {
        info!("Database initialized: {}", config.db);
    }

    // Create event channel (events flow from WebSockets to processors)
    let (event_tx, mut event_rx) = mpsc::channel::<Event>(10000);

    // Create subscription channel for CLOB WebSocket
    let (subscription_tx, subscription_rx) = mpsc::channel::<SubscriptionCommand>(100);

    // Create shared subscribed tokens map
    let subscribed_tokens: Arc<RwLock<HashMap<String, TokenMapping>>> = Arc::new(RwLock::new(HashMap::new()));

    // Initialize market manager with subscription sender
    let mut market_manager = MarketManager::new(
        db_tx.clone(),
        enabled_tokens.iter().copied().collect(),
    );
    market_manager.set_subscription_tx(subscription_tx);
    let market_manager = Arc::new(market_manager);

    // Initialize processors
    let mut activity_processor = ActivityProcessor::new(db_tx.clone(), Arc::clone(&market_manager), config.db.clone());
    let mut price_processor = PriceProcessor::new(db_tx.clone(), Arc::clone(&market_manager));
    let mut orderbook_processor = OrderBookProcessor::new(db_tx.clone());

    // Get shared order book state for UI
    let shared_order_books = orderbook_processor.get_shared_order_books();

    // Initialize algo processor with shared order books and market manager
    let algo_processor = Arc::new(Mutex::new(AlgoProcessor::new(
        Arc::clone(&shared_order_books),
        Arc::clone(&market_manager),
    )));

    // Clone for tasks
    let market_manager_discovery = Arc::clone(&market_manager);
    let market_manager_ui = Arc::clone(&market_manager);

    // Spawn database writer task
    let db_handle = tokio::spawn(async move {
        db_writer.run().await;
    });

    // Spawn market discovery task
    let discovery_handle = tokio::spawn(async move {
        if let Err(e) = market_manager_discovery.run().await {
            error!("Market discovery error: {}", e);
        }
    });

    // Spawn RTDS WebSocket task (activity + crypto prices)
    let rtds_event_tx = event_tx.clone();
    let rtds_tokens = enabled_tokens.clone();
    let rtds_handle = tokio::spawn(async move {
        loop {
            let ws = RtdsWebSocket::new(rtds_event_tx.clone(), rtds_tokens.clone());
            match ws.connect_and_run().await {
                Ok(_) => {
                    warn!("RTDS WebSocket disconnected, reconnecting...");
                }
                Err(e) => {
                    error!("RTDS WebSocket error: {}, reconnecting in 5s...", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });

    // Spawn CLOB WebSocket task (order books)
    let clob_event_tx = event_tx.clone();
    let clob_subscribed_tokens = Arc::clone(&subscribed_tokens);
    let clob_handle = tokio::spawn(async move {
        // The WebSocket owns the receiver - we create it once
        let mut ws = ClobWebSocket::new(
            clob_event_tx.clone(),
            subscription_rx,
            clob_subscribed_tokens,
        );

        loop {
            match ws.connect_and_run().await {
                Ok(_) => {
                    warn!("CLOB WebSocket disconnected, reconnecting...");
                }
                Err(e) => {
                    error!("CLOB WebSocket error: {}, reconnecting in 5s...", e);
                    tokio::time::sleep(Duration::from_secs(5)).await;
                }
            }
        }
    });

    // Run terminal UI or headless mode
    if config.headless {
        info!("Running in headless mode");

        // Clone for event loop
        let algo_processor_headless = Arc::clone(&algo_processor);
        let enabled_tokens_headless: Vec<Token> = enabled_tokens.iter().copied().collect();

        // Process events
        let event_loop = tokio::spawn(async move {
            let mut algo_interval = interval(Duration::from_millis(500));

            loop {
                tokio::select! {
                    Some(event) = event_rx.recv() => {
                        processor::route_event(
                            event,
                            &mut activity_processor,
                            &mut price_processor,
                            &mut orderbook_processor,
                        )
                        .await;
                    }
                    _ = algo_interval.tick() => {
                        let mut algo = algo_processor_headless.lock().await;
                        algo.analyze(&enabled_tokens_headless).await;
                    }
                }
            }
        });

        // Wait for shutdown signal
        match signal::ctrl_c().await {
            Ok(()) => {
                info!("Received shutdown signal");
                // Print final P&L
                let algo = algo_processor.lock().await;
                info!("Final P&L: Realized=${:.2}, Live=${:.2}", algo.get_total_realized_pnl(), algo.get_total_live_pnl());
                for (token, state) in algo.get_trading_states() {
                    let win_rate = if state.markets_traded > 0 {
                        (state.markets_won as f64 / state.markets_traded as f64) * 100.0
                    } else {
                        0.0
                    };
                    info!(
                        "{}: Realized=${:.2}, Live=${:.2}, Markets={}, Won={} ({:.0}%)",
                        token,
                        state.realized_pnl,
                        state.live_pnl,
                        state.markets_traded,
                        state.markets_won,
                        win_rate
                    );
                }
            }
            Err(err) => {
                error!("Failed to listen for shutdown signal: {}", err);
            }
        }

        // Cleanup
        event_loop.abort();
    } else {
        // Terminal UI mode
        let mut terminal_ui = TerminalUi::new()?;
        let mut app_state = AppState::new(
            market_manager_ui.current_markets(),
            shared_order_books,
            Arc::clone(&algo_processor),
        );

        let db_reader = DatabaseReader::new(&config.db)?;

        let mut ui_interval = interval(Duration::from_millis(100));
        let mut algo_interval = interval(Duration::from_millis(500)); // Analyze every 500ms

        loop {
            // Check for quit
            if terminal_ui.handle_input(&mut app_state)? {
                break;
            }

            // Process pending events (non-blocking)
            while let Ok(event) = event_rx.try_recv() {
                match &event {
                    Event::Activity(activity) => {
                        // Determine token from slug
                        let token = slug_to_token(&activity.market_slug);
                        if let Some(token) = token {
                            app_state.add_activity(token, activity.clone());
                        }
                    }
                    Event::CryptoPrice(price) => {
                        let token = symbol_to_token(&price.symbol);
                        if let Some(token) = token {
                            app_state.update_price(token, price.price);
                        }
                    }
                    _ => {}
                }

                processor::route_event(
                    event,
                    &mut activity_processor,
                    &mut price_processor,
                    &mut orderbook_processor,
                )
                .await;
            }

            // Run algo analysis periodically
            if algo_interval.tick().now_or_never().is_some() {
                let mut algo = algo_processor.lock().await;
                let tokens_vec: Vec<Token> = enabled_tokens.iter().copied().collect();
                algo.analyze(&tokens_vec).await;
            }

            // Update UI
            if !app_state.paused {
                let tokens_vec: Vec<Token> = enabled_tokens.iter().copied().collect();
                app_state.update_cache(&tokens_vec).await;
                app_state.db_size = db_reader.get_db_size();
                terminal_ui.draw(&app_state)?;
            }

            ui_interval.tick().await;
        }

        terminal_ui.restore()?;
    }

    info!("Shutting down...");

    // Send shutdown to database writer
    let _ = db_tx.send(DbCommand::Shutdown).await;

    // Abort tasks
    rtds_handle.abort();
    clob_handle.abort();
    discovery_handle.abort();

    // Wait for database to flush
    let _ = db_handle.await;

    info!("Shutdown complete");
    Ok(())
}

fn slug_to_token(slug: &str) -> Option<Token> {
    let s = slug.to_lowercase();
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

fn symbol_to_token(symbol: &str) -> Option<Token> {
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
