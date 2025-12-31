use crate::api::types::ActivityEvent;
use crate::api::OrderBookState;
use crate::config::Token;
use crate::processor::{AlgoProcessor, Signal, StrategyType, TrackedMarket, TheoreticalTrade};
use chrono::{DateTime, Local, Utc};
use crossterm::{
    event::{self, Event, KeyCode, KeyModifiers},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, Paragraph, Row, Table},
    Frame, Terminal,
};
use std::collections::HashMap;
use std::io::{self, Stdout};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};

/// Cached algo state for rendering (avoids async in render)
#[derive(Default, Clone)]
pub struct CachedAlgoState {
    pub signal: Signal,
    pub signal_strength: f64,
    pub active_strategy: Option<StrategyType>,
    pub position: Option<String>,
    pub realized_pnl: f64,     // P&L from resolved markets
    pub live_pnl: f64,         // Current market unrealized
    pub total_cost: f64,       // Money spent on current market
    pub markets_traded: u32,
    pub markets_won: u32,
    pub recent_trades: Vec<CachedTrade>,
}

/// Cached trade for display
#[derive(Default, Clone)]
pub struct CachedTrade {
    pub time: String,
    pub side: String,
    pub price_cents: u32,
    pub shares: f64,
    pub cost: f64,
    pub strategy: StrategyType,
}

impl Default for StrategyType {
    fn default() -> Self {
        StrategyType::ValueBuyer
    }
}

/// Cached order book state for rendering
#[derive(Default, Clone)]
pub struct CachedOrderBooks {
    pub up_book: OrderBookState,
    pub down_book: OrderBookState,
}

/// Application state for the TUI
pub struct AppState {
    pub selected_token: Token,
    pub show_all: bool,
    pub activities: HashMap<Token, Vec<ActivityEvent>>,
    pub order_books: Arc<RwLock<HashMap<Token, (OrderBookState, OrderBookState)>>>,
    pub prices: HashMap<Token, f64>,
    pub db_size: i64,
    pub start_time: Instant,
    pub paused: bool,
    pub current_markets: Arc<RwLock<HashMap<Token, TrackedMarket>>>,
    pub algo_processor: Arc<Mutex<AlgoProcessor>>,
    // Cached state for rendering (updated before draw)
    pub cached_algo: HashMap<Token, CachedAlgoState>,
    pub cached_order_books: HashMap<Token, CachedOrderBooks>,
}

impl AppState {
    pub fn new(
        current_markets: Arc<RwLock<HashMap<Token, TrackedMarket>>>,
        order_books: Arc<RwLock<HashMap<Token, (OrderBookState, OrderBookState)>>>,
        algo_processor: Arc<Mutex<AlgoProcessor>>,
    ) -> Self {
        Self {
            selected_token: Token::Btc,
            show_all: false,
            activities: HashMap::new(),
            order_books,
            prices: HashMap::new(),
            db_size: 0,
            start_time: Instant::now(),
            paused: false,
            current_markets,
            algo_processor,
            cached_algo: HashMap::new(),
            cached_order_books: HashMap::new(),
        }
    }

    pub fn add_activity(&mut self, token: Token, activity: ActivityEvent) {
        let activities = self.activities.entry(token).or_default();
        activities.insert(0, activity);
        if activities.len() > 100 {
            activities.truncate(100);
        }
    }

    pub fn update_price(&mut self, token: Token, price: f64) {
        self.prices.insert(token, price);
    }

    /// Update cached state from async sources (call before draw)
    pub async fn update_cache(&mut self, tokens: &[Token]) {
        // Update order books cache
        {
            let books = self.order_books.read().await;
            for token in tokens {
                if let Some((up, down)) = books.get(token) {
                    self.cached_order_books.insert(*token, CachedOrderBooks {
                        up_book: up.clone(),
                        down_book: down.clone(),
                    });
                }
            }
        }

        // Update algo cache
        {
            let algo = self.algo_processor.lock().await;
            let recent_trades = algo.get_recent_trades(5);

            for token in tokens {
                let trading_state = algo.get_trading_states().get(token).cloned().unwrap_or_default();

                // Show current market position
                let position_str = if trading_state.total_cost > 0.0 {
                    Some(format!("${:.2} invested", trading_state.total_cost))
                } else {
                    None
                };

                let cached_trades: Vec<CachedTrade> = recent_trades.iter()
                    .filter(|t| &t.token == token)
                    .map(|t| {
                        let ts = DateTime::from_timestamp(t.timestamp, 0)
                            .map(|dt| dt.with_timezone(&Local).format("%H:%M:%S").to_string())
                            .unwrap_or_else(|| "??:??:??".to_string());
                        CachedTrade {
                            time: ts,
                            side: t.side.clone(),
                            price_cents: t.price_cents,
                            shares: t.shares,
                            cost: t.cost,
                            strategy: t.strategy,
                        }
                    })
                    .collect();

                self.cached_algo.insert(*token, CachedAlgoState {
                    signal: trading_state.last_signal,
                    signal_strength: trading_state.signal_strength,
                    active_strategy: trading_state.active_strategy,
                    position: position_str,
                    realized_pnl: trading_state.realized_pnl,
                    live_pnl: trading_state.live_pnl,
                    total_cost: trading_state.total_cost,
                    markets_traded: trading_state.markets_traded,
                    markets_won: trading_state.markets_won,
                    recent_trades: cached_trades,
                });
            }
        }
    }
}

pub struct TerminalUi {
    terminal: Terminal<CrosstermBackend<Stdout>>,
}

impl TerminalUi {
    pub fn new() -> io::Result<Self> {
        enable_raw_mode()?;
        let mut stdout = io::stdout();
        execute!(stdout, EnterAlternateScreen)?;
        let backend = CrosstermBackend::new(stdout);
        let terminal = Terminal::new(backend)?;
        Ok(Self { terminal })
    }

    pub fn restore(&mut self) -> io::Result<()> {
        disable_raw_mode()?;
        execute!(self.terminal.backend_mut(), LeaveAlternateScreen)?;
        Ok(())
    }

    pub fn draw(&mut self, state: &AppState) -> io::Result<()> {
        self.terminal.draw(|f| {
            let chunks = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Length(1),  // Header bar
                    Constraint::Length(5),  // Market info box
                    Constraint::Length(6),  // Algo trading panel
                    Constraint::Min(6),     // Activity feed
                    Constraint::Length(8),  // Order books
                ])
                .split(f.area());

            render_header(f, chunks[0], state);
            render_market_info(f, chunks[1], state);
            render_algo_panel(f, chunks[2], state);
            render_activity(f, chunks[3], state);
            render_order_books(f, chunks[4], state);
        })?;
        Ok(())
    }

    pub fn handle_input(&self, state: &mut AppState) -> io::Result<bool> {
        if event::poll(Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                match key.code {
                    KeyCode::Char('q') => return Ok(true),
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => return Ok(true),
                    KeyCode::Char('1') | KeyCode::Char('b') => {
                        state.selected_token = Token::Btc;
                        state.show_all = false;
                    }
                    KeyCode::Char('2') | KeyCode::Char('e') => {
                        state.selected_token = Token::Eth;
                        state.show_all = false;
                    }
                    KeyCode::Char('3') | KeyCode::Char('s') => {
                        state.selected_token = Token::Sol;
                        state.show_all = false;
                    }
                    KeyCode::Char('4') | KeyCode::Char('x') => {
                        state.selected_token = Token::Xrp;
                        state.show_all = false;
                    }
                    KeyCode::Char('a') => state.show_all = !state.show_all,
                    KeyCode::Char('p') => state.paused = !state.paused,
                    _ => {}
                }
            }
        }
        Ok(false)
    }
}

impl Drop for TerminalUi {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

fn render_header(f: &mut Frame, area: Rect, state: &AppState) {
    let uptime = state.start_time.elapsed();
    let hours = uptime.as_secs() / 3600;
    let minutes = (uptime.as_secs() % 3600) / 60;
    let db_size_mb = state.db_size as f64 / (1024.0 * 1024.0);

    let mut spans = vec![
        Span::styled("POLYMARKET SCRAPER", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
        Span::raw(" | "),
    ];

    for token in Token::all() {
        let style = if *token == state.selected_token && !state.show_all {
            Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)
        } else {
            Style::default().fg(Color::DarkGray)
        };
        spans.push(Span::styled(format!("[{}] ", token.as_str()), style));
    }

    spans.push(Span::styled(
        format!("| DB: {:.1}MB | Uptime: {}h {}m", db_size_mb, hours, minutes),
        Style::default().fg(Color::DarkGray),
    ));

    if state.paused {
        spans.push(Span::styled(" [PAUSED]", Style::default().fg(Color::Red)));
    }

    f.render_widget(Paragraph::new(Line::from(spans)), area);
}

fn render_market_info(f: &mut Frame, area: Rect, state: &AppState) {
    let token = state.selected_token;

    let market_info = tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async {
            state.current_markets.read().await.get(&token).cloned()
        })
    });

    let current_price = state.prices.get(&token).copied();
    let activity_count = state.activities.get(&token).map(|a| a.len()).unwrap_or(0);

    let (title, time_left, price_to_beat, price_diff) = if let Some(market) = &market_info {
        let now = Utc::now().timestamp();
        let remaining = market.info.end_time - now;
        let mins = remaining.max(0) / 60;
        let secs = remaining.max(0) % 60;

        let countdown = if remaining > 0 {
            format!("{:02}:{:02}", mins, secs)
        } else {
            "ENDED".to_string()
        };

        let ptb = market.price_to_beat;
        let diff = match (ptb, current_price) {
            (Some(beat), Some(curr)) => {
                let d = curr - beat;
                if d >= 0.0 {
                    format!("+${:.2}", d)
                } else {
                    format!("-${:.2}", d.abs())
                }
            }
            _ => "---".to_string(),
        };

        (
            format!("{} Up or Down", token),
            countdown,
            ptb.map(|p| format!("${:.2}", p)).unwrap_or("Pending...".to_string()),
            diff,
        )
    } else {
        (
            format!("{} Up or Down", token),
            "No market".to_string(),
            "---".to_string(),
            "---".to_string(),
        )
    };

    let current_str = current_price.map(|p| format!("${:.2}", p)).unwrap_or("---".to_string());

    let info_lines = vec![
        Line::from(vec![
            Span::styled(&title, Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
            Span::raw("  |  "),
            Span::styled("Time: ", Style::default().fg(Color::DarkGray)),
            Span::styled(&time_left, Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
            Span::raw("  |  "),
            Span::styled(format!("Activities: {}", activity_count), Style::default().fg(Color::DarkGray)),
        ]),
        Line::from(vec![
            Span::styled("PRICE TO BEAT: ", Style::default().fg(Color::DarkGray)),
            Span::styled(&price_to_beat, Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw("  |  "),
            Span::styled("CURRENT: ", Style::default().fg(Color::DarkGray)),
            Span::styled(&current_str, Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
            Span::raw("  |  "),
            Span::styled("DIFF: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                &price_diff,
                if price_diff.starts_with('+') {
                    Style::default().fg(Color::Green)
                } else if price_diff.starts_with('-') {
                    Style::default().fg(Color::Red)
                } else {
                    Style::default().fg(Color::Yellow)
                },
            ),
        ]),
    ];

    let block = Block::default()
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Blue))
        .title(format!(" {} ", token.as_str()));

    f.render_widget(Paragraph::new(info_lines).block(block), area);
}

fn render_activity(f: &mut Frame, area: Rect, state: &AppState) {
    let token = state.selected_token;
    let activities = state.activities.get(&token).cloned().unwrap_or_default();

    // Available width inside the box (subtract 2 for borders)
    let available_width = area.width.saturating_sub(2) as usize;

    // Calculate dynamic username width based on available space
    // Fixed parts: time(9) + action(5) + shares(9) + side(5) + price(7) + total(6) = ~41 chars minimum
    let username_width = available_width.saturating_sub(41).min(18).max(8);

    let items: Vec<ListItem> = activities
        .iter()
        .take(area.height.saturating_sub(2) as usize)
        .map(|a| {
            let ts = DateTime::from_timestamp(a.timestamp, 0)
                .map(|dt| dt.with_timezone(&Local).format("%H:%M:%S").to_string())
                .unwrap_or_else(|| "??:??:??".to_string());

            let action_color = if a.action == "buy" { Color::Green } else { Color::Red };
            let side_color = if a.side == "UP" { Color::Green } else { Color::Red };

            // Build the line and truncate to available width
            let line_content = format!(
                "{} {:width$} {:4} {:7.0} {:4} @{:2}¢ ${:.0}",
                ts,
                truncate(&a.username, username_width),
                a.action.to_uppercase(),
                a.shares,
                a.side,
                a.price_cents,
                a.total_usd,
                width = username_width
            );

            // Truncate the entire line if still too long
            let display_line = if line_content.len() > available_width {
                format!("{}…", &line_content[..available_width.saturating_sub(1)])
            } else {
                line_content
            };

            // Re-colorize the truncated line
            ListItem::new(Line::from(vec![
                Span::styled(
                    display_line.chars().take(9).collect::<String>(),
                    Style::default().fg(Color::DarkGray),
                ),
                Span::styled(
                    display_line.chars().skip(9).take(username_width + 1).collect::<String>(),
                    Style::default().fg(Color::White),
                ),
                Span::styled(
                    display_line.chars().skip(9 + username_width + 1).take(5).collect::<String>(),
                    Style::default().fg(action_color),
                ),
                Span::styled(
                    display_line.chars().skip(9 + username_width + 6).collect::<String>(),
                    Style::default().fg(Color::Yellow),
                ),
            ]))
        })
        .collect();

    let block = Block::default()
        .title(" LIVE ACTIVITY ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Green));

    f.render_widget(List::new(items).block(block), area);
}

fn render_order_books(f: &mut Frame, area: Rect, state: &AppState) {
    let chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(50), Constraint::Percentage(50)])
        .split(area);

    let token = state.selected_token;

    // Use cached order books (updated before draw)
    let cached = state.cached_order_books.get(&token).cloned().unwrap_or_default();

    render_book(f, chunks[0], "ORDER BOOK (UP)", &cached.up_book, Color::Green);
    render_book(f, chunks[1], "ORDER BOOK (DOWN)", &cached.down_book, Color::Red);
}

fn render_book(f: &mut Frame, area: Rect, title: &str, book: &OrderBookState, color: Color) {
    let rows: Vec<Row> = book
        .bids
        .iter()
        .take(5)
        .map(|level| {
            let price: f64 = level.price.parse().unwrap_or(0.0);
            let size: f64 = level.size.parse().unwrap_or(0.0);
            Row::new(vec![
                format!("{:.0}¢", price * 100.0),
                format!("{:.2}", size),
                format!("${:.0}", price * size),
            ])
        })
        .collect();

    let widths = [Constraint::Length(8), Constraint::Length(10), Constraint::Length(10)];

    let table = Table::new(rows, widths)
        .header(Row::new(vec!["Price", "Size", "Value"]).style(Style::default().fg(Color::Gray)))
        .block(Block::default().title(title).borders(Borders::ALL).border_style(Style::default().fg(color)));

    f.render_widget(table, area);
}

fn render_algo_panel(f: &mut Frame, area: Rect, state: &AppState) {
    let token = state.selected_token;

    // Use cached algo state (updated before draw)
    let cached = state.cached_algo.get(&token).cloned().unwrap_or_default();

    // Split into left (status) and right (trades)
    let chunks = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(45), Constraint::Percentage(55)])
        .split(area);

    // Left panel: Signal, Strategy, and P&L
    let signal_color = match cached.signal {
        Signal::BuyUp => Color::Green,
        Signal::BuyDown => Color::Red,
        Signal::BuyBoth => Color::Yellow,
        Signal::Hold => Color::DarkGray,
    };

    let total_pnl = cached.realized_pnl + cached.live_pnl;
    let realized_color = if cached.realized_pnl >= 0.0 { Color::Green } else { Color::Red };
    let live_color = if cached.live_pnl >= 0.0 { Color::Green } else { Color::Red };
    let position_str = cached.position.clone().unwrap_or_else(|| "No position".to_string());

    let strategy_str = cached.active_strategy
        .map(|s| format!("{}", s))
        .unwrap_or_else(|| "---".to_string());

    let win_rate = if cached.markets_traded > 0 {
        (cached.markets_won as f64 / cached.markets_traded as f64) * 100.0
    } else {
        0.0
    };

    let status_lines = vec![
        Line::from(vec![
            Span::styled("Strategy: ", Style::default().fg(Color::DarkGray)),
            Span::styled(&strategy_str, Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw("  "),
            Span::styled("Signal: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!("{} ({:.0}%)", cached.signal, cached.signal_strength * 100.0),
                Style::default().fg(signal_color).add_modifier(Modifier::BOLD),
            ),
        ]),
        Line::from(vec![
            Span::styled("Realized: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!("${:.2}", cached.realized_pnl),
                Style::default().fg(realized_color).add_modifier(Modifier::BOLD),
            ),
            Span::raw("  "),
            Span::styled("Live: ", Style::default().fg(Color::DarkGray)),
            Span::styled(
                format!("${:.2}", cached.live_pnl),
                Style::default().fg(live_color),
            ),
            Span::raw("  "),
            Span::styled(&position_str, Style::default().fg(Color::White)),
        ]),
        Line::from(vec![
            Span::styled("Markets: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{}", cached.markets_traded), Style::default().fg(Color::White)),
            Span::raw("  "),
            Span::styled("Won: ", Style::default().fg(Color::DarkGray)),
            Span::styled(format!("{} ({:.0}%)", cached.markets_won, win_rate), Style::default().fg(Color::Cyan)),
        ]),
    ];

    let status_block = Block::default()
        .title(" ALGO (BUY-ONLY) ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Magenta));

    f.render_widget(Paragraph::new(status_lines).block(status_block), chunks[0]);

    // Right panel: Recent trades (buys only now)
    let trade_items: Vec<ListItem> = cached.recent_trades
        .iter()
        .take(3)
        .map(|trade| {
            let side_color = if trade.side == "UP" { Color::Green } else { Color::Red };

            ListItem::new(Line::from(vec![
                Span::styled(format!("[{}] ", trade.strategy), Style::default().fg(Color::Cyan)),
                Span::styled(format!("BUY {} ", trade.side), Style::default().fg(side_color)),
                Span::styled(format!("{:.0}@{}¢ ", trade.shares, trade.price_cents), Style::default().fg(Color::White)),
                Span::styled(format!("${:.2}", trade.cost), Style::default().fg(Color::Yellow)),
            ]))
        })
        .collect();

    let trades_block = Block::default()
        .title(" RECENT BUYS ")
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Magenta));

    f.render_widget(List::new(trade_items).block(trades_block), chunks[1]);
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() > max {
        format!("{}...", &s[..max.saturating_sub(3)])
    } else {
        format!("{:width$}", s, width = max)
    }
}
