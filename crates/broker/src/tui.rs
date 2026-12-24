use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use amqp_codec::{Message, MessageBody};
use anyhow::Result;
use bytes::Bytes;
use crossterm::event::{self, Event as CEvent, KeyCode, KeyEventKind, KeyModifiers};
use crossterm::execute;
use crossterm::terminal::{
    disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen,
};
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction as LayoutDirection, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Cell, Paragraph, Row, Sparkline, Table, TableState, Tabs, Wrap,
};
use ratatui::{Frame as UiFrame, Terminal};

use crate::events::{BrokerEvent, Direction, EntityKind, EventBus, EventKind};
use crate::router::{BrokerSnapshot, RouterHandle};

const MAX_CAPTURED_FRAMES: usize = 2000;
const SPARKLINE_BUCKETS: usize = 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActiveTab {
    Frames = 0,
    Connections = 1,
    Entities = 2,
}

impl ActiveTab {
    fn next(self) -> Self {
        match self {
            ActiveTab::Frames => ActiveTab::Connections,
            ActiveTab::Connections => ActiveTab::Entities,
            ActiveTab::Entities => ActiveTab::Frames,
        }
    }

    fn prev(self) -> Self {
        match self {
            ActiveTab::Frames => ActiveTab::Entities,
            ActiveTab::Connections => ActiveTab::Frames,
            ActiveTab::Entities => ActiveTab::Connections,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CapturedFrame {
    pub timestamp: String,
    pub conn_id: u64,
    pub channel: u16,
    pub direction: Direction,
    pub frame_name: String,
    pub address: String,
    pub summary: String,
    pub size_bytes: usize,
    pub payload: Option<Bytes>,
}

/// Configuration metadata displayed in the TUI header.
#[derive(Debug, Clone)]
pub struct TuiInfo {
    pub listen_addr: SocketAddr,
    pub tls_enabled: bool,
    pub auth_enabled: bool,
    pub recording_path: Option<String>,
    pub inject_delay_ms: u64,
}

struct TerminalGuard;

impl TerminalGuard {
    fn enter() -> Result<Self> {
        enable_raw_mode()?;
        execute!(io::stdout(), EnterAlternateScreen)?;
        Ok(Self)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
    }
}

fn install_panic_hook() {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen);
        prev(info);
    }));
}

struct TuiState {
    info: TuiInfo,
    started_at: Instant,
    tab: ActiveTab,
    paused: bool,
    filter_input_mode: bool,
    filter_text: String,
    frames: VecDeque<CapturedFrame>,
    selected_frame: usize,
    auto_follow: bool,
    snapshot: BrokerSnapshot,
    total_messages: u64,
    total_bytes: u64,
    msgs_this_second: u64,
    frames_this_second: u64,
    current_msg_rate: u64,
    current_frame_rate: u64,
    throughput_history: VecDeque<u64>,
}

impl TuiState {
    fn new(info: TuiInfo) -> Self {
        let mut throughput_history = VecDeque::with_capacity(SPARKLINE_BUCKETS);
        for _ in 0..SPARKLINE_BUCKETS {
            throughput_history.push_back(0);
        }
        Self {
            info,
            started_at: Instant::now(),
            tab: ActiveTab::Frames,
            paused: false,
            filter_input_mode: false,
            filter_text: String::new(),
            frames: VecDeque::with_capacity(MAX_CAPTURED_FRAMES),
            selected_frame: 0,
            auto_follow: true,
            snapshot: BrokerSnapshot::default(),
            total_messages: 0,
            total_bytes: 0,
            msgs_this_second: 0,
            frames_this_second: 0,
            current_msg_rate: 0,
            current_frame_rate: 0,
            throughput_history,
        }
    }

    fn ingest_event(&mut self, ev: BrokerEvent) {
        let ts = ev.timestamp.format("%H:%M:%S%.3f").to_string();
        match ev.kind {
            EventKind::FrameObserved {
                conn_id,
                direction,
                channel,
                frame_name,
                summary,
                size_bytes,
                address,
                payload,
            } => {
                self.total_bytes = self.total_bytes.saturating_add(size_bytes as u64);
                self.frames_this_second = self.frames_this_second.saturating_add(1);
                if !self.paused {
                    if self.frames.len() >= MAX_CAPTURED_FRAMES {
                        self.frames.pop_front();
                        self.selected_frame = self.selected_frame.saturating_sub(1);
                    }
                    self.frames.push_back(CapturedFrame {
                        timestamp: ts,
                        conn_id,
                        channel,
                        direction,
                        frame_name,
                        address: address.unwrap_or_default(),
                        summary,
                        size_bytes,
                        payload,
                    });
                    if self.auto_follow {
                        let count = self.filtered_indices().len();
                        self.selected_frame = count.saturating_sub(1);
                    }
                }
            }
            EventKind::MessagePublished { .. } => {
                self.total_messages = self.total_messages.saturating_add(1);
                self.msgs_this_second = self.msgs_this_second.saturating_add(1);
            }
            _ => {}
        }
    }

    fn tick_one_second(&mut self) {
        self.current_msg_rate = self.msgs_this_second;
        self.current_frame_rate = self.frames_this_second;
        self.msgs_this_second = 0;
        self.frames_this_second = 0;
        if self.throughput_history.len() >= SPARKLINE_BUCKETS {
            self.throughput_history.pop_front();
        }
        self.throughput_history.push_back(self.current_msg_rate);
    }

    fn filtered_indices(&self) -> Vec<usize> {
        self.frames
            .iter()
            .enumerate()
            .filter(|(_, f)| frame_matches_filter(f, &self.filter_text))
            .map(|(i, _)| i)
            .collect()
    }
}

/// Run the interactive `ratatui` wire inspector until the user presses `q` or `Ctrl+C`.
pub async fn run_tui(info: TuiInfo, router: RouterHandle, event_bus: EventBus) -> Result<()> {
    install_panic_hook();
    let _guard = TerminalGuard::enter()?;
    let backend = CrosstermBackend::new(io::stdout());
    let mut terminal = Terminal::new(backend)?;
    terminal.clear()?;

    let mut state = TuiState::new(info);
    let mut event_rx = event_bus.subscribe();
    let mut last_sec = Instant::now();
    let mut last_snap = Instant::now() - Duration::from_secs(1);

    loop {
        // Drain all queued broker events without blocking UI rendering.
        loop {
            match event_rx.try_recv() {
                Ok(ev) => state.ingest_event(ev),
                Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }

        if last_sec.elapsed() >= Duration::from_secs(1) {
            state.tick_one_second();
            last_sec = Instant::now();
        }

        if last_snap.elapsed() >= Duration::from_millis(250) {
            state.snapshot = router.snapshot().await;
            last_snap = Instant::now();
        }

        terminal.draw(|f| draw_ui(f, &state))?;

        // Poll keyboard events briefly so loop stays snappy (~30 FPS).
        if event::poll(Duration::from_millis(33))? {
            if let CEvent::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
                    break;
                }

                if state.filter_input_mode {
                    match key.code {
                        KeyCode::Enter => {
                            state.filter_input_mode = false;
                            let count = state.filtered_indices().len();
                            state.selected_frame = count.saturating_sub(1);
                        }
                        KeyCode::Esc => {
                            state.filter_text.clear();
                            state.filter_input_mode = false;
                            let count = state.filtered_indices().len();
                            state.selected_frame = count.saturating_sub(1);
                        }
                        KeyCode::Backspace => {
                            state.filter_text.pop();
                            state.selected_frame = 0;
                        }
                        KeyCode::Char(ch) => {
                            state.filter_text.push(ch);
                            state.selected_frame = 0;
                        }
                        _ => {}
                    }
                    continue;
                }

                match key.code {
                    KeyCode::Char('q') => break,
                    KeyCode::Char('1') => state.tab = ActiveTab::Frames,
                    KeyCode::Char('2') => state.tab = ActiveTab::Connections,
                    KeyCode::Char('3') => state.tab = ActiveTab::Entities,
                    KeyCode::Tab => state.tab = state.tab.next(),
                    KeyCode::BackTab => state.tab = state.tab.prev(),
                    KeyCode::Char(' ') | KeyCode::Char('p') => {
                        state.paused = !state.paused;
                    }
                    KeyCode::Char('c') => {
                        state.frames.clear();
                        state.selected_frame = 0;
                        state.auto_follow = true;
                    }
                    KeyCode::Char('/') => {
                        state.tab = ActiveTab::Frames;
                        state.filter_input_mode = true;
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        state.auto_follow = false;
                        state.selected_frame = state.selected_frame.saturating_sub(1);
                    }
                    KeyCode::Down | KeyCode::Char('j') => {
                        let count = state.filtered_indices().len();
                        if count > 0 {
                            state.selected_frame = (state.selected_frame + 1).min(count - 1);
                            state.auto_follow = state.selected_frame + 1 >= count;
                        }
                    }
                    KeyCode::Char('g') => {
                        state.auto_follow = false;
                        state.selected_frame = 0;
                    }
                    KeyCode::Char('G') => {
                        let count = state.filtered_indices().len();
                        state.selected_frame = count.saturating_sub(1);
                        state.auto_follow = true;
                    }
                    _ => {}
                }
            }
        }
    }

    terminal.show_cursor()?;
    Ok(())
}

fn draw_ui(f: &mut UiFrame<'_>, state: &TuiState) {
    let root = Layout::default()
        .direction(LayoutDirection::Vertical)
        .constraints([
            Constraint::Length(4), // Header + sparkline
            Constraint::Length(3), // Tabs
            Constraint::Min(10),   // Active view
            Constraint::Length(1), // Footer shortcuts
        ])
        .split(f.area());

    draw_header(f, root[0], state);
    draw_tabs(f, root[1], state);

    match state.tab {
        ActiveTab::Frames => draw_frames_view(f, root[2], state),
        ActiveTab::Connections => draw_connections_view(f, root[2], state),
        ActiveTab::Entities => draw_entities_view(f, root[2], state),
    }

    draw_footer(f, root[3], state);
}

fn draw_header(f: &mut UiFrame<'_>, area: Rect, state: &TuiState) {
    let chunks = Layout::default()
        .direction(LayoutDirection::Horizontal)
        .constraints([Constraint::Percentage(68), Constraint::Percentage(32)])
        .split(area);

    let scheme = if state.info.tls_enabled {
        "amqps"
    } else {
        "amqp"
    };
    let uptime = state.started_at.elapsed().as_secs();
    let (h, m, s) = (uptime / 3600, (uptime % 3600) / 60, uptime % 60);
    let total_sessions: usize = state
        .snapshot
        .connections
        .iter()
        .map(|c| c.session_count)
        .sum();

    let mut badges = Vec::new();
    if state.info.tls_enabled {
        badges.push(Span::styled(
            " TLS ",
            Style::default().bg(Color::Green).fg(Color::Black),
        ));
        badges.push(Span::raw(" "));
    }
    if state.info.auth_enabled {
        badges.push(Span::styled(
            " PLAIN ",
            Style::default().bg(Color::Yellow).fg(Color::Black),
        ));
        badges.push(Span::raw(" "));
    }
    if state.info.recording_path.is_some() {
        badges.push(Span::styled(
            " REC ",
            Style::default().bg(Color::Red).fg(Color::White),
        ));
        badges.push(Span::raw(" "));
    }
    if state.info.inject_delay_ms > 0 {
        badges.push(Span::styled(
            format!(" DELAY {}ms ", state.info.inject_delay_ms),
            Style::default().bg(Color::LightRed).fg(Color::Black),
        ));
        badges.push(Span::raw(" "));
    }
    if state.paused {
        badges.push(Span::styled(
            " PAUSED ",
            Style::default()
                .bg(Color::Magenta)
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        ));
    }

    let mut line1 = vec![
        Span::styled(
            format!(" amqp-in-rust v{} ", env!("CARGO_PKG_VERSION")),
            Style::default()
                .fg(Color::Cyan)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!(" {scheme}://{}  ", state.info.listen_addr)),
        Span::styled(
            format!("up {h:02}:{m:02}:{s:02}  "),
            Style::default().fg(Color::DarkGray),
        ),
    ];
    line1.extend(badges);

    let line2 = Line::from(vec![
        Span::raw(" Conns: "),
        Span::styled(
            state.snapshot.connections.len().to_string(),
            Style::default()
                .fg(Color::Green)
                .add_modifier(Modifier::BOLD),
        ),
        Span::raw("  Sessions: "),
        Span::styled(total_sessions.to_string(), Style::default().fg(Color::Cyan)),
        Span::raw("  Links: "),
        Span::styled(
            state.snapshot.links.len().to_string(),
            Style::default().fg(Color::Yellow),
        ),
        Span::raw("  Msgs: "),
        Span::styled(
            format!("{} ({}/s)", state.total_messages, state.current_msg_rate),
            Style::default().fg(Color::LightGreen),
        ),
        Span::raw("  Frames/s: "),
        Span::styled(
            state.current_frame_rate.to_string(),
            Style::default().fg(Color::Blue),
        ),
        Span::raw("  Traffic: "),
        Span::styled(
            format_bytes(state.total_bytes),
            Style::default().fg(Color::White),
        ),
    ]);

    let info_panel = Paragraph::new(vec![Line::from(line1), line2]).block(
        Block::default()
            .borders(Borders::ALL)
            .title(" Broker Status "),
    );
    f.render_widget(info_panel, chunks[0]);

    let data: Vec<u64> = state.throughput_history.iter().copied().collect();
    let spark = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(format!(" Throughput ({} msg/s) ", state.current_msg_rate)),
        )
        .data(&data)
        .style(Style::default().fg(Color::Cyan));
    f.render_widget(spark, chunks[1]);
}

fn draw_tabs(f: &mut UiFrame<'_>, area: Rect, state: &TuiState) {
    let titles = [
        " [1] Live Frames & Messages ",
        " [2] Connections & Links (Flow X-Ray) ",
        " [3] Queues & Topics ",
    ]
    .iter()
    .map(|t| Line::from(*t))
    .collect::<Vec<_>>();

    let tabs = Tabs::new(titles)
        .select(state.tab as usize)
        .block(Block::default().borders(Borders::ALL))
        .highlight_style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        );
    f.render_widget(tabs, area);
}

fn draw_frames_view(f: &mut UiFrame<'_>, area: Rect, state: &TuiState) {
    let vertical = Layout::default()
        .direction(LayoutDirection::Vertical)
        .constraints([Constraint::Percentage(60), Constraint::Percentage(40)])
        .split(area);

    let filtered = state.filtered_indices();
    let selected_pos = if filtered.is_empty() {
        None
    } else {
        Some(state.selected_frame.min(filtered.len() - 1))
    };

    let rows: Vec<Row> = filtered
        .iter()
        .map(|&idx| {
            let fr = &state.frames[idx];
            let frame_color = match fr.frame_name.as_str() {
                "TRANSFER" => Color::Green,
                "FLOW" => Color::Cyan,
                "DISPOSITION" => Color::Yellow,
                "ATTACH" | "DETACH" => Color::Magenta,
                "OPEN" | "CLOSE" | "BEGIN" | "END" => Color::Blue,
                "HEARTBEAT" => Color::DarkGray,
                _ => Color::White,
            };
            Row::new(vec![
                Cell::from(fr.timestamp.as_str()),
                Cell::from(format!("#{}", fr.conn_id)),
                Cell::from(fr.channel.to_string()),
                Cell::from(fr.direction.arrow()),
                Cell::from(fr.frame_name.as_str()).style(Style::default().fg(frame_color)),
                Cell::from(fr.address.as_str()),
                Cell::from(fr.summary.as_str()),
            ])
        })
        .collect();

    let title = if state.filter_input_mode {
        format!(" Live Wire Frames [Filter: {}_] ", state.filter_text)
    } else if !state.filter_text.is_empty() {
        format!(
            " Live Wire Frames ({}/{} | filter='{}') ",
            filtered.len(),
            state.frames.len(),
            state.filter_text
        )
    } else {
        format!(" Live Wire Frames ({}) ", state.frames.len())
    };

    let table = Table::new(
        rows,
        [
            Constraint::Length(13),
            Constraint::Length(6),
            Constraint::Length(4),
            Constraint::Length(4),
            Constraint::Length(15),
            Constraint::Length(18),
            Constraint::Min(20),
        ],
    )
    .header(
        Row::new(["Time", "Conn", "Ch", "Dir", "Frame", "Address", "Summary"]).style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(Block::default().borders(Borders::ALL).title(title))
    .row_highlight_style(
        Style::default()
            .bg(Color::DarkGray)
            .add_modifier(Modifier::BOLD),
    );

    let mut table_state = TableState::default().with_selected(selected_pos);
    f.render_stateful_widget(table, vertical[0], &mut table_state);

    // Payload & Message detail inspector panel.
    let detail_text = match selected_pos.and_then(|p| filtered.get(p)).and_then(|&i| state.frames.get(i)) {
        Some(fr) => format_frame_inspector(fr),
        None => "No frame selected. Send AMQP 1.0 traffic to inspect live frames, headers, properties, and payloads.".to_string(),
    };
    let inspector = Paragraph::new(detail_text)
        .wrap(Wrap { trim: false })
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Frame & Message Inspector (JSON / UTF-8 / Hex + AMQP Sections) "),
        );
    f.render_widget(inspector, vertical[1]);
}

fn draw_connections_view(f: &mut UiFrame<'_>, area: Rect, state: &TuiState) {
    let chunks = Layout::default()
        .direction(LayoutDirection::Vertical)
        .constraints([Constraint::Percentage(38), Constraint::Percentage(62)])
        .split(area);

    let conn_rows: Vec<Row> = state
        .snapshot
        .connections
        .iter()
        .map(|c| {
            Row::new(vec![
                Cell::from(format!("#{}", c.conn_id)),
                Cell::from(c.peer_addr.as_str()),
                Cell::from(c.container_id.as_str()),
                Cell::from(c.user.as_deref().unwrap_or("<anonymous>")),
                Cell::from(c.session_count.to_string()),
                Cell::from(c.link_count.to_string()),
            ])
        })
        .collect();

    let conn_table = Table::new(
        conn_rows,
        [
            Constraint::Length(7),
            Constraint::Length(22),
            Constraint::Min(18),
            Constraint::Length(14),
            Constraint::Length(10),
            Constraint::Length(8),
        ],
    )
    .header(
        Row::new(["Conn", "Peer", "Container ID", "User", "Sessions", "Links"]).style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(Block::default().borders(Borders::ALL).title(format!(
        " Active Connections ({}) ",
        state.snapshot.connections.len()
    )));
    f.render_widget(conn_table, chunks[0]);

    let link_rows: Vec<Row> = state
        .snapshot
        .links
        .iter()
        .map(|l| {
            let credit_style = if l.link_credit == 0 {
                Style::default().fg(Color::Red).add_modifier(Modifier::BOLD)
            } else if l.link_credit < 10 {
                Style::default().fg(Color::Yellow)
            } else {
                Style::default().fg(Color::Green)
            };
            let unsettled_style = if l.unsettled_count > 0 {
                Style::default()
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(Color::DarkGray)
            };
            Row::new(vec![
                Cell::from(format!("#{}", l.conn_id)),
                Cell::from(format!("{}:{}", l.channel, l.local_handle)),
                Cell::from(l.role),
                Cell::from(l.address.as_str()),
                Cell::from(l.link_name.as_str()),
                Cell::from(l.link_credit.to_string()).style(credit_style),
                Cell::from(l.delivery_count.to_string()),
                Cell::from(format!("{}/{}", l.incoming_window, l.outgoing_window)),
                Cell::from(l.unsettled_count.to_string()).style(unsettled_style),
            ])
        })
        .collect();

    let link_table = Table::new(
        link_rows,
        [
            Constraint::Length(6),
            Constraint::Length(8),
            Constraint::Length(25),
            Constraint::Length(18),
            Constraint::Min(14),
            Constraint::Length(10),
            Constraint::Length(10),
            Constraint::Length(14),
            Constraint::Length(10),
        ],
    )
    .header(
        Row::new([
            "Conn",
            "Ch:Hdl",
            "Role",
            "Address",
            "Link Name",
            "Credit",
            "DelivCnt",
            "SessWin(I/O)",
            "Unsettled",
        ])
        .style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(Block::default().borders(Borders::ALL).title(format!(
        " Links & Flow Control X-Ray ({}) ",
        state.snapshot.links.len()
    )));
    f.render_widget(link_table, chunks[1]);
}

fn draw_entities_view(f: &mut UiFrame<'_>, area: Rect, state: &TuiState) {
    let rows: Vec<Row> = state
        .snapshot
        .entities
        .iter()
        .map(|e| {
            let is_dlq = e.address.starts_with("dlq/");
            let kind_color = if is_dlq {
                Color::Red
            } else if e.kind == EntityKind::Topic {
                Color::Magenta
            } else {
                Color::Cyan
            };
            let kind_label = if is_dlq { "DLQ" } else { e.kind.label() };
            Row::new(vec![
                Cell::from(e.address.as_str()).style(if is_dlq {
                    Style::default().fg(Color::Red)
                } else {
                    Style::default()
                }),
                Cell::from(kind_label).style(Style::default().fg(kind_color)),
                Cell::from(e.depth.to_string()).style(if e.depth > 0 {
                    Style::default()
                        .fg(Color::Yellow)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default().fg(Color::DarkGray)
                }),
                Cell::from(e.consumers.to_string()),
                Cell::from(e.enqueued.to_string()),
                Cell::from(e.dequeued.to_string()),
                Cell::from(e.dead_lettered.to_string()).style(if e.dead_lettered > 0 {
                    Style::default().fg(Color::Red)
                } else {
                    Style::default().fg(Color::DarkGray)
                }),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Min(24),
            Constraint::Length(10),
            Constraint::Length(10),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(12),
            Constraint::Length(14),
        ],
    )
    .header(
        Row::new([
            "Address",
            "Type",
            "Depth",
            "Consumers",
            "Enqueued",
            "Dequeued",
            "Dead-Lettered",
        ])
        .style(
            Style::default()
                .fg(Color::Yellow)
                .add_modifier(Modifier::BOLD),
        ),
    )
    .block(Block::default().borders(Borders::ALL).title(format!(
        " Queues, Topics & DLQs ({}) ",
        state.snapshot.entities.len()
    )));
    f.render_widget(table, area);
}

fn draw_footer(f: &mut UiFrame<'_>, area: Rect, state: &TuiState) {
    let text = if state.filter_input_mode {
        " Filter mode: type to filter by address/conn/frame | Enter: apply | Esc: clear & exit "
    } else {
        " 1-3/Tab: Views | ↑/↓/j/k: Select | g/G: Top/Bottom | /: Filter | Space/p: Pause | c: Clear | q/Ctrl-C: Quit "
    };
    let bar = Paragraph::new(text).style(Style::default().bg(Color::DarkGray).fg(Color::White));
    f.render_widget(bar, area);
}

/// Case-insensitive filter matching against address, frame name, summary, or `#conn_id`.
pub fn frame_matches_filter(frame: &CapturedFrame, filter: &str) -> bool {
    let needle = filter.trim();
    if needle.is_empty() {
        return true;
    }
    let q = needle.to_ascii_lowercase();
    frame.address.to_ascii_lowercase().contains(&q)
        || frame.frame_name.to_ascii_lowercase().contains(&q)
        || frame.summary.to_ascii_lowercase().contains(&q)
        || format!("#{}", frame.conn_id).contains(&q)
}

/// Format an observed frame and its decoded AMQP 1.0 message payload for the detail panel.
pub fn format_frame_inspector(frame: &CapturedFrame) -> String {
    let mut out = format!(
        "[{}] conn#{} ch:{} {} {} ({}B){}\nSummary: {}",
        frame.timestamp,
        frame.conn_id,
        frame.channel,
        frame.direction.arrow(),
        frame.frame_name,
        frame.size_bytes,
        if frame.address.is_empty() {
            String::new()
        } else {
            format!(" | address='{}'", frame.address)
        },
        frame.summary,
    );

    let Some(ref raw) = frame.payload else {
        return out;
    };

    out.push_str("\n--- AMQP Message ---\n");
    match Message::decode(raw) {
        Ok(msg) => {
            if let Some(ref h) = msg.header {
                out.push_str(&format!(
                    "Header: durable={:?} priority={:?} ttl={:?}ms delivery_count={:?}\n",
                    h.durable, h.priority, h.ttl, h.delivery_count
                ));
            }
            if let Some(ref p) = msg.properties {
                out.push_str(&format!(
                    "Properties: id={:?} to={:?} subject={:?} content_type={:?} correlation_id={:?}\n",
                    p.message_id, p.to, p.subject, p.content_type, p.correlation_id
                ));
            }
            if !msg.message_annotations.is_empty() {
                out.push_str(&format!(
                    "MessageAnnotations: {:?}\n",
                    msg.message_annotations
                ));
            }
            if !msg.application_properties.is_empty() {
                out.push_str(&format!(
                    "ApplicationProperties: {:?}\n",
                    msg.application_properties
                ));
            }
            out.push_str("Payload:\n");
            out.push_str(&format_message_body(&msg));
        }
        Err(_) => {
            out.push_str("Raw Payload (Hex):\n");
            out.push_str(&format_hex_dump(raw));
        }
    }
    out
}

/// Render an AMQP message body as pretty-printed JSON, UTF-8 text, AMQP value debug, or Hex dump.
pub fn format_message_body(msg: &Message) -> String {
    if let Some(text) = msg.body_as_utf8() {
        let trimmed = text.trim();
        if (trimmed.starts_with('{') || trimmed.starts_with('['))
            && serde_json::from_str::<serde_json::Value>(trimmed).is_ok()
        {
            if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(trimmed) {
                if let Ok(pretty) = serde_json::to_string_pretty(&json_val) {
                    return pretty;
                }
            }
        }
        return text;
    }

    match &msg.body {
        MessageBody::Data(chunks) => {
            let mut combined = Vec::new();
            for c in chunks {
                combined.extend_from_slice(c);
            }
            format_hex_dump(&combined)
        }
        MessageBody::AmqpValue(amqp_codec::Value::Binary(b)) => format_hex_dump(b),
        MessageBody::AmqpValue(v) => format!("{v:?}"),
        MessageBody::AmqpSequence(seqs) => format!("{seqs:?}"),
        MessageBody::Empty => "<empty>".to_string(),
    }
}

pub fn format_hex_dump(bytes: &[u8]) -> String {
    const MAX_HEX_BYTES: usize = 256;
    let slice = &bytes[..bytes.len().min(MAX_HEX_BYTES)];
    let mut lines = Vec::new();
    for (row, chunk) in slice.chunks(16).enumerate() {
        let mut hex = String::with_capacity(48);
        let mut ascii = String::with_capacity(16);
        for b in chunk {
            hex.push_str(&format!("{b:02x} "));
            if b.is_ascii_graphic() || *b == b' ' {
                ascii.push(*b as char);
            } else {
                ascii.push('.');
            }
        }
        lines.push(format!("{:04x}: {:<48} |{}|", row * 16, hex, ascii));
    }
    if bytes.len() > MAX_HEX_BYTES {
        lines.push(format!("... ({} more bytes)", bytes.len() - MAX_HEX_BYTES));
    }
    lines.join("\n")
}

pub fn format_bytes(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{bytes} B")
    } else if bytes < 1024 * 1024 {
        format!("{:.1} KiB", bytes as f64 / 1024.0)
    } else {
        format!("{:.2} MiB", bytes as f64 / (1024.0 * 1024.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payload_inspector_formats_json_utf8_and_hex() {
        let json_msg = Message::from_text(r#"{"order":42,"ok":true}"#);
        let pretty = format_message_body(&json_msg);
        assert!(pretty.contains("\n"));
        assert!(pretty.contains("\"order\": 42"));

        let text_msg = Message::from_text("plain hello");
        assert_eq!(format_message_body(&text_msg), "plain hello");

        let bin_msg = Message::from_bytes(Bytes::from_static(&[0x00, 0xff, 0xde, 0xad]));
        let hex = format_message_body(&bin_msg);
        assert!(hex.contains("00 ff de ad"));
    }

    #[test]
    fn filter_matches_address_conn_and_frame_name() {
        let fr = CapturedFrame {
            timestamp: "12:00:00.000".into(),
            conn_id: 7,
            channel: 0,
            direction: Direction::In,
            frame_name: "TRANSFER".into(),
            address: "orders.eu".into(),
            summary: "payload=12B".into(),
            size_bytes: 12,
            payload: None,
        };
        assert!(frame_matches_filter(&fr, ""));
        assert!(frame_matches_filter(&fr, "ORDERS"));
        assert!(frame_matches_filter(&fr, "#7"));
        assert!(frame_matches_filter(&fr, "transfer"));
        assert!(!frame_matches_filter(&fr, "billing"));
    }
}
