//! Read-only live repository monitor for the interactive `repos` command.
use anyhow::{Context, Result};
use crossterm::{
    event::{self, Event, KeyCode, KeyEvent, KeyEventKind},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, ListState, Paragraph, Wrap},
    Frame, Terminal,
};
use serde::Deserialize;
use std::{
    collections::{HashMap, VecDeque},
    io::{self, IsTerminal},
    process::Stdio,
    time::{Duration, Instant},
};

#[derive(Debug, Deserialize, Clone)]
struct Payload {
    repos: usize,
    ok: usize,
    active: usize,
    warn: usize,
    concern: usize,
    pending: usize,
    failures: usize,
    rows: Vec<Row>,
}

#[derive(Debug, Deserialize, Clone)]
impl Payload {
    fn empty() -> Self {
        Self { repos: 0, ok: 0, active: 0, warn: 0, concern: 0, pending: 0, failures: 0, rows: Vec::new() }
    }
}

struct Row {
    repo: String,
    state_flags: Vec<String>,
    branch: String,
    upstream: String,
    modified: usize,
    staged: usize,
    untracked: usize,
    ahead: usize,
    behind: usize,
    last_when: String,
    last_msg: String,
    last_push: String,
    push_status: String,
    push_error: String,
    concern: bool,
    warn: bool,
    active: bool,
    hint: String,
    state_cause_label: String,
    health: serde_json::Value,
}

struct App {
    payload: Payload,
    selected: usize,
    help: bool,
    full_detail: bool,
    last_refresh: Instant,
    last_error: Option<String>,
    force_refresh: bool,
    previous: HashMap<String, String>,
    events: VecDeque<String>,
    args: Vec<String>,
}

pub(crate) async fn run(
    repo: Option<&str>,
    only_concern: bool,
    only_warn: bool,
    filter: Option<&str>,
    sort: &str,
) -> Result<()> {
    anyhow::ensure!(io::stdout().is_terminal(), "the live TUI needs an interactive terminal; use `dracon-sync repos --table` or `--json` when output is redirected");
    let mut args = vec![
        "repos".to_owned(),
        "--json".to_owned(),
        "--observe-only".to_owned(),
        "--sort".to_owned(),
        sort.to_owned(),
    ];
    if let Some(repo) = repo {
        args.extend([repo.to_owned()]);
    }
    if only_concern {
        args.push("--only-concern".to_owned());
    }
    if only_warn {
        args.push("--only-warn".to_owned());
    }
    if let Some(filter) = filter {
        args.extend(["--filter".to_owned(), filter.to_owned()]);
    }
    let mut app = App {
        payload: Payload::empty(),
        selected: 0,
        help: false,
        full_detail: false,
        last_refresh: Instant::now(),
        last_error: None,
        force_refresh: false,
        previous: HashMap::new(),
        events: VecDeque::new(),
        args,
    };
    app.record_changes();

    enable_raw_mode().context("enable terminal raw mode")?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;
    let result = event_loop(&mut terminal, &mut app).await;
    disable_raw_mode().ok();
    execute!(terminal.backend_mut(), LeaveAlternateScreen).ok();
    terminal.show_cursor().ok();
    result
}

async fn event_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
) -> Result<()> {
    let mut refresh = tokio::time::interval(Duration::from_secs(2));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let mut in_flight = false;
    start_refresh(app, &tx, &mut in_flight);
    loop {
        terminal.draw(|frame| draw(frame, app))?;
        tokio::select! {
            Some(result) = rx.recv() => {
                in_flight = false;
                match result {
                    Ok(payload) => {
                        app.payload = payload;
                        app.last_error = None;
                        app.last_refresh = Instant::now();
                        app.record_changes();
                    }
                    Err(error) => app.last_error = Some(format!("refresh failed: {error:#}")),
                }
            }
            _ = refresh.tick() => {
                if !in_flight { start_refresh(app, &tx, &mut in_flight); }
            }
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                if app.force_refresh && !in_flight {
                    app.force_refresh = false;
                    start_refresh(app, &tx, &mut in_flight);
                }
                while event::poll(Duration::from_millis(0))? {
                    if let Event::Key(key) = event::read()? {
                        if key.kind == KeyEventKind::Press && handle_key(app, key) {
                            return Ok(());
                        }
                    }
                }
            }
        }
    }
}

fn start_refresh(
    app: &App,
    tx: &tokio::sync::mpsc::UnboundedSender<Result<Payload>>,
    in_flight: &mut bool,
) {
    let args = app.args.clone();
    let tx = tx.clone();
    *in_flight = true;
    tokio::spawn(async move {
        let result = fetch(&args).await;
        let _ = tx.send(result);
    });
}

async fn fetch(args: &[String]) -> Result<Payload> {
    let exe = std::env::current_exe().context("resolve dracon-sync executable")?;
    let mut child = tokio::process::Command::new(exe)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("run JSON repository report")?;
    child.kill_on_drop(true);
    let output = child.wait_with_output().await.context("wait for JSON repository report")?;
    anyhow::ensure!(output.status.success(), "JSON report exited with {}: {}", output.status, String::from_utf8_lossy(&output.stderr).trim());
    serde_json::from_slice(&output.stdout).context("parse JSON repository report")
}

fn handle_key(app: &mut App, key: KeyEvent) -> bool {
    match key.code {
        KeyCode::Char('q') | KeyCode::Esc => true,
        KeyCode::Char('h') | KeyCode::Char('?') => {
            app.help = !app.help;
            false
        }
        KeyCode::Char('d') | KeyCode::Enter => {
            app.full_detail = !app.full_detail;
            false
        }
        KeyCode::Up | KeyCode::Char('k') => {
            app.selected = app.selected.saturating_sub(1);
            false
        }
        KeyCode::Down | KeyCode::Char('j') => {
            if !app.payload.rows.is_empty() {
                app.selected = (app.selected + 1).min(app.payload.rows.len() - 1);
            }
            false
        }
        KeyCode::Char('r') => {
            app.force_refresh = true;
            false
        }
        _ => false,
    }
}

impl App {
    fn record_changes(&mut self) {
        if self.payload.rows.is_empty() {
            self.selected = 0;
            return;
        }
        self.selected = self.selected.min(self.payload.rows.len() - 1);
        for row in &self.payload.rows {
            let current = format!("{}|{}|{}|{}", row.state_cause_label, row.push_status, row.ahead, row.behind);
            if let Some(previous) = self.previous.insert(row.repo.clone(), current.clone()) {
                if previous != current {
                    let name = row.repo.rsplit('/').next().unwrap_or(&row.repo);
                    self.events.push_front(format!("{name}: {previous} → {current}"));
                }
            } else {
                let name = row.repo.rsplit('/').next().unwrap_or(&row.repo);
                self.events.push_front(format!("{name}: observed as {}", row.state_cause_label));
            }
        }
        while self.events.len() > 12 {
            self.events.pop_back();
        }
    }
}

fn draw(frame: &mut Frame<'_>, app: &App) {
    let area = frame.area();
    if app.help {
        draw_help(frame, area);
        return;
    }
    let rows_height = if app.full_detail { 5 } else { area.height.saturating_sub(10) };
    let vertical = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Length(3), Constraint::Min(rows_height), Constraint::Length(7)])
        .split(area);
    draw_header(frame, app, vertical[0]);
    let body = if app.full_detail {
        Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(38), Constraint::Percentage(62)])
            .split(vertical[1])
    } else {
        Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(62), Constraint::Percentage(38)])
            .split(vertical[1])
    };
    draw_repo_list(frame, app, body[0]);
    draw_detail(frame, app, body[1]);
    draw_events(frame, app, vertical[2]);
}

fn draw_header(frame: &mut Frame<'_>, app: &App, area: Rect) {
    let p = &app.payload;
    let health = if p.failures > 0 || p.concern > 0 { "CONCERNS" } else { "RUNNING" };
    let line = Line::from(vec![
        Span::styled(" dracon-sync ", Style::default().add_modifier(Modifier::BOLD)),
        Span::raw(format!("· {health} · {} repos · ", p.repos)),
        Span::styled(format!("{} clean", p.ok), Style::default().fg(Color::Green)),
        Span::raw(format!(" · {} active · {} queued · {} warn · {} concern", p.active, p.pending, p.warn, p.concern)),
        Span::raw(format!(" · refreshed {}s ago", app.last_refresh.elapsed().as_secs())),
    ]);
    let error = app.last_error.as_deref().unwrap_or("q quit · j/k or arrows select · Enter/d detail · r refresh · h help");
    let text = vec![line, Line::from(Span::styled(error, Style::default().fg(if app.last_error.is_some() { Color::Red } else { Color::DarkGray })) )];
    frame.render_widget(Paragraph::new(text).block(Block::default().borders(Borders::ALL).title(" live monitor ")), area);
}

fn draw_repo_list(frame: &mut Frame<'_>, app: &App, area: Rect) {
    let items: Vec<ListItem> = app.payload.rows.iter().map(|row| {
        let name = row.repo.rsplit('/').next().unwrap_or(&row.repo);
        let status = if row.concern { "CONCERN" } else if row.active { "ACTIVE" } else if row.warn { "WARN" } else if row.ahead > 0 || row.behind > 0 { "QUEUED" } else { "CLEAN" };
        let color = if row.concern { Color::Red } else if row.warn { Color::Yellow } else if row.active { Color::Cyan } else if status == "CLEAN" { Color::Green } else { Color::Yellow };
        ListItem::new(Line::from(vec![Span::styled(format!("{status:<7}"), Style::default().fg(color)), Span::raw(format!(" {name:<30} ")), Span::styled(format!("{} ↑{} ↓{}", row.state_cause_label, row.ahead, row.behind), Style::default().fg(color))]))
    }).collect();
    let mut state = ListState::default();
    if !items.is_empty() { state.select(Some(app.selected)); }
    frame.render_stateful_widget(List::new(items).block(Block::default().borders(Borders::ALL).title(" repositories ")).highlight_style(Style::default().add_modifier(Modifier::REVERSED)), area, &mut state);
}

fn draw_detail(frame: &mut Frame<'_>, app: &App, area: Rect) {
    let Some(row) = app.payload.rows.get(app.selected) else {
        frame.render_widget(Paragraph::new("No repositories match the current filter").block(Block::default().borders(Borders::ALL).title(" details ")), area);
        return;
    };
    let name = row.repo.rsplit('/').next().unwrap_or(&row.repo);
    let health = row.health.get("current").and_then(|v| v.as_str()).unwrap_or("unknown");
    let phase = row.health.get("scheduler").and_then(|v| v.get("phase")).and_then(|v| v.as_str()).unwrap_or("unknown");
    let text = vec![
        Line::from(Span::styled(format!("{name} · {health}"), Style::default().add_modifier(Modifier::BOLD))),
        Line::from(format!("path: {}", row.repo)),
        Line::from(format!("branch: {}  upstream: {}", row.branch, row.upstream)),
        Line::from(format!("phase: {phase}  changes: M{} S{} U{}", row.modified, row.staged, row.untracked)),
        Line::from(format!("A/B: ↑{} ↓{}  push: {} {}", row.ahead, row.behind, row.push_status, row.last_push)),
        Line::from(format!("flags: {}", row.state_flags.join(", "))),
        Line::from(format!("last: {} · {}", row.last_when, row.last_msg)),
        if row.push_error.is_empty() {
            Line::from("push detail: none")
        } else {
            Line::from(Span::styled(format!("push detail: {}", row.push_error), Style::default().fg(Color::Red)))
        },
        Line::from(Span::styled(format!("hint: {}", row.hint), Style::default().fg(Color::DarkGray))),
    ];
    frame.render_widget(Paragraph::new(text).wrap(Wrap { trim: true }).block(Block::default().borders(Borders::ALL).title(" selected repository ")), area);
}

fn draw_events(frame: &mut Frame<'_>, app: &App, area: Rect) {
    let lines: Vec<Line> = if app.events.is_empty() { vec![Line::from("No state transitions observed yet")] } else { app.events.iter().map(|event| Line::from(event.as_str())).collect() };
    frame.render_widget(Paragraph::new(lines).wrap(Wrap { trim: true }).block(Block::default().borders(Borders::ALL).title(" recent state transitions ")), area);
}

fn draw_help(frame: &mut Frame<'_>, area: Rect) {
    let text = vec![
        Line::from(Span::styled("dracon-sync repos · read-only live monitor", Style::default().add_modifier(Modifier::BOLD))),
        Line::from(""),
        Line::from("j / Down       select next repository"),
        Line::from("k / Up         select previous repository"),
        Line::from("Enter / d      expand or collapse details"),
        Line::from("r              request refresh"),
        Line::from("h / ?          show or hide this help"),
        Line::from("q / Esc         quit without changing daemon or repositories"),
        Line::from(""),
        Line::from("Temporary queue states are shown separately from concerns; recent transitions remain visible below the list."),
    ];
    frame.render_widget(Paragraph::new(text).wrap(Wrap { trim: true }).block(Block::default().borders(Borders::ALL).title(" help ")), area);
}
