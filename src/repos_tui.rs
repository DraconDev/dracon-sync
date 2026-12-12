//! Read-only live repository monitor for `dracon-sync repos`.
mod model;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use crossterm::{
    cursor::{Hide, Show},
    event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use model::{name, Row, Snapshot, State};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Cell, Paragraph, Row as TableRow, Table, TableState, Wrap},
    Frame, Terminal,
};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, IsTerminal},
    path::PathBuf,
    time::{Duration, Instant},
};

#[derive(Clone, Default)]
pub(crate) struct Options {
    pub policy: PathBuf,
    pub repo: Option<String>,
    pub filter: Option<String>,
    pub sort: String,
    pub only_concern: bool,
    pub only_warn: bool,
    pub full_path: bool,
}

const POLL: Duration = Duration::from_millis(120);
const REFRESH: Duration = Duration::from_secs(4);
const ROW_BUDGET: Duration = Duration::from_secs(24);
const SPOOL_BUDGET: Duration = Duration::from_secs(20);
const SPOOL_REFRESH: Duration = Duration::from_secs(60);

// Dark slate-teal theme. Green is reserved for completed, successful
// actions (a recorded push that worked); neutral converged rows read as
// slate, in-flight work reads as teal, waiting as amber, and only
// failures/blocks read as red.
const BG_DARK: Color = Color::Rgb(9, 15, 19);
const FG_SOFT: Color = Color::Rgb(226, 232, 240);
const TEAL: Color = Color::Rgb(45, 212, 191);
const TEAL_DIM: Color = Color::Rgb(32, 120, 112);
const POSITIVE: Color = Color::Rgb(74, 222, 128);
const AMBER: Color = Color::Rgb(251, 191, 36);
const ORANGE: Color = Color::Rgb(251, 146, 60);
const RED_SEM: Color = Color::Rgb(248, 113, 113);
const VIOLET: Color = Color::Rgb(167, 139, 250);
const SLATE_CLEAN: Color = Color::Rgb(148, 163, 184);
const GRAY_DIM: Color = Color::Rgb(131, 151, 170);

fn screen_style() -> Style {
    Style::default().fg(FG_SOFT).bg(BG_DARK)
}

fn colored_style(color: Color) -> Style {
    Style::default().fg(color).bg(BG_DARK)
}

fn border_style() -> Style {
    colored_style(TEAL_DIM)
}

type Observer<T> = Option<model::Job<T>>;

async fn receive<T>(job: &mut Observer<T>) -> Option<Result<T>> {
    match job {
        Some(job) => (&mut job.result).await.ok(),
        None => std::future::pending().await,
    }
}

struct Screen;
impl Screen {
    fn enter() -> Result<Self> {
        enable_raw_mode().context("enable terminal raw mode")?;
        if let Err(error) = execute!(io::stdout(), EnterAlternateScreen, Hide) {
            // If terminal setup fails after raw mode is enabled, there is no
            // guard to drop yet. Restore both terminal modes before returning.
            let _ = execute!(io::stdout(), LeaveAlternateScreen, Show);
            let _ = disable_raw_mode();
            return Err(error).context("enter terminal alternate screen");
        }
        Ok(Self)
    }
}
impl Drop for Screen {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen, Show);
    }
}

#[derive(Default)]
struct App {
    view: Snapshot,
    shown: Vec<usize>,
    selected: Option<PathBuf>,
    table: TableState,
    panel: Panel,
    scroll: u16,
    page_rows: usize,
    events: VecDeque<ObservedEvent>,
    last_error: Option<String>,
    refreshing: bool,
    refresh_requested: bool,
    spool: Option<(model::Inventory, Instant)>,
    spool_error: bool,
    seen_pushes: HashMap<PathBuf, crate::daemon::push_history::Observation>,
}

#[derive(Default, PartialEq, Eq)]
enum Panel {
    #[default]
    Monitor,
    Detail,
    Help,
}

// Retained for transition regression tests; the full-width table layout does
// not spend screen space on a separate event panel.
#[allow(dead_code)]
struct ObservedEvent {
    stamp: u64,
    kind: &'static str,
    name: String,
    detail: String,
}

fn safe_text(s: &str) -> String {
    s.chars()
        .filter(|c| {
            !c.is_control() && !matches!(c, '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        })
        .take(500)
        .collect()
}

#[cfg(test)]
mod safety_tests {
    use super::safe_text;

    #[test]
    fn terminal_observations_strip_controls_bidi_and_are_bounded() {
        let value = format!("ok\u{1b}[31m\u{202e}danger{}", "x".repeat(600));
        let safe = safe_text(&value);
        assert_eq!(safe, format!("ok[31mdanger{}", "x".repeat(488)));
        assert!(safe.chars().all(|c| !c.is_control()));
        assert!(safe.chars().count() <= 500);
    }
}

impl App {
    fn apply(&mut self, next: Snapshot, opts: &Options) {
        let old = self
            .view
            .rows
            .iter()
            .map(|r| (&r.path, r))
            .collect::<HashMap<_, _>>();
        let paths: std::collections::HashSet<_> = next.rows.iter().map(|r| &r.path).collect();
        self.seen_pushes.retain(|path, _| paths.contains(path));
        for row in &next.rows {
            let new_push = row.push.as_ref().filter(|push| {
                self.seen_pushes
                    .get(&row.path)
                    .is_none_or(|old| old.attempted_at <= push.attempted_at && old != *push)
            });
            if let Some(push) = new_push {
                self.seen_pushes.insert(row.path.clone(), push.clone());
            }
            let Some(before) = old.get(&row.path) else {
                continue;
            };
            let mut add = |kind, detail: String| {
                self.events.push_front(ObservedEvent {
                    stamp: next.sampled,
                    kind,
                    name: name(&row.path).to_owned(),
                    detail,
                });
                self.events.truncate(64);
            };
            if let (Some(a), Some(b)) = (&before.git, &row.git) {
                if b.tip.is_some() && a.tip != b.tip {
                    add("HEAD CHANGED", b.subject.clone());
                }
            }
            if let Some(push) = new_push {
                add(
                    if push.succeeded {
                        "PUSH OK"
                    } else {
                        "PUSH FAILED"
                    },
                    "daemon recorded a push attempt".into(),
                );
            }
            if let (Some(before), Some(after)) = (&before.git, &row.git) {
                if before.branch == after.branch
                    && before.upstream == after.upstream
                    && before.has_local_work()
                    && after.is_aligned()
                {
                    add("RESOLVED", "worktree and tracked upstream now align".into());
                }
            }
            if row.concern.is_some() && row.concern != before.concern {
                add("REVIEW", "new current concern; see details".into());
            }
            if row.state != before.state
                && matches!(row.state, State::Queued | State::Retrying | State::Blocked)
            {
                add(row.state.label(), row.phase.into());
            }
        }
        self.view = next;
        self.shown = self
            .view
            .rows
            .iter()
            .enumerate()
            .filter_map(|(i, row)| {
                let show = if opts.only_concern {
                    row.concern.is_some()
                } else if opts.only_warn {
                    row.concern.is_none() && row.warning.is_some()
                } else {
                    true
                };
                show.then_some(i)
            })
            .collect();
        let index = self
            .selected
            .as_ref()
            .and_then(|p| {
                self.shown
                    .iter()
                    .position(|&i| &self.view.rows[i].path == p)
            })
            .or_else(|| {
                (!self.shown.is_empty()).then_some(
                    self.table
                        .selected()
                        .unwrap_or(0)
                        .min(self.shown.len().saturating_sub(1)),
                )
            });
        self.select(index);
        self.last_error = None;
    }

    fn select(&mut self, index: Option<usize>) {
        self.table.select(index);
        let path = index
            .and_then(|i| self.shown.get(i))
            .map(|&i| self.view.rows[i].path.clone());
        if self.selected != path {
            self.scroll = 0;
        }
        self.selected = path;
    }

    fn key(&mut self, key: KeyEvent) -> bool {
        if key.modifiers.contains(KeyModifiers::CONTROL)
            && matches!(key.code, KeyCode::Char('c' | 'z'))
        {
            return true;
        }
        match key.code {
            KeyCode::Char('q') => return true,
            KeyCode::Esc if self.panel == Panel::Monitor => return true,
            KeyCode::Esc => {
                self.panel = Panel::Monitor;
                self.scroll = 0;
            }
            KeyCode::Char('h' | '?') => {
                self.panel = if self.panel == Panel::Help {
                    Panel::Monitor
                } else {
                    Panel::Help
                };
                self.scroll = 0;
            }
            KeyCode::Enter | KeyCode::Char('d') => {
                self.panel = if self.panel == Panel::Detail {
                    Panel::Monitor
                } else {
                    Panel::Detail
                };
                self.scroll = 0;
            }
            KeyCode::Char('r') => self.refresh_requested = true,
            KeyCode::PageUp | KeyCode::PageDown | KeyCode::Home | KeyCode::End
                if self.panel == Panel::Monitor =>
            {
                let step = self.page_rows.max(1);
                let last = self.shown.len().saturating_sub(1);
                self.select(self.table.selected().map(|i| match key.code {
                    KeyCode::Home => 0,
                    KeyCode::End => last,
                    KeyCode::PageUp => i.saturating_sub(step),
                    _ => i.saturating_add(step).min(last),
                }));
            }
            KeyCode::PageUp => self.scroll = self.scroll.saturating_sub(5),
            KeyCode::PageDown if self.panel != Panel::Monitor => {
                self.scroll = self.scroll.saturating_add(5).min(80)
            }
            KeyCode::Up | KeyCode::Char('k') if self.panel == Panel::Monitor => {
                self.select(self.table.selected().map(|i| i.saturating_sub(1)))
            }
            KeyCode::Down | KeyCode::Char('j') if self.panel == Panel::Monitor => self.select(
                self.table
                    .selected()
                    .map(|i| (i + 1).min(self.shown.len().saturating_sub(1))),
            ),
            _ => {}
        }
        false
    }
}

pub(crate) async fn run(opts: Options) -> Result<()> {
    anyhow::ensure!(io::stdin().is_terminal() && io::stdout().is_terminal(),
        "the live monitor requires terminal input and output; use `dracon-sync repos --table` or `--json` for scripts");
    #[cfg(unix)]
    let shutdown = {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate())?;
        let mut int = signal(SignalKind::interrupt())?;
        let mut hup = signal(SignalKind::hangup())?;
        let mut suspend = signal(SignalKind::from_raw(libc::SIGTSTP))?;
        async move {
            tokio::select! { _ = term.recv() => {}, _ = int.recv() => {}, _ = hup.recv() => {}, _ = suspend.recv() => {} }
        }
    };
    #[cfg(not(unix))]
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let mut observation = None;
    let mut inventory = None;
    let result = {
        let _screen = Screen::enter()?;
        let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
        tokio::select! {
            result = event_loop(&mut terminal, &opts, &mut observation, &mut inventory) => result,
            _ = shutdown => Ok(()),
        }
    };
    // Restore the terminal before giving the workers a bounded cancellation grace.
    tokio::join!(stop(&mut observation), stop(&mut inventory));
    result
}

async fn stop<T: Send + 'static>(job: &mut Observer<T>) {
    if let Some(job) = job {
        job.stop().await;
    }
}

async fn event_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    opts: &Options,
    observation: &mut Observer<Snapshot>,
    inventory: &mut Observer<model::Inventory>,
) -> Result<()> {
    let mut app = App::default();
    let mut poll = tokio::time::interval(POLL);
    poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut next = Instant::now();
    let mut next_spool = next;
    loop {
        if observation.is_none() && (app.refresh_requested || Instant::now() >= next) {
            app.refresh_requested = false;
            app.refreshing = true;
            // The observer owns its blocking filesystem work on a detached,
            // single-purpose thread. Keeping this job until completion
            // prevents refresh storms from creating overlapping walks, while
            // the terminal loop remains available for input and quit.
            let opts = opts.clone();
            *observation = Some(model::Job::start(move || model::collect(opts))?);
        }
        if inventory.is_none() && Instant::now() >= next_spool {
            let opts = opts.clone();
            *inventory = Some(model::Job::start(move || model::inventory(opts))?);
        }
        if observation
            .as_mut()
            .is_some_and(|job| job.expire(ROW_BUDGET))
        {
            app.last_error = Some("repository observation timed out".into());
        }
        if inventory
            .as_mut()
            .is_some_and(|job| job.expire(SPOOL_BUDGET))
        {
            app.spool_error = true;
        }
        terminal.draw(|frame| draw(frame, &mut app, opts.full_path))?;
        tokio::select! {
            result = receive(observation) => {
                let late = observation.take().is_some_and(|job| job.started.elapsed() >= ROW_BUDGET);
                app.refreshing = false;
                next = Instant::now() + REFRESH;
                match result {
                    Some(Ok(snapshot)) if !late => app.apply(snapshot, opts),
                    Some(Err(error)) if !late => app.last_error = Some(safe_text(&error.to_string())),
                    _ => app.last_error = Some(if late { "repository observation timed out" } else { "observer exited without a sample" }.into()),
                }
            }
            result = receive(inventory) => {
                let late = inventory.take().is_some_and(|job| job.started.elapsed() >= SPOOL_BUDGET);
                next_spool = Instant::now() + SPOOL_REFRESH;
                if let Some(Ok(value)) = result.filter(|_| !late) {
                    app.spool = Some((value, Instant::now()));
                    app.spool_error = false;
                } else {
                    app.spool_error = true;
                }
            }
            _ = poll.tick() => {
                // Bounded per tick so key-repeat cannot starve refresh completion.
                for _ in 0..32 {
                    if !event::poll(Duration::ZERO)? { break; }
                    if let Event::Key(key) = event::read()? {
                        if matches!(key.kind, KeyEventKind::Press | KeyEventKind::Repeat) && app.key(key) { return Ok(()); }
                    }
                }
            }
        }
    }
}

fn legend_height(area: Rect) -> u16 {
    if area.height < 16 {
        2
    } else if area.width >= 224 {
        3
    } else if area.width >= 100 {
        4
    } else {
        5
    }
}

fn draw(frame: &mut Frame<'_>, app: &mut App, full_path: bool) {
    let area = frame.area();
    frame.render_widget(Block::default().style(screen_style()), area);
    let [head, body, legend, foot] = Layout::vertical([
        Constraint::Length(if area.width < 85 { 7 } else { 5 }),
        Constraint::Min(1),
        Constraint::Length(legend_height(area)),
        Constraint::Length(1),
    ])
    .areas(area);
    draw_header(frame, app, head);
    if app.panel == Panel::Help {
        frame.render_widget(
            Paragraph::new(HELP)
                .block(
                    Block::bordered()
                        .title(" Legend / help ")
                        .style(border_style()),
                )
                .style(screen_style())
                .wrap(Wrap { trim: true })
                .scroll((app.scroll, 0)),
            body,
        );
    } else if app.panel == Panel::Detail {
        draw_detail(frame, app, body);
    } else {
        draw_table(frame, app, body, full_path);
    }
    draw_legend(frame, legend);
    frame.render_widget(
        Paragraph::new(" q quit  ↑↓ select  Enter details  r refresh  ? help  PgUp/PgDn page ")
            .style(colored_style(TEAL)),
        foot,
    );
}

fn age(secs: u64) -> String {
    if secs >= 3600 {
        format!("{}h{}m", secs / 3600, secs % 3600 / 60)
    } else if secs >= 60 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{secs}s")
    }
}

fn draw_header(frame: &mut Frame<'_>, app: &App, area: Rect) {
    let f = &app.view.fleet;
    let now = crate::policy::timestamp_secs();
    let current = app.view.scheduler_current(now);
    let rows = || app.shown.iter().map(|&i| &app.view.rows[i]);
    let count = |state| rows().filter(|r| r.activity_at(current).0 == state).count();
    let mem = match f.memory.filter(|_| current) {
        Some(true) => "held",
        Some(false) => "open",
        None => "unknown",
    };
    let publication = f.publishers.filter(|_| current).map_or_else(
        || "unknown".into(),
        |(active, queued)| format!("{active} active / {queued} waiting"),
    );
    let spool = if app.spool_error {
        "unavailable".into()
    } else {
        app.spool.as_ref().map_or_else(
            || "unknown".into(),
            |(inventory, at)| {
                let (dirs, bytes) = inventory.total;
                format!(
                    "{dirs} / {}{} ({})",
                    crate::git::human_bytes(bytes),
                    if bytes >= crate::SPOOL_BACKLOG_ALERT_BYTES {
                        " !"
                    } else {
                        ""
                    },
                    age(at.elapsed().as_secs())
                )
            },
        )
    };
    let freshness = if app.view.sampled == 0 {
        "Loading repository observations".into()
    } else {
        format!(
            "{}sample {} ago",
            if app.last_error.is_some() || now.saturating_sub(app.view.sampled) > 30 {
                "STALE · "
            } else {
                ""
            },
            age(now.saturating_sub(app.view.sampled))
        )
    };
    let sample = app
        .last_error
        .as_ref()
        .map_or(freshness.clone(), |error| format!("{freshness} · {error}"));
    let mode = if current { &f.mode } else { "unobserved" };
    let pause = if app.view.pause_requested
        && now
            .checked_sub(app.view.sampled)
            .is_some_and(|age| age <= model::VIEW_FRESH_SECS)
    {
        " · pause requested"
    } else {
        ""
    };
    let text = vec![
        Line::from(vec![Span::styled(" dracon-sync ", colored_style(TEAL).add_modifier(Modifier::BOLD)), Span::raw(format!("· {mode}{pause} · {} watched / {} shown · {} clean · {} pending · {} active · {} review · {} incomplete", f.inspected, app.shown.len(), count(State::Clean), count(State::Pending), count(State::Queued) + count(State::Working) + count(State::Publishing) + count(State::Retrying), rows().filter(|r| r.concern.is_some()).count(), f.incomplete))]),
        Line::from(format!(" memory {mem} | publication {publication} | aged spools {spool} | {} recorded push holds", f.stuck)),
        Line::from(format!(" {sample}{}", if app.refreshing { " · refreshing" } else { "" })),
    ];
    frame.render_widget(
        Paragraph::new(text)
            .style(screen_style())
            .wrap(Wrap { trim: true })
            .block(
                Block::bordered()
                    .title(" Live repository monitor ")
                    .style(border_style()),
            ),
        area,
    );
}

fn row_color(row: &Row, state: State) -> Color {
    if row.concern.is_some() {
        return RED_SEM;
    }
    match state {
        // Converged is the neutral resting state, not an action: slate,
        // so green keeps meaning "a push just succeeded" in the Push cell.
        State::Clean => SLATE_CLEAN,
        State::Pending | State::Queued => AMBER,
        State::Working | State::Publishing => TEAL,
        State::Retrying => ORANGE,
        State::Blocked => RED_SEM,
        State::Paused => VIOLET,
        State::Unknown => GRAY_DIM,
    }
}
fn counts(row: &Row) -> String {
    row.git
        .as_ref()
        .and_then(|g| g.delta)
        .map_or_else(|| "?/?".into(), |(a, b)| format!("{a}/{b}"))
}

fn compact_age(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m", secs / 60)
    } else if secs < 86_400 {
        format!("{}h", secs / 3600)
    } else {
        format!("{}d", secs / 86_400)
    }
}

fn updated_age(row: &Row, now: u64) -> String {
    row.git
        .as_ref()
        .filter(|g| g.tip.is_some() && g.committed_at > 0)
        .map_or_else(
            || "—".into(),
            |g| compact_age(now.saturating_sub(g.committed_at)),
        )
}

fn push_cell(row: &Row, now: u64) -> (String, Color) {
    match &row.push {
        Some(push) => {
            let (label, color) = if !push.succeeded {
                ("FAIL", RED_SEM)
            } else if row
                .git
                .as_ref()
                .is_some_and(model::GitObservation::is_aligned)
            {
                ("OK", POSITIVE)
            } else {
                ("PAST", GRAY_DIM)
            };
            (
                format!(
                    "{label} {}",
                    compact_age(now.saturating_sub(push.attempted_at))
                ),
                color,
            )
        }
        None => ("— unknown".into(), GRAY_DIM),
    }
}

fn compact_size(bytes: u64) -> String {
    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;
    const KIB: u64 = 1024;
    if bytes >= GIB {
        let value = bytes as f64 / GIB as f64;
        if value >= 10.0 {
            format!("{value:.0}G")
        } else {
            format!("{value:.1}G")
        }
    } else if bytes >= MIB {
        let value = bytes as f64 / MIB as f64;
        if value >= 100.0 {
            format!("{value:.0}M")
        } else {
            format!("{value:.1}M")
        }
    } else if bytes >= KIB {
        format!("{}K", bytes / KIB)
    } else {
        format!("{bytes}B")
    }
}

fn git_size_cell(row: &Row) -> (String, Color) {
    let Some(g) = &row.git else {
        return ("?".into(), GRAY_DIM);
    };
    let (label, comfy_color) = crate::report::size_label(g.git_size_bytes, false);
    let color = match comfy_color {
        comfy_table::Color::Red => RED_SEM,
        comfy_table::Color::Yellow => AMBER,
        comfy_table::Color::White => FG_SOFT,
        comfy_table::Color::DarkGrey => GRAY_DIM,
        _ => GRAY_DIM,
    };
    if g.has_modules {
        if let Some(bytes) = g.git_size_bytes {
            return (format!("{}+?", compact_size(bytes)), color);
        }
    }
    (label, color)
}

fn forge_icon(forge: &str) -> Option<&'static str> {
    if forge.contains("github") {
        Some("🐙")
    } else if forge.contains("gitlab") {
        Some("🦊")
    } else if forge.contains("codeberg") {
        Some("🗻")
    } else {
        None
    }
}

fn owner_cell(row: &Row) -> String {
    let Some(g) = &row.git else {
        return "—".into();
    };
    let mut cell = g
        .push_forges
        .iter()
        .filter_map(|forge| forge_icon(forge))
        .collect::<Vec<_>>()
        .join(" ");
    if let Some(owner) = &g.owner {
        if !cell.is_empty() {
            cell.push(' ');
        }
        cell.push_str(&safe_text(owner));
    }
    if cell.is_empty() {
        "—".into()
    } else {
        cell
    }
}

fn owner_color(row: &Row) -> Color {
    const OWNER_COLORS: [Color; 6] = [
        Color::Rgb(45, 212, 191),
        Color::Rgb(96, 165, 250),
        Color::Rgb(192, 132, 252),
        Color::Rgb(251, 146, 60),
        Color::Rgb(244, 114, 182),
        Color::Rgb(163, 230, 53),
    ];
    let Some(owner) = row.git.as_ref().and_then(|git| git.owner.as_deref()) else {
        return GRAY_DIM;
    };
    let hash = owner.bytes().fold(0usize, |hash, byte| {
        hash.wrapping_mul(31).wrapping_add(byte as usize)
    });
    OWNER_COLORS[hash % OWNER_COLORS.len()]
}

fn repository_label(row: &Row, full_path: bool) -> String {
    let base = if full_path {
        row.path.to_string_lossy().into_owned()
    } else {
        name(&row.path).to_owned()
    };
    let branch = row.git.as_ref().map_or("", |g| g.branch.as_str());
    let display = if branch.is_empty() || branch == "main" || branch == "-" {
        base
    } else {
        format!("{base}⚡{branch}")
    };
    let (vis, badge) = match row.git.as_ref() {
        Some(g) => (
            if g.private == Some(true) {
                "🔒"
            } else {
                "  "
            },
            if g.nested { ">" } else { " " },
        ),
        None => ("  ", " "),
    };
    let concern = if row.concern.is_some() { "! " } else { "" };
    safe_text(&format!("{concern}{vis}{badge} {display}"))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Col {
    Index,
    Status,
    Repository,
    Modified,
    Staged,
    Untracked,
    Excluded,
    AheadBehind,
    Updated,
    Push,
    Owner,
    Commits1h,
    Commits6h,
    Commits24h,
    GitSize,
    Touched,
}

impl Col {
    fn header(self) -> &'static str {
        match self {
            Self::Index => "#",
            Self::Status => "Status",
            Self::Repository => "Repository",
            Self::Modified => "Modified",
            Self::Staged => "Staged",
            Self::Untracked => "Untracked",
            Self::Excluded => "Excluded",
            Self::AheadBehind => "Ahead/Behind",
            Self::Updated => "Updated",
            Self::Push => "Last push",
            Self::Owner => "Owner",
            Self::Commits1h => "1h",
            Self::Commits6h => "6h",
            Self::Commits24h => "24h",
            Self::GitSize => "Git size",
            Self::Touched => "Touched",
        }
    }

    fn constraint(self) -> Constraint {
        match self {
            Self::Index => Constraint::Length(4),
            Self::Status => Constraint::Length(11),
            Self::Repository => Constraint::Min(27),
            Self::Modified | Self::Excluded => Constraint::Length(8),
            Self::Staged => Constraint::Length(6),
            Self::Untracked => Constraint::Length(9),
            Self::AheadBehind => Constraint::Length(12),
            Self::Updated => Constraint::Length(7),
            Self::Push => Constraint::Length(12),
            Self::Owner => Constraint::Length(16),
            Self::Commits1h | Self::Commits6h => Constraint::Length(5),
            Self::Commits24h => Constraint::Length(6),
            Self::GitSize => Constraint::Length(11),
            Self::Touched => Constraint::Length(15),
        }
    }

    fn estimate(self) -> usize {
        match self.constraint() {
            Constraint::Length(width) => width as usize,
            Constraint::Min(width) => width as usize,
            _ => 0,
        }
    }
}

fn table_columns(area_width: u16) -> Vec<Col> {
    use Col::*;
    let mut cols = vec![Index, Status, Repository];
    // Like the print tiers: the per-class change columns need the width;
    // narrower terminals keep the decision columns (status, repository,
    // ahead/behind, updated, push) and the full counts stay in the
    // details view.
    if area_width >= 96 {
        cols.extend([Modified, Staged, Untracked, Excluded]);
    }
    if area_width >= 72 {
        cols.push(AheadBehind);
    }
    cols.extend([
        Updated, Push, Owner, Commits1h, Commits6h, Commits24h, GitSize, Touched,
    ]);
    // Drop the least decision-relevant extras first (the print rich
    // tier's order), funding the repository column.
    let estimate = |cols: &[Col]| {
        cols.iter().map(|c| c.estimate()).sum::<usize>() + cols.len().saturating_sub(1) + 4
    };
    for drop in [Touched, Commits1h, Commits6h, Commits24h, GitSize, Owner] {
        if estimate(&cols) <= area_width as usize {
            break;
        }
        cols.retain(|c| *c != drop);
    }
    cols
}

fn draw_table(frame: &mut Frame<'_>, app: &mut App, area: Rect, full_path: bool) {
    let now = crate::policy::timestamp_secs();
    let current = app.view.scheduler_current(now);
    let cols = table_columns(area.width);
    app.page_rows = usize::from(area.height.saturating_sub(3));
    let headers: Vec<Cell> = cols
        .iter()
        .map(|col| {
            let line = Line::from(col.header());
            Cell::from(match col {
                Col::Modified
                | Col::Staged
                | Col::Untracked
                | Col::Excluded
                | Col::Commits1h
                | Col::Commits6h
                | Col::Commits24h => line.right_aligned(),
                _ => line,
            })
        })
        .collect();
    let widths: Vec<Constraint> = cols.iter().map(|col| col.constraint()).collect();
    let header = TableRow::new(headers)
        .style(colored_style(TEAL).add_modifier(Modifier::BOLD))
        .height(1);

    let number = |value: Option<usize>, zero: &str| {
        let (text, color) = match value {
            None => ("?".to_owned(), GRAY_DIM),
            Some(0) => (zero.to_owned(), GRAY_DIM),
            Some(n) => (n.to_string(), FG_SOFT),
        };
        Cell::from(Line::from(text).right_aligned()).style(colored_style(color))
    };
    let change_cell = |value| number(value, "—");
    let pulse_cell = |value| number(value, "0");

    let rows: Vec<TableRow> = app
        .shown
        .iter()
        .enumerate()
        .map(|(position, &i)| {
            let row = &app.view.rows[i];
            let (state, _, _) = row.activity_at(current);
            let state_color = row_color(row, state);
            let repository_style = if row.concern.is_some() {
                colored_style(RED_SEM).add_modifier(Modifier::BOLD)
            } else {
                screen_style()
            };
            let git = row.git.as_ref();
            let cells: Vec<Cell> = cols
                .iter()
                .map(|col| match col {
                    Col::Index => Cell::from((position + 1).to_string()).style(screen_style()),
                    Col::Status => Cell::from(state.label()).style(colored_style(state_color)),
                    Col::Repository => {
                        Cell::from(repository_label(row, full_path)).style(repository_style)
                    }
                    Col::Modified => change_cell(git.map(|g| g.modified)),
                    Col::Staged => change_cell(git.map(|g| g.staged)),
                    Col::Untracked => change_cell(git.map(|g| g.untracked)),
                    Col::Excluded => change_cell(git.map(|g| g.excluded)),
                    Col::AheadBehind => Cell::from(counts(row)).style(screen_style()),
                    Col::Updated => Cell::from(updated_age(row, now)).style(screen_style()),
                    Col::Push => {
                        let (text, color) = push_cell(row, now);
                        if let Some((result, age)) =
                            text.split_once(' ').filter(|_| row.push.is_some())
                        {
                            Cell::from(Line::from(vec![
                                Span::styled(result.to_owned(), colored_style(color)),
                                Span::styled(format!(" {age}"), colored_style(SLATE_CLEAN)),
                            ]))
                        } else {
                            Cell::from(text).style(colored_style(color))
                        }
                    }
                    Col::Owner => {
                        Cell::from(owner_cell(row)).style(colored_style(owner_color(row)))
                    }
                    Col::Commits1h => pulse_cell(git.map(|g| g.commits[0])),
                    Col::Commits6h => pulse_cell(git.map(|g| g.commits[1])),
                    Col::Commits24h => pulse_cell(git.map(|g| g.commits[2])),
                    Col::GitSize => {
                        let (text, color) = git_size_cell(row);
                        Cell::from(text).style(colored_style(color))
                    }
                    Col::Touched => {
                        let author = git.and_then(|g| {
                            (g.tip.is_some() && !g.author.is_empty()).then_some(g.author.as_str())
                        });
                        match author {
                            Some(author) => {
                                Cell::from(safe_text(author)).style(colored_style(GRAY_DIM))
                            }
                            None => Cell::from("—").style(colored_style(GRAY_DIM)),
                        }
                    }
                })
                .collect();
            TableRow::new(cells).style(screen_style()).height(1)
        })
        .collect();

    let block = Block::bordered()
        .title(" Repositories ")
        .style(border_style());
    if rows.is_empty() {
        frame.render_widget(
            Paragraph::new(if app.view.sampled == 0 {
                "Waiting for the first sample…"
            } else {
                "No repositories match"
            })
            .style(screen_style())
            .block(block),
            area,
        );
    } else {
        frame.render_stateful_widget(
            Table::new(rows, widths)
                .header(header)
                .block(block)
                .style(screen_style())
                .column_spacing(1)
                .row_highlight_style(
                    Style::default()
                        .bg(Color::Rgb(15, 48, 53))
                        .add_modifier(Modifier::BOLD),
                )
                .highlight_symbol("› "),
            area,
            &mut app.table,
        );
    }
}

fn draw_legend(frame: &mut Frame<'_>, area: Rect) {
    if area.height == 0 {
        return;
    }
    let dim = colored_style(GRAY_DIM);
    let spans = vec![
        Span::styled("CLEAN ", colored_style(SLATE_CLEAN)),
        Span::styled("aligned · ", dim),
        Span::styled("QUEUED ", colored_style(AMBER)),
        Span::styled("waiting · ", dim),
        Span::styled("WORKING/PUBLISHING ", colored_style(TEAL)),
        Span::styled("active · ", dim),
        Span::styled("BACKOFF ", colored_style(ORANGE)),
        Span::styled("retry · ", dim),
        Span::styled("BLOCKED ", colored_style(RED_SEM)),
        Span::styled("held · ", dim),
        Span::styled("PAUSED ", colored_style(VIOLET)),
        Span::styled("paused · ", dim),
        Span::styled("UNKNOWN ", colored_style(GRAY_DIM)),
        Span::styled("no fresh evidence · ", dim),
        Span::styled("! ", colored_style(RED_SEM).add_modifier(Modifier::BOLD)),
        Span::styled("review · ", dim),
        Span::styled("Updated ", screen_style()),
        Span::styled("last-commit age · ", dim),
        Span::styled("Push ", screen_style()),
        Span::styled("last recorded result + age · ", dim),
        Span::styled("— ", colored_style(GRAY_DIM)),
        Span::styled("none", dim),
    ];
    let paragraph = Paragraph::new(Line::from(spans))
        .style(screen_style())
        .wrap(Wrap { trim: true });
    if area.height >= 3 {
        frame.render_widget(
            paragraph.block(Block::bordered().title(" Legend ").style(border_style())),
            area,
        );
    } else {
        frame.render_widget(paragraph, area);
    }
}
fn draw_detail(frame: &mut Frame<'_>, app: &App, area: Rect) {
    let mut text = Vec::new();
    if let Some(&i) = app.table.selected().and_then(|i| app.shown.get(i)) {
        let row = &app.view.rows[i];
        let sampled = app.view.sampled;
        let now = crate::policy::timestamp_secs();
        let current = app.view.scheduler_current(now);
        let (state, phase, phase_age) = row.activity_at(current);
        text.push(Line::styled(
            safe_text(name(&row.path)),
            colored_style(row_color(row, state)).add_modifier(Modifier::BOLD),
        ));
        text.push(Line::from(safe_text(&row.path.to_string_lossy())));
        text.push(Line::from(format!(
            "{} · {} · phase age {}",
            state.label(),
            phase,
            phase_age.map_or_else(|| "not measured".into(), age)
        )));
        text.push(Line::from(format!(
            "Updated: {} ago (last commit)",
            updated_age(row, now)
        )));
        let usage = app
            .spool
            .as_ref()
            .filter(|_| !app.spool_error)
            .and_then(|(inventory, _)| inventory.by_repo.get(&row.path));
        text.push(Line::from(usage.map_or_else(
            || "Aged spools: unknown".to_owned(),
            |(dirs, bytes)| format!("Aged spools: {dirs} / {}", crate::git::human_bytes(*bytes)),
        )));
        if let Some(g) = &row.git {
            text.push(Line::from(format!(
                "Branch {} → {} · Ahead/Behind {}",
                safe_text(&g.branch),
                safe_text(g.upstream.as_deref().unwrap_or("no upstream")),
                counts(row)
            )));
            text.push(Line::from(format!(
                "Modified {} · staged {} · untracked {} · excluded {}",
                g.modified, g.staged, g.untracked, g.excluded
            )));
            if g.tip.is_some() {
                text.push(Line::from(format!(
                    "Commit {} ago by {} · {}",
                    compact_age(sampled.saturating_sub(g.committed_at)),
                    safe_text(if g.author.is_empty() {
                        "unknown"
                    } else {
                        &g.author
                    }),
                    safe_text(&g.subject)
                )));
            }
            text.push(Line::from(format!(
                "Commits: {} in last 1h · {} in 6h · {} in 24h",
                g.commits[0], g.commits[1], g.commits[2]
            )));
            text.push(Line::from(format!("Git size: {}", git_size_cell(row).0)));
            {
                let targets = g
                    .push_legs
                    .iter()
                    .zip(g.push_forges.iter())
                    .map(|(leg, forge)| format!("{} ({})", safe_text(leg), safe_text(forge)))
                    .collect::<Vec<_>>()
                    .join(", ");
                text.push(Line::from(format!(
                    "Push to: {} · Owner: {}",
                    if targets.is_empty() {
                        "unknown".into()
                    } else {
                        targets
                    },
                    g.owner
                        .as_deref()
                        .map_or_else(|| "—".to_string(), safe_text)
                )));
            }
        }
        text.push(Line::from(row.push.as_ref().map_or_else(
            || "Last observed push: unknown".into(),
            |p| {
                format!(
                    "Last observed push: {} · {} ago",
                    if p.succeeded { "OK" } else { "FAILED" },
                    compact_age(sampled.saturating_sub(p.attempted_at))
                )
            },
        )));
        if let Some(note) = &row.concern {
            text.push(Line::styled(
                format!("Review: {}", safe_text(note)),
                colored_style(RED_SEM),
            ));
        }
        if let Some(note) = &row.warning {
            text.push(Line::from(format!("Incomplete: {}", safe_text(note))));
        }
    } else {
        text.push(Line::from("No repository selected"));
    }
    frame.render_widget(
        Paragraph::new(text)
            .style(screen_style())
            .wrap(Wrap { trim: true })
            .scroll((app.scroll, 0))
            .block(
                Block::bordered()
                    .title(" Selected repository ")
                    .style(border_style()),
            ),
        area,
    );
}

const HELP: &str = "Read-only monitor · no key changes repositories or daemon state.\n\n↑/↓ or j/k  Select a repository\nEnter / d   Open or close full-screen selected details\nPgUp/PgDn   Page through repositories or scroll help/details\nHome / End  Select first / last repository\nr           Refresh now (one observation at a time)\n? / h       Toggle this expanded legend (a short legend is always shown)\nEsc         Back; q or Ctrl-C quits\n\nAhead/Behind: local commits ahead of / behind the tracked upstream (left/right of the slash); ?/? = unknown.\nUpdated: age of the HEAD commit; the default order is newest Updated first (the print report's order).\nQUEUED: observed admission wait, not a failed push. PENDING: work visible, no current queue evidence.\nWORKING/PUBLISHING: a fresh scheduler phase. BACKOFF: retrying later. BLOCKED: held by scheduler evidence. PAUSED: daemon paused.\n!: current review item. UNKNOWN: inspection or scheduler evidence missing.\nPAST: previous push succeeded, current alignment unconfirmed. Push: last observed result and how long ago it happened, not a verdict on the current tip.\nModified counts use bounded raw comparisons without filters; use --table for the detailed one-shot diagnosis.\nEvents are session observations, not a persistent audit log.\nUse repos --table or --json without a terminal.";
