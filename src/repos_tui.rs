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

fn screen_style() -> Style {
    Style::default().fg(Color::White).bg(Color::Black)
}

fn colored_style(color: Color) -> Style {
    Style::default().fg(color).bg(Color::Black)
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
    events: VecDeque<ObservedEvent>,
    last_error: Option<String>,
    refreshing: bool,
    refresh_requested: bool,
    spool: Option<((usize, u64), Instant)>,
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
    inventory: &mut Observer<(usize, u64)>,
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
                        .style(screen_style()),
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
        Paragraph::new(" q quit  ↑↓ select  Enter details  r refresh  ? expanded legend ")
            .style(colored_style(Color::Cyan)),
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
        app.spool.map_or_else(
            || "unknown".into(),
            |((dirs, bytes), at)| {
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
        Line::from(vec![Span::styled(" dracon-sync ", colored_style(Color::Cyan).add_modifier(Modifier::BOLD)), Span::raw(format!("· {mode}{pause} · {} watched / {} shown · {} clean · {} queued · {} review · {} incomplete", f.inspected, app.shown.len(), count(State::Clean), count(State::Queued), rows().filter(|r| r.concern.is_some()).count(), f.incomplete))]),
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
                    .style(screen_style()),
            ),
        area,
    );
}

fn row_color(row: &Row, state: State) -> Color {
    if row.concern.is_some() {
        return Color::Red;
    }
    match state {
        State::Clean => Color::Green,
        State::Working | State::Publishing => Color::Cyan,
        State::Unknown => Color::Gray,
        _ => Color::Yellow,
    }
}
fn counts(row: &Row) -> String {
    row.git
        .as_ref()
        .and_then(|g| g.delta)
        .map_or_else(|| "?/?".into(), |(a, b)| format!("{a}/{b}"))
}
fn change_counts(row: &Row) -> String {
    row.git.as_ref().map_or_else(
        || "?/?/?".into(),
        |g| format!("{}/{}/{}", g.modified, g.staged, g.untracked),
    )
}

fn draw_table(frame: &mut Frame<'_>, app: &mut App, area: Rect, full_path: bool) {
    let current = app.view.scheduler_current(crate::policy::timestamp_secs());
    let show_branch = area.width >= 140;
    let show_changes = area.width >= 96;
    let show_delta = area.width >= 72;
    let show_age = area.width >= 72;

    let mut headers = vec![
        Cell::from("#"),
        Cell::from("Status"),
        Cell::from("Repository"),
    ];
    let mut widths = vec![
        Constraint::Length(4),
        Constraint::Length(11),
        Constraint::Min(14),
    ];
    if show_branch {
        headers.push(Cell::from("Branch"));
        widths.push(Constraint::Length(16));
    }
    if show_changes {
        headers.push(Cell::from("M/S/U"));
        widths.push(Constraint::Length(11));
    }
    if show_delta {
        headers.push(Cell::from("A/B"));
        widths.push(Constraint::Length(8));
    }
    if show_age {
        headers.push(Cell::from("Age"));
        widths.push(Constraint::Length(7));
    }
    headers.push(Cell::from("Push"));
    widths.push(Constraint::Length(6));
    let header = TableRow::new(headers)
        .style(colored_style(Color::Cyan).add_modifier(Modifier::BOLD))
        .height(1);

    let rows: Vec<TableRow> = app
        .shown
        .iter()
        .enumerate()
        .map(|(position, &i)| {
            let row = &app.view.rows[i];
            let (state, _, phase_age) = row.activity_at(current);
            let state_color = row_color(row, state);
            let label = if full_path {
                row.path.to_string_lossy().into_owned()
            } else {
                name(&row.path).to_owned()
            };
            let repository = if row.concern.is_some() {
                format!("! {}", safe_text(&label))
            } else {
                safe_text(&label)
            };
            let repository_style = if row.concern.is_some() {
                colored_style(Color::Red).add_modifier(Modifier::BOLD)
            } else {
                screen_style()
            };
            let (push_text, push_color) = match row.push.as_ref() {
                Some(push) if push.succeeded => ("OK", Color::Green),
                Some(_) => ("FAIL", Color::Red),
                None => ("—", Color::Gray),
            };

            let mut cells = vec![
                Cell::from((position + 1).to_string()).style(screen_style()),
                Cell::from(state.label()).style(colored_style(state_color)),
                Cell::from(repository).style(repository_style),
            ];
            if show_branch {
                let branch = row.git.as_ref().map_or("—", |g| {
                    if g.branch.is_empty() {
                        "—"
                    } else {
                        &g.branch
                    }
                });
                cells.push(Cell::from(safe_text(branch)).style(colored_style(Color::Cyan)));
            }
            if show_changes {
                cells.push(Cell::from(change_counts(row)).style(screen_style()));
            }
            if show_delta {
                cells.push(Cell::from(counts(row)).style(screen_style()));
            }
            if show_age {
                let time = phase_age.map_or_else(|| "—".into(), age);
                cells.push(Cell::from(time).style(screen_style()));
            }
            cells.push(Cell::from(push_text).style(colored_style(push_color)));
            TableRow::new(cells).style(screen_style()).height(1)
        })
        .collect();

    let block = Block::bordered()
        .title(" Repositories ")
        .style(screen_style());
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
                        .fg(Color::Black)
                        .bg(Color::White)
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
    let dim = colored_style(Color::Gray);
    let spans = vec![
        Span::styled("CLEAN ", colored_style(Color::Green)),
        Span::styled("aligned · ", dim),
        Span::styled("QUEUED ", colored_style(Color::Yellow)),
        Span::styled("waiting · ", dim),
        Span::styled("WORKING/PUBLISHING ", colored_style(Color::Cyan)),
        Span::styled("active · ", dim),
        Span::styled("BACKOFF ", colored_style(Color::Yellow)),
        Span::styled("retry · ", dim),
        Span::styled("BLOCKED ", colored_style(Color::Red)),
        Span::styled("held · ", dim),
        Span::styled("PAUSED ", colored_style(Color::Yellow)),
        Span::styled("paused · ", dim),
        Span::styled("UNKNOWN ", colored_style(Color::Gray)),
        Span::styled("no fresh evidence · ", dim),
        Span::styled("! ", colored_style(Color::Red).add_modifier(Modifier::BOLD)),
        Span::styled("review · ", dim),
        Span::styled("A/B ", screen_style()),
        Span::styled("ahead/behind · ", dim),
        Span::styled("M/S/U ", screen_style()),
        Span::styled("modified/staged/untracked · ", dim),
        Span::styled("OK", colored_style(Color::Green)),
        Span::styled("/", dim),
        Span::styled("FAIL", colored_style(Color::Red)),
        Span::styled(" last push", dim),
    ];
    let paragraph = Paragraph::new(Line::from(spans))
        .style(screen_style())
        .wrap(Wrap { trim: true });
    if area.height >= 3 {
        frame.render_widget(
            paragraph.block(Block::bordered().title(" Legend ").style(screen_style())),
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
        let current = app.view.scheduler_current(crate::policy::timestamp_secs());
        let (state, phase, phase_age) = row.activity_at(current);
        text.push(Line::styled(
            safe_text(name(&row.path)),
            colored_style(row_color(row, state)).add_modifier(Modifier::BOLD),
        ));
        text.push(Line::from(safe_text(&row.path.to_string_lossy())));
        text.push(Line::from(format!(
            "{} · {} · age {}",
            state.label(),
            phase,
            phase_age.map_or_else(|| "not measured".into(), age)
        )));
        if let Some(g) = &row.git {
            text.push(Line::from(format!(
                "Branch {} → {} · A/B {}",
                safe_text(&g.branch),
                safe_text(g.upstream.as_deref().unwrap_or("no upstream")),
                counts(row)
            )));
            text.push(Line::from(format!(
                "Worktree candidates {} · staged {} · untracked {}",
                g.modified, g.staged, g.untracked
            )));
            if g.tip.is_some() {
                text.push(Line::from(format!(
                    "Commit {} ago · {}",
                    age(sampled.saturating_sub(g.committed_at)),
                    safe_text(&g.subject)
                )));
            }
        }
        text.push(Line::from(row.push.as_ref().map_or_else(
            || "Last observed push: unknown".into(),
            |p| {
                format!(
                    "Last observed push: {} · {} ago",
                    if p.succeeded { "OK" } else { "FAILED" },
                    age(sampled.saturating_sub(p.attempted_at))
                )
            },
        )));
        if let Some(note) = &row.concern {
            text.push(Line::styled(
                format!("Review: {}", safe_text(note)),
                colored_style(Color::Red),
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
                    .style(screen_style()),
            ),
        area,
    );
}

const HELP: &str = "Read-only monitor · no key changes repositories or daemon state.\n\n↑/↓ or j/k  Select a repository\nEnter / d   Open or close full-screen selected details\nPgUp/PgDn   Scroll help or details\nr           Refresh now (one observation at a time)\n? / h       Toggle this expanded legend (a short legend is always shown)\nEsc         Back; q or Ctrl-C quits\n\nA/B: local commits ahead/behind the tracked upstream; ?/? = unknown.\nQUEUED: observed admission wait, not a failed push. PENDING: work visible, no current queue evidence.\nWORKING/PUBLISHING: a fresh scheduler phase. BACKOFF: retrying later. BLOCKED: held by scheduler evidence. PAUSED: daemon paused.\n!: current review item. UNKNOWN: inspection or scheduler evidence missing.\nPush: last observed result, not a verdict on the current tip.\nWorktree candidates are stat-based without filters; use --table for the detailed one-shot diagnosis.\nEvents are session observations, not a persistent audit log.\nUse repos --table or --json without a terminal.";
