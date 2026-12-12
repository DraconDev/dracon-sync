use super::*;
use crate::daemon::push_history::Observation;

fn row(path: &str, state: State, tip: &str, push: Option<(u64, bool)>) -> Row {
    Row {
        path: path.into(),
        git: Some(model::GitObservation {
            tip: Some(tip.into()),
            delta: Some(if state == State::Clean {
                (0, 0)
            } else {
                (1, 0)
            }),
            ..Default::default()
        }),
        state,
        phase: state.label(),
        age: Some(9),
        push: push.map(|(attempted_at, succeeded)| Observation {
            version: 1,
            repo: path.into(),
            attempted_at,
            succeeded,
        }),
        concern: None,
        warning: None,
    }
}

fn snapshot(rows: Vec<Row>) -> Snapshot {
    Snapshot {
        rows,
        sampled: 100,
        ..Default::default()
    }
}

#[test]
fn observation_tracks_stable_path_and_distinguishes_transition_from_failure() {
    let opts = Options::default();
    let mut app = App::default();
    app.apply(
        snapshot(vec![
            row("/a/repo", State::Clean, "a", None),
            row("/b/repo", State::Clean, "b", None),
        ]),
        &opts,
    );
    assert!(app.events.is_empty());
    app.select(Some(1));
    app.apply(
        snapshot(vec![
            row("/b/repo", State::Queued, "b", None),
            row("/a/repo", State::Clean, "a", None),
        ]),
        &opts,
    );
    assert_eq!(
        app.selected.as_deref(),
        Some(std::path::Path::new("/b/repo"))
    );
    assert_eq!(app.table.selected(), Some(0));
    assert_eq!(app.events.len(), 1);
    assert_eq!(app.events[0].kind, "QUEUED");

    app.apply(
        snapshot(vec![row(
            "/b/repo",
            State::Retrying,
            "c",
            Some((95, false)),
        )]),
        &opts,
    );
    assert!(app.events.iter().any(|e| e.kind == "HEAD CHANGED"));
    assert!(app.events.iter().any(|e| e.kind == "PUSH FAILED"));
    app.apply(
        snapshot(vec![row("/b/repo", State::Clean, "c", Some((99, true)))]),
        &opts,
    );
    assert_eq!(app.events[0].kind, "RESOLVED");
    assert_eq!(app.events[1].kind, "PUSH OK");
    let len = app.events.len();
    let mut unchanged = row("/b/repo", State::Clean, "c", Some((99, true)));
    unchanged.age = Some(14);
    app.apply(snapshot(vec![unchanged]), &opts);
    assert_eq!(
        app.events.len(),
        len,
        "age updates must not manufacture events"
    );
}

#[test]
fn missing_push_record_and_expired_concern_do_not_invent_events() {
    let opts = Options {
        only_concern: true,
        ..Default::default()
    };
    let mut app = App::default();
    let mut before = row("/repo", State::Clean, "a", Some((95, false)));
    before.concern = Some("previous review".into());
    app.apply(snapshot(vec![before]), &opts);
    assert_eq!(app.shown.len(), 1);
    app.apply(snapshot(vec![row("/repo", State::Clean, "a", None)]), &opts);
    assert!(app.shown.is_empty());
    app.apply(
        snapshot(vec![row("/repo", State::Clean, "a", Some((95, false)))]),
        &opts,
    );
    assert!(app.events.is_empty());
    let mut pending = row("/repo", State::Pending, "a", None);
    pending.concern = Some("review".into());
    app.apply(snapshot(vec![pending]), &opts);
    app.apply(
        snapshot(vec![row("/repo", State::Clean, "a", Some((99, true)))]),
        &opts,
    );
    assert!(app.shown.is_empty());
    assert_eq!(app.events[0].kind, "RESOLVED");
    assert_eq!(app.events[1].kind, "PUSH OK");
}

#[test]
fn activity_expires_even_if_no_new_sample_arrives() {
    let mut snap = snapshot(vec![row("/repo", State::Queued, "a", None)]);
    snap.scheduler_at = Some(100);
    assert_eq!(
        snap.rows[0].activity_at(snap.scheduler_current(130)).0,
        State::Queued
    );
    assert_eq!(
        snap.rows[0].activity_at(snap.scheduler_current(131)),
        (State::Unknown, "no fresh scheduler evidence", None)
    );
    assert!(!snap.scheduler_current(99));
}

#[test]
fn monitor_is_full_width_dark_teal_table_with_visible_legend() {
    let mut terminal = Terminal::new(ratatui::backend::TestBackend::new(120, 34)).unwrap();
    let mut app = App::default();
    app.apply(
        snapshot(vec![row("/repo", State::Queued, "a", None)]),
        &Options::default(),
    );
    terminal.draw(|f| draw(f, &mut app, false)).unwrap();
    let buffer = terminal.backend().buffer();
    let text: Vec<String> = (0..buffer.area.height)
        .map(|y| {
            (0..buffer.area.width)
                .map(|x| buffer.cell((x, y)).expect("buffer cell").symbol())
                .collect()
        })
        .collect();
    let text = text.join("\n");
    assert!(text.contains("Repository"), "missing table header: {text}");
    assert!(text.contains("Modified"), "missing changes column: {text}");
    assert!(
        text.contains("Ahead/Behind"),
        "missing ahead/behind column: {text}"
    );
    assert!(text.contains("Updated"), "missing updated column: {text}");
    assert!(
        !text.contains("M/S/U"),
        "abbreviated header returned: {text}"
    );
    assert!(text.contains("Legend"), "missing visible legend: {text}");
    assert!(text.contains("CLEAN"), "missing legend states: {text}");
    assert_eq!(buffer.cell((0, 0)).expect("buffer cell").bg, BG_DARK);
    assert_eq!(
        buffer
            .cell((buffer.area.width - 1, buffer.area.height - 1))
            .expect("buffer cell")
            .bg,
        BG_DARK
    );
    // Green is reserved for a completed action (a successful push);
    // converged rows are neutral slate and in-flight work is teal.
    let clean = row("/repo", State::Clean, "a", Some((95, true)));
    assert_eq!(row_color(&clean, State::Clean), SLATE_CLEAN);
    assert_eq!(row_color(&clean, State::Working), TEAL);
    assert_eq!(push_cell(&clean, 100), ("OK 5s".into(), POSITIVE));
}

#[test]
fn monitor_pages_by_visible_rows_and_clamps_selection() {
    let mut app = App::default();
    let rows = (0..43)
        .map(|i| row(&format!("/repo{i}"), State::Clean, "a", None))
        .collect();
    app.apply(snapshot(rows), &Options::default());
    let mut terminal = Terminal::new(ratatui::backend::TestBackend::new(120, 34)).unwrap();
    terminal.draw(|f| draw(f, &mut app, false)).unwrap();
    for (code, expected) in [
        (KeyCode::Home, 0),
        (KeyCode::PageDown, 21),
        (KeyCode::End, 42),
        (KeyCode::PageDown, 42),
        (KeyCode::PageUp, 21),
        (KeyCode::Home, 0),
        (KeyCode::PageUp, 0),
    ] {
        assert!(!app.key(KeyEvent::new(code, KeyModifiers::NONE)));
        assert_eq!(app.table.selected(), Some(expected));
        assert_eq!(
            app.selected.as_ref(),
            Some(&app.view.rows[app.shown[expected]].path)
        );
    }
}

#[test]
fn rows_sort_by_updated_descending_and_updated_age_matches() {
    let mut older = row("/old", State::Clean, "a", None);
    older.git.as_mut().unwrap().committed_at = 100;
    let mut newer = row("/newer", State::Clean, "b", None);
    newer.git.as_mut().unwrap().committed_at = 200;
    let mut newest = row("/newest", State::Clean, "c", None);
    newest.git.as_mut().unwrap().committed_at = 300;
    let mut rows = vec![older, newest, newer];
    model::sort_rows(&mut rows, "updated");
    let paths: Vec<_> = rows.iter().map(|r| r.path.display().to_string()).collect();
    assert_eq!(paths, vec!["/newest", "/newer", "/old"]);
    assert_eq!(updated_age(&rows[0], 1000), "11m");
    assert_eq!(updated_age(&rows[2], 1000), "15m");
}

#[test]
fn monitor_handles_narrow_loading_and_expanded_detail_layouts() {
    for (width, height) in [(30, 10), (82, 24), (120, 34)] {
        let mut terminal =
            Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
        let mut app = App::default();
        terminal.draw(|f| draw(f, &mut app, false)).unwrap();
        app.apply(
            snapshot(vec![row("/long/path/長い名前", State::Queued, "a", None)]),
            &Options::default(),
        );
        for panel in [Panel::Monitor, Panel::Detail, Panel::Help] {
            app.panel = panel;
            terminal.draw(|f| draw(f, &mut app, true)).unwrap();
        }
    }
}

#[test]
fn historical_success_is_neutral_for_ahead_dirty_and_unknown_rows() {
    let mut r = row("/repo", State::Working, "a", Some((95, true)));
    assert_eq!(push_cell(&r, 100), ("PAST 5s".into(), GRAY_DIM));
    r.git.as_mut().unwrap().delta = Some((0, 0));
    r.git.as_mut().unwrap().modified = 1;
    assert_eq!(push_cell(&r, 100).1, GRAY_DIM);
    r.git = None;
    assert_eq!(push_cell(&r, 100).1, GRAY_DIM);
    r.push.as_mut().unwrap().succeeded = false;
    assert_eq!(push_cell(&r, 100).1, RED_SEM);
}

#[test]
fn stale_queue_evidence_returns_to_pending() {
    let git = Some(model::GitObservation {
        delta: Some((1, 0)),
        ..Default::default()
    });
    let evidence = crate::daemon::scheduler_evidence::RepoEvidence {
        phase: Some(crate::daemon::scheduler_evidence::Phase::Queued),
        admitted_secs: Some(601),
        eligible: true,
        ..Default::default()
    };
    let (state, phase, age) = model::activity(git.as_ref(), Some(&evidence), "running", false);
    assert_eq!(state, State::Pending);
    assert_eq!(phase, "dispatch queue evidence stale");
    assert_eq!(age, None);
}

#[test]
fn queued_scheduler_evidence_cannot_override_aligned_git_state() {
    let git = Some(model::GitObservation {
        delta: Some((0, 0)),
        ..Default::default()
    });
    let evidence = crate::daemon::scheduler_evidence::RepoEvidence {
        phase: Some(crate::daemon::scheduler_evidence::Phase::Queued),
        admitted_secs: Some(1),
        publication_phase: Some(crate::daemon::scheduler_evidence::Phase::Queued),
        publication_secs: Some(1),
        eligible: false,
        ..Default::default()
    };
    let (state, phase, age) = model::activity(git.as_ref(), Some(&evidence), "running", false);
    assert_eq!(state, State::Clean);
    assert_eq!(phase, "aligned with local upstream ref");
    assert_eq!(age, None);
}
