use super::*;
use crate::daemon::push_history::Observation;

fn row(path: &str, state: State, tip: &str, push: Option<(u64, bool)>) -> Row {
    Row {
        path: path.into(),
        git: Some(model::GitObservation {
            tip: Some(tip.into()),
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
    let mut app = App::default();
    app.apply(snapshot(vec![
        row("/a/repo", State::Clean, "a", None),
        row("/b/repo", State::Clean, "b", None),
    ]));
    assert!(app.events.is_empty());
    app.select(Some(1));
    app.apply(snapshot(vec![
        row("/b/repo", State::Queued, "b", None),
        row("/a/repo", State::Clean, "a", None),
    ]));
    assert_eq!(
        app.selected.as_deref(),
        Some(std::path::Path::new("/b/repo"))
    );
    assert_eq!(app.list.selected(), Some(0));
    assert_eq!(app.events.len(), 1);
    assert_eq!(app.events[0].kind, "QUEUED");

    app.apply(snapshot(vec![row(
        "/b/repo",
        State::Retrying,
        "c",
        Some((95, false)),
    )]));
    assert!(app.events.iter().any(|e| e.kind == "COMMIT"));
    assert!(app.events.iter().any(|e| e.kind == "PUSH FAILED"));
    app.apply(snapshot(vec![row(
        "/b/repo",
        State::Clean,
        "c",
        Some((99, true)),
    )]));
    assert_eq!(app.events[0].kind, "RESOLVED");
    assert_eq!(app.events[1].kind, "PUBLISHED");
    let len = app.events.len();
    let mut unchanged = row("/b/repo", State::Clean, "c", Some((99, true)));
    unchanged.age = Some(14);
    app.apply(snapshot(vec![unchanged]));
    assert_eq!(
        app.events.len(),
        len,
        "age updates must not manufacture events"
    );
}

#[test]
fn monitor_handles_narrow_loading_and_expanded_detail_layouts() {
    for (width, height) in [(30, 10), (82, 24), (120, 34)] {
        let mut terminal =
            Terminal::new(ratatui::backend::TestBackend::new(width, height)).unwrap();
        let mut app = App::default();
        terminal.draw(|f| draw(f, &mut app, false)).unwrap();
        app.apply(snapshot(vec![row(
            "/long/path/長い名前",
            State::Queued,
            "a",
            None,
        )]));
        for panel in [Panel::Monitor, Panel::Detail, Panel::Help] {
            app.panel = panel;
            terminal.draw(|f| draw(f, &mut app, true)).unwrap();
        }
    }
}
