use super::*;

#[test]
fn current_hygiene_intent_is_never_clean_without_git_dirt_or_scheduler_markers() {
    let mut row = RepoReportRow::for_tests("/fixture");
    row.state_flags.push("HYGIENE_PENDING".into());
    assert_ne!(classify(&row), Current::Converged);
    assert!(!label(&row).contains("CLEAN"));
    assert!(
        crate::report::repo_hint(&row.state_flags, false, true).contains("dracon-hygiene-intents/")
    );
    row.state_flags = vec!["HYGIENE_INSPECT_FAILED".into()];
    assert_eq!(classify(&row), Current::Blocked);
}

#[test]
fn current_failed_publication_remains_visible_when_the_upstream_is_current() {
    let mut row = RepoReportRow::for_tests("/fixture");
    row.push_status = "PUSH_STUCK".into();
    row.health.push_failure_matches_tip = true;
    assert_eq!(classify(&row), Current::Stalled);

    row.push_status = "OK".into();
    assert_eq!(classify(&row), Current::Unknown);

    row.health.push_failure_matches_tip = false;
    assert_eq!(classify(&row), Current::Converged);
}

#[test]
fn configured_mirror_lag_is_current_work_after_the_primary_catches_up() {
    let directory = tempfile::tempdir().unwrap();
    let git = git2::Repository::init(directory.path()).unwrap();
    let signature = git2::Signature::now("Report fixture", "report@invalid").unwrap();
    let tree_id = git.treebuilder(None).unwrap().write().unwrap();
    let tree = git.find_tree(tree_id).unwrap();
    let initial = git
        .commit(Some("HEAD"), &signature, &signature, "Initial", &tree, &[])
        .unwrap();
    let parent = git.find_commit(initial).unwrap();
    let latest = git
        .commit(
            Some("HEAD"),
            &signature,
            &signature,
            "Latest",
            &tree,
            &[&parent],
        )
        .unwrap();
    for (remote, tip) in [
        ("origin", latest),
        ("gitlab", initial),
        ("current-mirror", latest),
        ("excluded", initial),
    ] {
        git.reference(
            &format!("refs/remotes/{remote}/main"),
            tip,
            false,
            "fixture",
        )
        .unwrap();
    }
    let mut row = RepoReportRow::for_tests("/fixture");
    row.health.mirror_unpublished = super::super::mirror_unpublished(
        directory.path(),
        &latest.to_string(),
        "main",
        &["origin".into(), "gitlab".into(), "current-mirror".into()],
    );
    assert_eq!(
        row.health.mirror_unpublished,
        BTreeMap::from([("gitlab".into(), 1)])
    );
    assert_eq!(classify(&row), Current::Unknown);
    row.health.scheduler = Some(RepoEvidence {
        phase: Some(Phase::Pushing),
        ..Default::default()
    });
    assert_eq!(classify(&row), Current::Publishing);
}

#[test]
fn current_convergence_output_table_is_independent_of_push_history_and_commit_age() {
    // name, dirty, ahead, phase, eligible dirty age, admission age, excluded,
    // legacy dispatch status, expected current state, visible label.
    let cases = [
        (
            "queued",
            true,
            0,
            Some(Phase::Queued),
            None,
            None,
            0,
            "OK",
            Current::Queued,
            "QUEUED",
        ),
        (
            "started",
            true,
            1,
            Some(Phase::Working),
            Some(5000),
            None,
            0,
            "PENDING",
            Current::Working,
            "WORKING",
        ),
        (
            // Publication is distinct from success: the tip is not on the
            // remotes yet, so the label must never read CLEAN/WORKING.
            "publishing",
            false,
            3,
            Some(Phase::Pushing),
            Some(5000),
            None,
            0,
            "PENDING",
            Current::Publishing,
            "PUBLISHING",
        ),
        (
            "committing",
            true,
            1,
            Some(Phase::Committing),
            Some(5000),
            None,
            0,
            "PENDING",
            Current::Working,
            "WORKING",
        ),
        (
            "checking",
            true,
            0,
            Some(Phase::Inspecting),
            None,
            None,
            0,
            "OK",
            Current::Queued,
            "QUEUED",
        ),
        (
            "retry",
            true,
            1,
            Some(Phase::Retrying),
            Some(5000),
            None,
            0,
            "PENDING",
            Current::Retrying,
            "RETRYING",
        ),
        (
            "cancelling",
            true,
            0,
            Some(Phase::Cancelling),
            Some(5000),
            None,
            0,
            "OK",
            Current::Retrying,
            "RETRYING",
        ),
        (
            "excluded",
            false,
            0,
            None,
            None,
            None,
            3,
            "OK",
            Current::Excluded,
            "EXCLUDED",
        ),
        (
            "starved",
            true,
            0,
            None,
            Some(900),
            None,
            0,
            "OK",
            Current::Stalled,
            "STALLED",
        ),
        (
            "recent admission",
            true,
            0,
            None,
            Some(5000),
            Some(10),
            0,
            "OK",
            Current::Queued,
            "QUEUED",
        ),
        (
            "new edits old commit",
            true,
            0,
            None,
            None,
            None,
            0,
            "OK",
            Current::Unknown,
            "UNKNOWN",
        ),
        (
            "recent failure with retry budget remaining",
            false,
            1,
            None,
            None,
            None,
            0,
            "STUCK",
            Current::Unknown,
            "UNKNOWN",
        ),
        (
            "legacy failure without scheduler evidence",
            false,
            1,
            None,
            None,
            None,
            0,
            "FAIL",
            Current::Unknown,
            "UNKNOWN",
        ),
        (
            "budget exhausted",
            false,
            1,
            None,
            None,
            None,
            0,
            "PUSH_STUCK",
            Current::Stalled,
            "STALLED",
        ),
        (
            "idle old failure",
            false,
            0,
            None,
            None,
            None,
            0,
            "FAIL",
            Current::Converged,
            "CLEAN",
        ),
        (
            "idle old budget",
            false,
            0,
            None,
            None,
            None,
            0,
            "PUSH_STUCK",
            Current::Converged,
            "CLEAN",
        ),
    ];
    for (name, dirty, ahead, phase, dirty_age, admitted, excluded, dispatch, expected, visible) in
        cases
    {
        for succeeded in [true, false] {
            let mut row = RepoReportRow::for_tests("/fixture");
            row.modified = usize::from(dirty);
            row.ahead = ahead;
            row.excluded_dirty = excluded;
            row.push_status = dispatch.into();
            row.last_when = "90 days ago".into();
            row.state_cause = StateCause::Stalled; // Deliberately misleading old inference.
            row.health.scheduler =
                (phase.is_some() || dirty_age.is_some()).then_some(RepoEvidence {
                    phase,
                    dirty_secs: dirty_age,
                    admitted_secs: admitted,
                    eligible: dirty_age.is_some(),
                    ..Default::default()
                });
            row.health.last_push = Some(Observation {
                version: 1,
                repo: row.repo.clone(),
                attempted_at: super::super::timestamp_secs() - 600,
                succeeded,
            });
            assert_eq!(classify(&row), expected, "{name}, history={succeeded}");
            assert!(
                super::super::status_pair(&row).0.contains(visible),
                "{name}"
            );
            assert!(
                label(&row).contains(if expected == Current::Converged {
                    "idle"
                } else {
                    visible
                }),
                "{name}"
            );
            assert!(push(&row).0.contains(if succeeded { "OK" } else { "FAIL" }));
            // JSON exposes the same typed current state as human output.
            row.health.current = classify(&row);
            let json = serde_json::to_value(&row).unwrap();
            assert_eq!(
                json["health"]["current"],
                serde_json::to_value(expected).unwrap()
            );
            assert_eq!(json["health"]["last_push"]["succeeded"], succeeded);
            let summary = super::super::summary_what(&row, 200);
            assert!(
                summary.contains(if succeeded {
                    "last push: ✅ OK"
                } else {
                    "last push: ❌ FAIL"
                }),
                "summary must name historical results: {summary}"
            );
            let table =
                super::super::build_repos_rich_table(std::slice::from_ref(&row), false, 200)
                    .to_string();
            assert!(table.contains(visible), "actual table for {name}: {table}");
            assert!(
                table.contains(if succeeded { "✅ OK" } else { "❌ FAIL" }),
                "history and convergence must both remain visible: {table}"
            );
        }
    }
}

#[test]
fn exhausted_publication_budget_is_not_hidden_by_local_commit_activity() {
    use crate::daemon::scheduler_evidence::Snapshot;
    for phase in [
        None,
        Some(Phase::Working),
        Some(Phase::Committing),
        Some(Phase::Queued),
        Some(Phase::Inspecting),
        Some(Phase::Retrying),
        Some(Phase::Pushing),
        Some(Phase::Blocked),
    ] {
        let mut row = RepoReportRow::for_tests("/fixture/continuously-edited");
        row.modified = 1;
        row.ahead = 694;
        row.push_status = "PUSH_STUCK".into();
        let snapshot = Snapshot {
            version: 1,
            written_at: 100,
            mode: "running".into(),
            memory_admission_held: None,
            repos: [(
                std::path::PathBuf::from(&row.repo),
                RepoEvidence {
                    phase,
                    eligible: false,
                    ..Default::default()
                },
            )]
            .into(),
        };
        let mut rows = [row];
        super::super::apply_report_scheduler_snapshot(&mut rows, Some(&snapshot), 100);
        let row = &rows[0];
        let expected = match phase {
            Some(Phase::Pushing) => Current::Publishing,
            Some(Phase::Blocked) => Current::Blocked,
            _ => Current::Stalled,
        };
        assert_eq!(row.health.current, expected, "phase={phase:?}");
        assert_eq!(row.active, expected == Current::Publishing);
        assert_eq!(row.warn, expected != Current::Publishing);
        assert_eq!(
            row.health.scheduler.as_ref().unwrap().phase,
            phase,
            "retain the separate actor evidence rather than hiding local work"
        );
        let output = serde_json::to_value(row).unwrap();
        assert_eq!(output["warn"], expected != Current::Publishing);
        assert_eq!(
            output["health"]["current"],
            serde_json::to_value(expected).unwrap()
        );
    }
}

#[test]
fn rich_rendered_states_keep_complete_activity_and_single_line_rows() {
    let states = [
        Current::Converged,
        Current::Excluded,
        Current::Queued,
        Current::Working,
        Current::Retrying,
        Current::Stalled,
        Current::Blocked,
        Current::Paused,
        Current::Unknown,
    ];
    let mut rows = Vec::new();
    for state in states {
        let mut row = RepoReportRow::for_tests(&format!(
            "/fixture/長い名前-👩‍💻-e\u{301}-{state:?}-very-long-repository"
        ));
        row.modified = usize::from(state != Current::Converged);
        row.ahead = usize::from(state == Current::Working);
        row.last_author = "作者👩‍💻".into();
        row.commits_24h = 12345;
        row.hint = format!("reason for {state:?}");
        match state {
            Current::Excluded => row.push_status = "BLOCKED".into(),
            Current::Queued | Current::Working | Current::Retrying | Current::Blocked => {
                let phase = match state {
                    Current::Queued => Phase::Queued,
                    Current::Working => Phase::Working,
                    Current::Retrying => Phase::Retrying,
                    _ => Phase::Blocked,
                };
                row.health.scheduler = Some(RepoEvidence {
                    phase: Some(phase),
                    ..Default::default()
                });
            }
            Current::Stalled => {
                row.health.scheduler = Some(RepoEvidence {
                    eligible: true,
                    dirty_secs: Some(900),
                    ..Default::default()
                })
            }
            Current::Paused => row.frozen_secs = Some(1),
            _ => {}
        }
        assert_eq!(classify(&row), state);
        rows.push(row);
    }
    // CHANGED 2026-11-01: the Rich floor is RICH_TIER_MIN_COLS, not the old
    // hardcoded 165 (the derived STATUS column needs 2 more columns).
    for width in [super::super::RICH_TIER_MIN_COLS, 200, 240, 320] {
        let output = super::super::build_repos_rich_table(&rows, false, width).to_string();
        assert_eq!(
            output.lines().count(),
            rows.len() + 4,
            "wrapped at {width}: {output}"
        );
        let mut visible_widths = output.lines().map(|line| {
            // Measure the text, not the escape codes: comfy-table styles the
            // table with ANSI colours when stdout is a terminal, and the
            // escapes occupy no columns on screen. The Nix build's stdout
            // is styled, a piped test run is not, and the width must be the
            // same either way.
            let visible = crate::visibility::strip_ansi(line);
            unicode_width::UnicodeWidthStr::width(visible.as_str())
        });
        let table_width = visible_widths.next().unwrap();
        assert!(table_width <= usize::from(width), "{output}");
        assert!(visible_widths.all(|line_width| line_width == table_width));
        for row in &rows {
            let label = status(row).0;
            assert_eq!(output.matches(label).count(), 1, "label {label}: {output}");
        }
        assert!(!output.contains("WORKING ("));
        println!("=== rich renderer {width} columns ===\n{output}");
    }
    // Forced rich below its supported floor must remain non-panicking.
    let narrow = super::super::build_repos_rich_table(&rows, false, 80).to_string();
    assert!(narrow.contains("STATUS") && narrow.contains("OWNER"));
    assert!(!narrow.contains("MIRROR LAG"));
}

#[test]
fn behind_counts_do_not_prove_a_pull_blocker() {
    for (phase, expected, visible) in [
        (None, Current::Unknown, "UNKNOWN"),
        (Some(Phase::Working), Current::Working, "WORKING"),
        (Some(Phase::Queued), Current::Queued, "QUEUED"),
        (Some(Phase::Retrying), Current::Retrying, "RETRYING"),
        (Some(Phase::Blocked), Current::Blocked, "BLOCKED"),
    ] {
        let mut row = RepoReportRow::for_tests("/fixture");
        row.behind = 2;
        row.state_flags.push("STUCK_PULL".into());
        row.health.scheduler = phase.map(|phase| RepoEvidence {
            phase: Some(phase),
            ..Default::default()
        });
        assert_eq!(classify(&row), expected, "phase={phase:?}");
        row.health.current = classify(&row);
        let json = serde_json::to_value(&row).unwrap();
        assert_eq!(
            json["health"]["current"],
            serde_json::to_value(expected).unwrap()
        );
        let table = super::super::build_repos_rich_table(std::slice::from_ref(&row), false, 200)
            .to_string();
        assert!(table.contains(visible), "phase={phase:?}: {table}");
        // Real history/pack safety guards must still win over started work.
        row.pack_too_large = true;
        assert_eq!(classify(&row), Current::Blocked);
    }
}

#[test]
fn current_convergence_freeze_block_and_missing_history_are_explicit() {
    let mut row = RepoReportRow::for_tests("/fixture");
    row.modified = 1;
    row.frozen_secs = Some(5000);
    assert_eq!(classify(&row), Current::Paused);
    row.modified = 0;
    assert_eq!(
        classify(&row),
        Current::Converged,
        "frozen idle is not unhealthy"
    );
    row.push_status = "BROKEN".into();
    assert_eq!(classify(&row), Current::Blocked);
    row.push_status = "BLOCKED".into();
    assert_eq!(
        classify(&row),
        Current::Excluded,
        "ownership opt-out is not a fake live worker"
    );
    assert_eq!(
        push(&row).0,
        "— unknown",
        "an old remote commit is not push evidence"
    );
}

#[test]
fn demotion_stays_visible_after_sync_converges() {
    let mut row = RepoReportRow::for_tests("/fixture");
    row.state_flags = vec![crate::report::DEMOTION_FLAG.to_string()];
    row.hint = "asset retirement admitted under warn mode".into();
    super::super::apply_report_scheduler_snapshot(std::slice::from_mut(&mut row), None, 100);

    assert_eq!(classify(&row), Current::Converged);
    assert_eq!(status(&row).0, LABEL_REVIEW);
    assert!(row.concern);
    assert!(super::super::rich_hint_link_out(&[row], 165)
        .unwrap()
        .contains("asset retirement recorded"));
}

/// ADDED 2026-11-20: ~/.dracon and deathrun showed ❔ UNKNOWN while the
/// daemon was committing/pushing every few seconds — the scheduler entry is
/// blank between passes. Fresh activity (successful push or tip commit) inside
/// the window is WORKING / PUBLISHING; every weaker shape stays UNKNOWN.
#[test]
fn blank_scheduler_entry_with_fresh_activity_is_working_or_publishing() {
    let now = super::super::timestamp_secs();
    let push = |age: u64, succeeded: bool| Observation {
        version: 1,
        repo: "/fixture".into(),
        attempted_at: now - age,
        succeeded,
    };
    let stale = (now - 3600) as i64;
    let mut row = RepoReportRow::for_tests("/fixture");
    row.modified = 1;
    row.push_status = "OK".into();
    row.last_unix = stale;
    row.health.scheduler = Some(RepoEvidence::default());

    // ~/.dracon shape: dirty, just pushed successfully.
    row.health.last_push = Some(push(20, true));
    assert_eq!(classify(&row), Current::Working);
    assert!(status(&row).0.contains("WORKING"));

    // deathrun shape: commit seconds old, push about to start; the recorded
    // push is the previous one, minutes ago.
    row.ahead = 1;
    row.last_unix = (now - 5) as i64;
    row.health.last_push = Some(push(180, true));
    assert_eq!(classify(&row), Current::Publishing);

    // No scheduler entry at all: a genuine evidence gap.
    row.health.scheduler = None;
    assert_eq!(classify(&row), Current::Unknown);
    row.health.scheduler = Some(RepoEvidence::default());

    // Nothing recent: old push and old tip commit.
    row.last_unix = stale;
    row.health.last_push = Some(push(BETWEEN_PASSES_SECS + 1, true));
    assert_eq!(classify(&row), Current::Unknown);

    // A FAILED last push never reads as healthy work, even with a fresh commit.
    row.last_unix = (now - 5) as i64;
    row.health.last_push = Some(push(5, false));
    assert_eq!(classify(&row), Current::Unknown);

    // A future commit timestamp (clock skew) is not fresh evidence.
    row.last_unix = (now + 600) as i64;
    row.health.last_push = None;
    assert_eq!(classify(&row), Current::Unknown);
}
