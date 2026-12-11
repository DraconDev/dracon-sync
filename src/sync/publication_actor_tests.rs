//! End-to-end behavioural regressions for independent local progress and
//! owned publication. These drive the production `sync_repo` entry, real Git
//! hooks, real bare remotes, and real commits — not a hand-rolled push call.
use super::*;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;

struct PublicationSlots {
    primary: Arc<Semaphore>,
    heavy: Arc<Semaphore>,
}

impl PublicationSlots {
    fn new() -> Self {
        Self {
            primary: Arc::new(Semaphore::new(2)),
            heavy: Arc::new(Semaphore::new(1)),
        }
    }
}

fn git(cwd: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new(crate::policy::git_binary())
        .args(["-c", "core.hooksPath=/dev/null"])
        .args(args)
        .current_dir(cwd)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "git {args:?} in {}: {}",
        cwd.display(),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

struct Fixture {
    root: tempfile::TempDir,
    repo: PathBuf,
    bare: PathBuf,
}

impl Fixture {
    /// `blocked` installs a real pre-push hook that parks until released.
    fn new(name: &str, blocked: bool) -> Self {
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join(name);
        let bare = root.path().join(format!("{name}-remote.git"));
        std::fs::create_dir(&repo).unwrap();
        git(
            root.path(),
            &["init", "--bare", "--quiet", bare.to_str().unwrap()],
        );
        git(&repo, &["init", "--quiet", "-b", "main"]);
        // Inherit the configured operator identity: fixtures must never
        // manufacture an author or override the repository identity.
        git(&repo, &["remote", "add", "origin", bare.to_str().unwrap()]);
        // Real watched repositories track their published branch; without
        // this, ahead/behind is undefined and the push gate cannot be
        // exercised. Identity is inherited, never overridden here.
        git(&repo, &["config", "branch.main.remote", "origin"]);
        git(&repo, &["config", "branch.main.merge", "refs/heads/main"]);
        let hooks = root.path().join("hooks");
        std::fs::create_dir(&hooks).unwrap();
        git(
            &repo,
            &["config", "core.hooksPath", hooks.to_str().unwrap()],
        );
        if blocked {
            // The hook must also terminate if test cleanup has to remove its
            // checkout after a hard abort. Publish the refspec evidence before
            // signalling that the upload is blocked.
            let hook = hooks.join("pre-push");
            std::fs::write(
                &hook,
                "#!/bin/sh\nset -eu\nread -r local_ref local_oid remote_ref remote_oid || true\nprintf '%s\\n' \"$local_oid\" > ../hook-tip\ntouch ../hook-entered\ndeadline=$(($(date +%s) + 90))\nwhile [ ! -e ../hook-release ]; do\n [ -d \"$PWD\" ] || exit 1\n [ \"$(date +%s)\" -lt \"$deadline\" ] || exit 1\n sleep 0.05\ndone\nif [ -e ../hook-reject ]; then\n echo 'Pre-push: 4-gate FAILED (fixture refusal)' >&2\n exit 1\nfi\n",
            )
            .unwrap();
            std::fs::set_permissions(hook, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        std::fs::write(repo.join("data"), "initial\n").unwrap();
        git(&repo, &["add", "--", "data"]);
        git(&repo, &["commit", "--quiet", "-m", "fixture baseline"]);
        Self { root, repo, bare }
    }

    fn remote_tip(&self) -> String {
        let out = std::process::Command::new(crate::policy::git_binary())
            .args(["rev-parse", "--verify", "refs/heads/main"])
            .current_dir(&self.bare)
            .output()
            .unwrap();
        if out.status.success() {
            String::from_utf8(out.stdout).unwrap().trim().to_owned()
        } else {
            String::new()
        }
    }

    fn released(&self) {
        std::fs::write(self.root.path().join("hook-release"), "go").unwrap();
    }

    async fn wait_for(&self, rel: &str, within: u64) {
        let path = self.root.path().join(rel);
        tokio::time::timeout(Duration::from_secs(within), async {
            while !path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{} never appeared", path.display()));
    }

    /// One production sync pass: commit everything and publish it.
    fn sync(&self, local: &Arc<Semaphore>, slots: &PublicationSlots) -> SyncGuard {
        self.sync_in_mode(local, slots, false)
    }

    fn sync_in_mode(
        &self,
        local: &Arc<Semaphore>,
        slots: &PublicationSlots,
        daemon: bool,
    ) -> SyncGuard {
        let repo = self.repo.clone();
        let policy_path = self.root.path().join("policy.toml");
        let local = local.clone();
        let primary = slots.primary.clone();
        let heavy = slots.heavy.clone();
        SyncGuard(Some(tokio::spawn(async move {
            let policy: SyncPolicy = toml::from_str("push_retries = 1").unwrap();
            let permit = local.clone().acquire_owned().await.unwrap();
            // The production entry owns admission: it takes publication
            // ownership when free, or commits behind the current publisher.
            let work = crate::git::push_resources::with_local_work(local, permit, async move {
                let mut failures = HashMap::new();
                sync_repo_with_ahead_since(
                    &repo,
                    &policy,
                    &std::collections::BTreeSet::new(),
                    120,
                    Some(&mut failures),
                    false,
                    None,
                    None,
                    false,
                )
                .await
                .unwrap()
            });
            let work = crate::git::push_resources::with_test_publication_lanes(
                primary,
                heavy,
                Box::pin(work),
            );
            if daemon {
                crate::git::push_resources::daemon_scope(policy_path, Box::pin(work)).await
            } else {
                Box::pin(work).await
            }
        })))
    }

    async fn wait_for_tip_after(&self, previous: &str) -> String {
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let tip = git(&self.repo, &["rev-parse", "HEAD"]);
                if tip != previous {
                    git(&self.repo, &["merge-base", "--is-ancestor", previous, &tip]);
                    return tip;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("local commit did not advance the tip during publication")
    }

    /// Wait until this fixture's publication lease is free again, i.e. the
    /// previous round has fully torn down (a dropped task releases it).
    async fn publication_released(&self, within: u64) {
        tokio::time::timeout(Duration::from_secs(within), async {
            loop {
                let acquired = crate::git::sync_lease::try_acquire_publication(&self.repo)
                    .unwrap()
                    .is_some();
                if acquired {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("publication ownership was never released");
    }
}

struct SyncGuard(Option<tokio::task::JoinHandle<SyncOutcome>>);
impl Drop for SyncGuard {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}
impl SyncGuard {
    async fn join(mut self, within: u64) -> SyncOutcome {
        let outcome = tokio::time::timeout(Duration::from_secs(within), self.0.as_mut().unwrap())
            .await
            .expect("sync did not settle within its bounded budget");
        self.0.take();
        outcome.unwrap()
    }
}

/// A hard-aborted test cannot run Rust Drop. Its hook must not spin forever
/// after the fixture directory is removed by the next recovery attempt.
#[tokio::test]
async fn abandoned_fixture_hook_exits_when_its_checkout_disappears() {
    let fixture = Fixture::new("abandoned", true);
    let mut child = tokio::process::Command::new(fixture.root.path().join("hooks/pre-push"))
        .current_dir(&fixture.repo)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    fixture.wait_for("hook-entered", 10).await;
    drop(fixture);
    let status = tokio::time::timeout(Duration::from_secs(10), child.wait())
        .await
        .expect("abandoned hook survived removal of its checkout")
        .unwrap();
    assert!(!status.success(), "abandoned hook must refuse publication");
}

/// The core contract: a blocked publication in repository A must not stop
/// repository B from committing AND publishing, and it must not stop a SECOND
/// real commit in A from landing while A's upload is still blocked. A released
/// round publishes its own pin; bounded follow-up rounds converge the remote on
/// A's newest tip.
#[tokio::test]
async fn blocked_publication_does_not_stall_cross_repo_or_same_repo_commits() {
    let a = Fixture::new("a", true);
    let b = Fixture::new("b", false);
    let local = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    let slots = PublicationSlots::new();
    let a_baseline = git(&a.repo, &["rev-parse", "HEAD"]);
    let b_baseline = git(&b.repo, &["rev-parse", "HEAD"]);

    // A publishes a first commit, then its hook parks the upload.
    std::fs::write(a.repo.join("data"), "A first commit\n").unwrap();
    let first = a.sync(&local, &slots);
    a.wait_for("hook-entered", 20).await;
    let a_pinned = git(&a.repo, &["rev-parse", "HEAD"]);
    assert_ne!(a_pinned, a_baseline);
    // The pin happened under local ownership and the upload is genuinely
    // blocked: nothing has reached the bare remote yet.
    assert_eq!(a.remote_tip(), "");

    // B must be able to commit and publish while A's hook is still parked.
    std::fs::write(b.repo.join("data"), "B concurrent commit\n").unwrap();
    let b_outcome = b.sync(&local, &slots).join(60).await;
    b.publication_released(30).await;
    let b_published = b.remote_tip();
    assert_ne!(
        b_published, "",
        "B must publish while A's push hook is blocked (outcome {b_outcome:?})"
    );
    // A pinned round publishes ITS pin; a repo that keeps accepting edits may
    // have produced newer commits during that upload. Those are published by
    // the next round, so one follow-up dispatch must converge the remote on
    // B's newest tip.
    let b_tip = git(&b.repo, &["rev-parse", "HEAD"]);
    assert_ne!(b_tip, b_baseline, "B must commit during A's blocked push");
    if b_published != b_tip {
        let b_follow_up = b.sync(&local, &slots).join(60).await;
        b.publication_released(30).await;
        assert_eq!(
            b.remote_tip(),
            git(&b.repo, &["rev-parse", "HEAD"]),
            "a follow-up round must publish B's newest tip ({b_follow_up:?})"
        );
    }
    assert!(
        a.remote_tip().is_empty(),
        "A's remote must still be empty while its hook is parked"
    );

    // A SECOND real commit in A while the FIRST upload is still blocked. No
    // further dispatch happens: the only thing that can commit here is the
    // running worker's own local refresh, which is exactly what the contract
    // requires (the scheduler's in-flight reservation would skip a redispatch).
    std::fs::write(a.repo.join("second"), "A second commit during push\n").unwrap();
    let a_second = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Ok(text) = std::process::Command::new(crate::policy::git_binary())
                .args(["log", "-1", "--format=%H", "--", "second"])
                .current_dir(&a.repo)
                .output()
            {
                let sha = String::from_utf8_lossy(&text.stdout).trim().to_owned();
                if !sha.is_empty() {
                    return sha;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("a second commit in A was blocked by A's own in-flight publication");
    assert_ne!(a_second, a_pinned);
    assert!(
        a.remote_tip().is_empty(),
        "the remote must not receive A before its hook is released"
    );

    // Release the blocked hook: the PINNED round completes and publishes its
    // pinned tip — not silently retargeted at newer HEAD.
    a.released();
    let first_outcome = first.join(90).await;
    assert!(matches!(
        first_outcome,
        SyncOutcome::Synced
            | SyncOutcome::PushFailed
            | SyncOutcome::PushPaused
            | SyncOutcome::StagedPending
    ));
    if first_outcome == SyncOutcome::StagedPending {
        assert_ne!(
            git(&a.repo, &["rev-parse", "HEAD"]),
            a_pinned,
            "pending is justified by real newer local intent, not a fabricated successful push"
        );
    }
    assert_eq!(
        a.remote_tip(),
        a_pinned,
        "the released round publishes its own pinned tip"
    );
    // Follow-up rounds must eventually converge the remote on the newest tip.
    // A round publishes ITS pin, and A keeps accepting edits, so this is
    // bounded convergence rather than "the first follow-up round wins".
    let mut last = first_outcome;
    for _ in 0..4 {
        if a.remote_tip() == git(&a.repo, &["rev-parse", "HEAD"]) {
            break;
        }
        last = a.sync(&local, &slots).join(90).await;
        a.publication_released(30).await;
    }
    let newest = git(&a.repo, &["rev-parse", "HEAD"]);
    assert!(
        a_second == newest
            || git(
                &a.repo,
                &["merge-base", "--is-ancestor", &a_second, &newest]
            )
            .is_empty(),
        "the second commit built during the blocked push must survive"
    );
    assert_eq!(
        a.remote_tip(),
        newest,
        "publication must converge the remote on A's newest tip ({last:?})"
    );
}

#[tokio::test]
async fn failed_pinned_upload_does_not_blame_newer_commit() {
    assert_failed_pin(false).await;
}

#[tokio::test]
async fn failed_destination_upload_uses_admitted_pin_not_planned_or_newer_tip() {
    assert_failed_pin(true).await;
}

async fn assert_failed_pin(daemon: bool) {
    use crate::test_helpers::EnvRestorer;
    let state = tempfile::tempdir().unwrap();
    let path = state.path().to_str().unwrap();
    let _ledger = EnvRestorer::new("DRACON_SYNC_STATE_DIR", path);
    let _artifacts = EnvRestorer::new("XDG_STATE_HOME", path);
    let _isolation = EnvRestorer::new("DRACON_SYNC_PUSH_ISOLATION", "0");
    // Keep freeze-marker reads inside the fixture without changing the Git
    // identity inherited by fixture commits from the operator or CI.
    let git_config = dirs::config_dir().unwrap();
    let home = dirs::home_dir().unwrap();
    let dot_gitconfig = home.join(".gitconfig");
    if dot_gitconfig.exists() {
        std::os::unix::fs::symlink(dot_gitconfig, state.path().join(".gitconfig")).unwrap();
    }
    let _config = EnvRestorer::new("XDG_CONFIG_HOME", git_config.to_str().unwrap());
    let _home = EnvRestorer::new("HOME", path);
    let _freeze = EnvRestorer::new("DRACON_SYNC_FREEZE", "0");
    let fixture = Fixture::new("failed-pin", true);
    git(&fixture.repo, &["push", "origin", "main"]);
    let baseline = fixture.remote_tip();
    let local = Arc::new(Semaphore::new(1));
    let slots = PublicationSlots::new();
    std::fs::write(fixture.repo.join("data"), "first unpublished change\n").unwrap();

    let planned = if daemon {
        // Enter through the clean/ahead path. Block only publication so that
        // the actor can make another commit after planning, before admission.
        git(&fixture.repo, &["add", "--", "data"]);
        git(&fixture.repo, &["commit", "-m", "initial planned tip"]);
        Some(git(&fixture.repo, &["rev-parse", "HEAD"]))
    } else {
        None // The dirty entry commits and tries to publish in the same pass.
    };
    let admission = if daemon {
        Some(slots.heavy.clone().try_acquire_owned().unwrap())
    } else {
        None
    };
    let first = fixture.sync_in_mode(&local, &slots, daemon);
    let admitted = if let Some(planned) = planned {
        fixture
            .wait_for("failed-pin/.git/dracon-sync.publication.json", 20)
            .await;
        std::fs::write(
            fixture.repo.join("admitted"),
            "edit during admission wait\n",
        )
        .unwrap();
        Some(fixture.wait_for_tip_after(&planned).await)
    } else {
        None
    };
    drop(admission);
    fixture.wait_for("hook-entered", 20).await;
    let attempted = std::fs::read_to_string(fixture.root.path().join("hook-tip"))
        .unwrap()
        .trim()
        .to_owned();
    assert_ne!(attempted, baseline);
    if let Some(admitted) = admitted {
        assert_eq!(
            attempted, admitted,
            "the destination must use its admitted pin"
        );
    }
    assert_eq!(git(&fixture.repo, &["rev-parse", "HEAD"]), attempted);
    std::fs::write(fixture.repo.join("newer"), "edit during upload\n").unwrap();
    let newer = fixture.wait_for_tip_after(&attempted).await;
    assert_eq!(
        git(&fixture.repo, &["show", "HEAD:newer"]),
        "edit during upload"
    );

    std::fs::write(fixture.root.path().join("hook-reject"), "reject").unwrap();
    fixture.released();
    let expected = if daemon {
        SyncOutcome::PushPaused
    } else {
        SyncOutcome::PushFailed
    };
    assert_eq!(first.join(60).await, expected);
    assert_eq!(
        fixture.remote_tip(),
        baseline,
        "the hook must reject the upload"
    );
    assert_eq!(git(&fixture.repo, &["rev-parse", "HEAD"]), newer);
    let failure = crate::daemon::get_stuck_push_info(&fixture.repo).expect("rejection is recorded");
    assert_eq!(failure.destination_managed, daemon);
    assert_eq!(failure.failed_tip.as_deref(), Some(attempted.as_str()));
    assert_eq!(failure.consecutive_failures, 1);
    assert!(crate::daemon::current_publication_failure(
        &failure,
        Some(&attempted)
    ));
    assert!(!crate::daemon::current_publication_failure(
        &failure,
        Some(&newer)
    ));
    assert_eq!(
        crate::daemon::stuck_decision(&failure, failure.last_error_at, 1, 300, Some(&newer)),
        crate::daemon::StuckDecision::Retry,
        "a newer unattempted revision must not inherit exhaustion"
    );
}

/// A repository with an active publication owner still commits new edits, and
/// reports that state instead of claiming a successful update.
#[tokio::test]
async fn secondary_owner_commits_and_reports_pending_publication() {
    let a = Fixture::new("pending", false);
    let local = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    let before = git(&a.repo, &["rev-parse", "HEAD"]);
    let owner = crate::git::sync_lease::try_acquire_publication(&a.repo)
        .unwrap()
        .unwrap();
    std::fs::write(
        a.repo.join("data"),
        "edited while another publisher owns it\n",
    )
    .unwrap();
    let policy: SyncPolicy = toml::from_str("").unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(60),
        sync_repo_with_ahead_since(
            &a.repo,
            &policy,
            &std::collections::BTreeSet::new(),
            120,
            None,
            false,
            None,
            None,
            false,
        ),
    )
    .await
    .expect("a busy publisher must never block a local commit")
    .unwrap();
    assert_eq!(outcome, SyncOutcome::PublicationPending);
    assert_ne!(git(&a.repo, &["rev-parse", "HEAD"]), before);
    assert_eq!(a.remote_tip(), "", "no competing publisher may push");
    assert!(crate::git::sync_lease::try_acquire_publication(&a.repo)
        .unwrap()
        .is_none());
    drop(owner);
    let _ = local;
}

/// Durable rediscovery: an unpublished tip created by ANOTHER process (a
/// one-shot CLI owner that has already exited) must be picked up by the next
/// dispatch. Publication is not a queued in-memory request that dies with its
/// creator — the actual repository state is the request.
#[tokio::test]
async fn unpublished_tip_from_another_process_is_rediscovered() {
    let fixture = Fixture::new("rediscover", false);
    let local = std::sync::Arc::new(tokio::sync::Semaphore::new(1));
    let baseline = git(&fixture.repo, &["rev-parse", "HEAD"]);
    // An external process commits and exits without ever publishing. Its
    // publication lease is released with it.
    std::fs::write(fixture.repo.join("data"), "external process edit\n").unwrap();
    git(&fixture.repo, &["add", "--", "data"]);
    git(
        &fixture.repo,
        &["commit", "--quiet", "-m", "external commit"],
    );
    let external_tip = git(&fixture.repo, &["rev-parse", "HEAD"]);
    assert_ne!(external_tip, baseline);
    assert_eq!(fixture.remote_tip(), "");
    // The daemon has no queued request for it; only inspection of real state.
    let outcome = fixture
        .sync(&local, &PublicationSlots::new())
        .join(90)
        .await;
    fixture.publication_released(30).await;
    assert_eq!(
        fixture.remote_tip(),
        external_tip,
        "an unpublished tip from another process must be rediscovered and published ({outcome:?})"
    );
}
