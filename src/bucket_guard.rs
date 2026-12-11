//! Forward-only bucket guard for the daemon auto-commit path.
//!
//! Background (goal 20261009193116-1ess3v, 2026-10-09): the platform
//! `.githooks/pre-commit` bucket guard runs the staged forward-only check
//! (`BUCKET_STRATEGY_GUARD_FORWARD_ONLY`) for human commits, but daemon
//! auto-commits are sealed through libgit2 (`dracon-git` `GitService::commit`),
//! which never executes hooks. The CLI path runs the configured hook chain
//! (`git commit`, no `--no-verify`) and the daemon invokes the same chain
//! explicitly before a sealed commit, but this in-process check remains the
//! guarantee that survives a repository with no hook installed at all.
//! That is how hellhunter `f5d55b5` (27 deleted protected assets) and
//! deathrun `30352ba` (4 deleted webp backdrops) were committed silently and
//! only detonated at push time, wedging both repos 20+ commits deep.
//!
//! This module runs the same staged check the hook runs, from inside the
//! daemon, between staging and committing. Repos without a discoverable
//! guard script are unaffected (the check is layout-gated, not policy
//! gated). Violations — and guard infrastructure failures — block the commit
//! with the index intact, mirroring the hook's fail-closed semantics.
//!
//! CHANGED 2026-11-21 (forward-only demotion): one refusal class no longer
//! blocks an UNATTENDED commit. The forward-only policy is correct for a
//! human — `git commit` stopping on a suspected accidental asset deletion is
//! the point of it — but it is a permanent wedge for the daemon, because the
//! check re-runs against the same staged tree (and later the same unpushed
//! range) on every attempt. One intentional retirement then blocks the commit
//! carrying it and every change queued behind it, and the repository can
//! never converge. Observed live: dracon-platform sat wedged from 20:27 on
//! 2026-11-21 with one superseded cover JPEG staged while 20+ unrelated files
//! waited behind it.
//!
//! The demotion is narrow and evidence-preserving: only
//! `BUCKET_STRATEGY_GUARD_FORWARD_ONLY` may proceed, only when the wrapper
//! honoured `DRACON_BUCKET_GUARD_MODE=warn`, and only as a RECORDED warning —
//! see [`GuardDemotion`]. Every other refusal code still fails closed here,
//! and the guard's own default (no mode set) is untouched, so an interactive
//! `git commit` still refuses.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

pub(crate) mod first_commit;

/// Typed so the sealed staged epoch can distinguish a policy refusal from
/// a subprocess or protocol failure without parsing the journal message.
#[derive(Debug)]
pub(super) struct StagedRefusal {
    code: String,
    detail: String,
}

impl std::fmt::Display for StagedRefusal {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            output,
            "bucket guard refused staged tree ({}): {}",
            self.code, self.detail
        )
    }
}

impl std::error::Error for StagedRefusal {}

/// Basename the hook wrapper looks for while walking checkout ancestry.
const GUARD_SCRIPT_RELATIVE: &str = "web/scripts/bucket-strategy-guard.sh";

/// The environment variable the guard wrapper reads to demote a
/// forward-only refusal (ADDED 2026-11-21). The wrapper and its demoter
/// (`bucket-guard-demote.mjs`) own the demotion decision; the daemon only
/// opts in and reads the verdict.
pub(crate) const GUARD_MODE_ENV: &str = "DRACON_BUCKET_GUARD_MODE";

/// The only mode value the wrapper demotes under. Anything else — including a
/// misspelling — keeps the historical hard stop.
pub(crate) const GUARD_MODE_WARN: &str = "warn";

/// The pair every daemon-initiated push carries (ADDED 2026-11-22). A push
/// runs the pre-push hook, which runs `bucket-strategy-guard.sh`. The
/// daemon's in-process check already admits a forward-only asset retirement
/// in warn mode, so a push without this pair is refused one hook later and
/// the repository wedges (doomtap, 2026-11-22). Attach it to pushes of an
/// existing remote's branch only. Never attach it to a ref deletion: the
/// guard reports deletions as FORWARD_ONLY too, so warn mode would admit them.
pub(crate) const DAEMON_PUSH_GUARD_ENV: (&str, &str) = (GUARD_MODE_ENV, GUARD_MODE_WARN);

/// Prefix of the machine-readable demotion line the demoter emits on stderr.
const DEMOTION_PREFIX: &str = "bucket-guard-warning: ";

/// A demoted forward-only refusal: the guard refused, warn mode admitted the
/// commit, and the caller must RECORD what was admitted rather than treat the
/// pass as clean.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GuardDemotion {
    /// The original refusal code (`BUCKET_STRATEGY_GUARD_FORWARD_ONLY`).
    pub code: String,
    /// Violation classes reported by the guard (`staged`, `delete`, ...).
    pub operations: Vec<String>,
    /// The affected paths/refs, in the guard's order.
    pub paths: Vec<String>,
}

impl GuardDemotion {
    /// One-line description for the journal, alert ledger and row hint.
    pub(crate) fn summary(&self) -> String {
        let what = if self.paths.is_empty() {
            "un-named path".to_owned()
        } else {
            self.paths.join(", ")
        };
        format!(
            "{} demoted to a warning ({}) — {what} retired under policy",
            self.code,
            if self.operations.is_empty() {
                "unspecified".to_owned()
            } else {
                self.operations.join("+")
            }
        )
    }
}

/// Parse the demoter's machine-readable warning out of the guard's stderr.
///
/// The line is JSON after a stable prefix, so a warning is never inferred from
/// prose. `None` means the wrapper did NOT demote (either no mode was set, the
/// refusal was not forward-only, or the wrapper predates the mode) — the
/// caller then keeps its ordinary hard-stop behaviour.
pub(crate) fn demotion_from_stderr(stderr: &str) -> Option<GuardDemotion> {
    let line = stderr
        .lines()
        .find(|line| line.starts_with(DEMOTION_PREFIX))?;
    let value: serde_json::Value =
        serde_json::from_str(line.strip_prefix(DEMOTION_PREFIX)?.trim()).ok()?;
    let code = value.get("code")?.as_str()?.to_owned();
    let strings = |key: &str| -> Vec<String> {
        value
            .get(key)
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    };
    Some(GuardDemotion {
        code,
        operations: strings("operations"),
        paths: strings("paths"),
    })
}

/// Basename of the per-repo demotion record (gitdir-relative).
///
/// A demotion is a one-shot event: once the commit carrying the retirement
/// lands, the staged tree is clean and the guard stops refusing. Without a
/// persisted record the row hint would be gone before the operator could ever
/// read it, and a second unreported deletion would look like the first. The
/// record is therefore written beside the repository's own Git metadata (not
/// in the worktree, so it is never committed) and surfaced by the report while
/// it is fresh.
const DEMOTION_RECORD: &str = "dracon-bucket-guard-demotion.json";

/// How long a demotion record stays reportable. The retirement itself is
/// permanent (it is in history); this window only governs how long the table
/// keeps pointing at it, so a warning cannot become permanent furniture.
pub(crate) const DEMOTION_REPORT_WINDOW_SECS: u64 = 24 * 60 * 60;

fn demotion_record_path(repo: &Path) -> Option<PathBuf> {
    repo.join(".git")
        .exists()
        .then(|| crate::git::path_gitdir(repo))
        .flatten()
        .map(|gitdir| gitdir.join(DEMOTION_RECORD))
}

/// Persist the latest demotion, log it, and record one sync alert.
///
/// THREE surfaces, on purpose: the journal line is what an operator watching a
/// run sees, the alert ledger is what a later `dracon-sync health` review
/// finds, and the gitdir record is what `dracon-sync repos` renders as a hint.
/// A demotion that reached only the journal would be invisible to both the
/// health review and the table.
///
/// Failure is diagnostic only: the commit already happened, so a record that
/// cannot be written must not turn an admitted retirement into a failed sync.
pub(crate) fn record_demotion(repo: &Path, demotion: &GuardDemotion) {
    let summary = demotion.summary();
    eprintln!(
        "⚠️ {} forward-only asset retirement admitted (warn mode): {summary}",
        repo.display()
    );
    crate::report::record_sync_alert(
        repo,
        "Asset Retirement Admitted",
        &format!("{summary}; bytes remain in history and `git revert` restores them"),
    );
    let Some(path) = demotion_record_path(repo) else {
        return;
    };
    let record = serde_json::json!({
        "ts_unix": crate::policy::timestamp_secs(),
        "code": demotion.code,
        "operations": demotion.operations,
        "paths": demotion.paths,
    });
    let bytes = match serde_json::to_vec_pretty(&record) {
        Ok(bytes) => bytes,
        Err(error) => {
            eprintln!("⚠️ cannot serialize bucket-guard demotion record: {error}");
            return;
        }
    };
    if let Err(error) = std::fs::write(&path, bytes) {
        eprintln!(
            "⚠️ cannot write bucket-guard demotion record {}: {error}",
            path.display()
        );
    }
}

/// Whether `repo` carries a demotion record fresh enough to report, and what
/// it says. `Err` is reserved for a record that exists but cannot be read, so
/// an unreadable record is never mistaken for "nothing happened".
pub(crate) fn pending_demotion(repo: &Path) -> anyhow::Result<Option<GuardDemotion>> {
    let Some(path) = demotion_record_path(repo) else {
        return Ok(None);
    };
    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let value: serde_json::Value = serde_json::from_str(&raw).map_err(|error| {
        anyhow::anyhow!(
            "contains a bucket-guard demotion record that is not readable JSON: {error}"
        )
    })?;
    let ts_unix = value
        .get("ts_unix")
        .and_then(|v| v.as_u64())
        .ok_or_else(|| anyhow::anyhow!("bucket-guard demotion record has no timestamp"))?;
    let now = crate::policy::timestamp_secs();
    // A clock that jumped backwards must not make a record permanent: treat
    // a future timestamp as fresh only for the same window.
    let age = now.saturating_sub(ts_unix);
    if ts_unix > now && ts_unix - now > DEMOTION_REPORT_WINDOW_SECS {
        return Ok(None);
    }
    if age > DEMOTION_REPORT_WINDOW_SECS {
        return Ok(None);
    }
    let code = value
        .get("code")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow::anyhow!("bucket-guard demotion record has no code"))?
        .to_owned();
    let strings = |key: &str| -> Vec<String> {
        value
            .get(key)
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default()
    };
    Ok(Some(GuardDemotion {
        code,
        operations: strings("operations"),
        paths: strings("paths"),
    }))
}

/// Walk `repo` and its ancestors for an executable guard script, mirroring
/// the `find_guard` function in `.githooks/pre-commit`. Returns `None` when
/// the repo is not bucket-managed.
fn discover_guard(repo: &Path, env_override: Option<&str>) -> Option<PathBuf> {
    if let Some(candidate) = env_override {
        let path = PathBuf::from(candidate);
        if path.is_file() && is_executable(&path) {
            return Some(path);
        }
        // An explicit override pointing nowhere is a configuration error,
        // not a skip: fail closed at the call site via the sentinel below.
        return Some(PathBuf::from(format!("\0missing-override:{candidate}")));
    }
    let mut current = repo.to_path_buf();
    loop {
        let candidate = current.join(GUARD_SCRIPT_RELATIVE);
        if candidate.is_file() && is_executable(&candidate) {
            return Some(candidate);
        }
        current = current.parent()?.to_path_buf();
    }
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    path.metadata()
        .map(|m| m.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.is_file()
}

/// Evaluate the pushable range exactly as the pre-push hook would: the commits
/// the next push of the current branch would newly publish (local tip vs the
/// upstream tip). Returns `None` when the repo is not bucket-managed or the
/// range is unresolvable (no branch/upstream) — the caller falls back to
/// summary-based routing. A live `Some` verdict is always current, unlike
/// stuck-ledger summaries that may record a stale or misclassified failure.
pub(crate) struct RangeVerdict {
    pub ok: bool,
    pub code: String,
    pub errors: Vec<String>,
    /// `Some` when warn mode demoted a forward-only refusal: the push may
    /// proceed, but the caller records it instead of treating this as a live
    /// violation (ADDED 2026-11-21).
    pub demoted: Option<GuardDemotion>,
}

fn guard_verdict(output: &std::process::Output) -> serde_json::Result<serde_json::Value> {
    serde_json::from_slice(&output.stdout).or_else(|error| {
        // The strategy CLI writes typed exceptions to stderr and ordinary
        // verdicts to stdout. Only a refusal can be recovered from stderr.
        if !output.status.success() {
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&output.stderr) {
                if value.get("ok").and_then(serde_json::Value::as_bool) == Some(false) {
                    return Ok(value);
                }
            }
        }
        Err(error)
    })
}

fn verdict_errors(value: &serde_json::Value) -> Vec<String> {
    let mut errors: Vec<String> = value
        .get("errors")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|error| error.as_str().map(str::to_owned))
        .collect();
    if errors.is_empty() {
        if let Some(message) = value.get("message").and_then(serde_json::Value::as_str) {
            errors.push(message.to_owned());
        }
    }
    errors
}

pub(crate) async fn check_push_range(
    repo: &Path,
    timeout_secs: u64,
    env_override: Option<&str>,
) -> Result<Option<RangeVerdict>> {
    let guard = match discover_guard(repo, env_override) {
        None => return Ok(None),
        Some(path) => path,
    };
    let guard_display = guard.display().to_string();
    if guard_display.starts_with("\0missing-override:") {
        return Ok(None);
    }
    // Unresolvable range (not a repo, detached HEAD, no upstream) is not
    // an error: the caller falls back to summary-based routing.
    let branch = match git_output(repo, &["rev-parse", "--abbrev-ref", "HEAD"]) {
        Ok(branch) if !branch.is_empty() && branch != "HEAD" => branch,
        _ => return Ok(None),
    };
    let upstream = match git_output(repo, &["rev-parse", "@{u}"]) {
        Ok(upstream) if !upstream.is_empty() && !upstream.starts_with("0000000") => upstream,
        _ => return Ok(None),
    };
    let output = run_guard(
        &guard,
        repo,
        &[
            "--ref",
            &branch,
            "--remote-tip",
            &upstream,
            "--no-size",
            "--json",
        ],
        timeout_secs,
        true,
    )
    .await?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    let value = guard_verdict(&output).with_context(|| {
        format!(
            "bucket guard range check produced unparseable output (exit {})",
            output.status
        )
    })?;
    let ok = value.get("ok") == Some(&serde_json::Value::Bool(true));
    let code = value
        .get("code")
        .and_then(|c| c.as_str())
        .unwrap_or("BUCKET_STRATEGY_GUARD_UNKNOWN")
        .to_owned();
    Ok(Some(RangeVerdict {
        ok,
        code,
        errors: verdict_errors(&value),
        demoted: demotion_from_stderr(&stderr),
    }))
}

fn git_output(repo: &Path, args: &[&str]) -> Result<String> {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .with_context(|| format!("git {} failed to spawn", args.join(" ")))?;
    if !output.status.success() {
        anyhow::bail!("git {} failed", args.join(" "));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

async fn run_guard(
    guard: &Path,
    repo: &Path,
    args: &[&str],
    timeout_secs: u64,
    demote: bool,
) -> Result<std::process::Output> {
    let guard_display = guard.display().to_string();
    let mut cmd = tokio::process::Command::new(guard);
    cmd.args(args).current_dir(repo);
    // Opt in to the wrapper's forward-only demotion. Set only here: the
    // daemon is the one caller that may proceed through that refusal, and
    // every interactive invocation keeps the wrapper's default hard stop.
    if demote {
        cmd.env(GUARD_MODE_ENV, GUARD_MODE_WARN);
    } else {
        cmd.env_remove(GUARD_MODE_ENV);
    }
    // Mirror the hook: strip repository-discovery overrides so the guard
    // measures this repo from its explicit root rather than inheriting the
    // daemon's (or a worktree's) GIT_* environment.
    for var in [
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_COMMON_DIR",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
        "GIT_SHALLOW_FILE",
        "GIT_GRAFT_FILE",
        "GIT_REPLACE_REF_BASE",
    ] {
        cmd.env_remove(var);
    }
    crate::git::run_command_captured_output(cmd, timeout_secs, "bucket guard", None)
        .await
        .with_context(|| format!("bucket guard failed: {guard_display}"))
}

/// Run the staged forward-only check for `repo`.
///
/// * No discoverable guard script → `Ok(None)` (repo is not bucket-managed).
/// * Guard refuses and warn mode demoted it → `Ok(Some(GuardDemotion))`: the
///   commit may proceed, but the caller MUST record the demotion.
/// * Guard refuses without a demotion → `Err` carrying the violation code and
///   paths; the caller must leave the index intact and skip the commit.
/// * Guard infrastructure failure (missing override target, spawn failure,
///   timeout, unparseable output) → `Err` (fail closed, mirroring the hook).
pub(crate) async fn check_staged_forward_only(
    repo: &Path,
    timeout_secs: u64,
    env_override: Option<&str>,
) -> Result<Option<GuardDemotion>> {
    let guard = match discover_guard(repo, env_override) {
        None => return Ok(None),
        Some(path) => path,
    };
    let guard_display = guard.display().to_string();
    if guard_display.starts_with("\0missing-override:") {
        anyhow::bail!(
            "bucket guard override points nowhere: {}",
            guard_display.trim_start_matches('\0')
        );
    }
    let output = run_guard(
        &guard,
        repo,
        &["--staged", "--no-size", "--json"],
        timeout_secs,
        true,
    )
    .await?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    match guard_verdict(&output) {
        Ok(value) if value.get("ok") == Some(&serde_json::Value::Bool(true)) => {
            // A demotion is an admitted refusal, never a clean pass: return it
            // so the caller records it. A genuinely clean verdict has no
            // demotion line and yields `None`.
            Ok(demotion_from_stderr(&stderr))
        }
        Ok(value) => {
            let code = value
                .get("code")
                .and_then(|c| c.as_str())
                .unwrap_or("BUCKET_STRATEGY_GUARD_UNKNOWN");
            let mut errors = verdict_errors(&value);
            if errors.is_empty() {
                errors.push(stdout.trim().chars().take(400).collect());
            }
            errors.truncate(10);
            let detail = errors.join("; ");
            if value.get("ok").and_then(serde_json::Value::as_bool) == Some(false) {
                return Err(StagedRefusal {
                    code: code.to_owned(),
                    detail,
                }
                .into());
            }
            anyhow::bail!("bucket guard refused staged tree ({code}): {detail}");
        }
        Err(_) => {
            let stderr_tail: String = String::from_utf8_lossy(&output.stderr)
                .trim()
                .chars()
                .take(400)
                .collect();
            anyhow::bail!(
                "bucket guard produced unparseable output (exit {}): {}",
                output.status,
                stderr_tail
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn stub_guard(dir: &Path, name: &str, body: &str) -> PathBuf {
        let root = dir.join("proj");
        let script_dir = root.join("web/scripts");
        std::fs::create_dir_all(&script_dir).unwrap();
        let script = script_dir.join("bucket-strategy-guard.sh");
        std::fs::write(&script, body).unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        root.join(name)
    }

    #[tokio::test]
    async fn no_guard_script_skips_check() {
        let tmp = tempfile::tempdir().unwrap();
        assert!(check_staged_forward_only(tmp.path(), 10, None)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn guard_ok_passes() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = stub_guard(
            tmp.path(),
            "repo",
            "#!/bin/sh\necho '{\"ok\": true, \"code\": \"OK\"}'\n",
        );
        std::fs::create_dir_all(&repo).unwrap();
        assert!(check_staged_forward_only(&repo, 10, None).await.is_ok());
    }

    #[tokio::test]
    async fn guard_violation_blocks_with_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = stub_guard(
            tmp.path(),
            "repo",
            "#!/bin/sh\necho '{\"ok\": false, \"code\": \"BUCKET_STRATEGY_GUARD_FORWARD_ONLY\", \"errors\": [\"staged: static/art/a.png\"]}'\nexit 1\n",
        );
        std::fs::create_dir_all(&repo).unwrap();
        let err = check_staged_forward_only(&repo, 10, None)
            .await
            .unwrap_err();
        let msg = format!("{err:?}");
        assert!(msg.contains("BUCKET_STRATEGY_GUARD_FORWARD_ONLY"), "{msg}");
        assert!(msg.contains("static/art/a.png"), "{msg}");
    }

    #[tokio::test]
    async fn guard_stderr_refusal_reports_the_strategy_error() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = stub_guard(
            tmp.path(),
            "repo",
            "#!/bin/sh\nprintf '%s\\n' '{\"ok\":false,\"code\":\"BUCKET_STRATEGY_GUARD_UNMEASURABLE\",\"message\":\"no inventory record applies\",\"details\":[]}' >&2\nexit 1\n",
        );
        std::fs::create_dir_all(&repo).unwrap();
        let error = check_staged_forward_only(&repo, 10, None)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "bucket guard refused staged tree (BUCKET_STRATEGY_GUARD_UNMEASURABLE): no inventory record applies"
        );
    }

    #[tokio::test]
    async fn guard_garbage_output_fails_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = stub_guard(tmp.path(), "repo", "#!/bin/sh\necho 'not json'\nexit 1\n");
        std::fs::create_dir_all(&repo).unwrap();
        assert!(check_staged_forward_only(&repo, 10, None).await.is_err());
    }

    #[tokio::test]
    async fn push_range_reports_live_violations() {
        let tmp = tempfile::tempdir().unwrap();
        let proj = tmp.path().join("proj");
        let script_dir = proj.join("web/scripts");
        std::fs::create_dir_all(&script_dir).unwrap();
        let script = script_dir.join("bucket-strategy-guard.sh");
        // Stub asserts it was invoked with the push-range argv (branch + a
        // full upstream sha), then reports a violation like the real guard
        // would for unpublished deletes.
        std::fs::write(
            &script,
            "#!/bin/sh\ncase \" $* \" in *\" --ref main \"*) ;; *) exit 3;; esac\ntip=\"\"; prev=\"\"\nfor a in \"$@\"; do if [ \"$prev\" = \"--remote-tip\" ]; then tip=\"$a\"; fi; prev=\"$a\"; done\ncase \"$tip\" in ????????*) ;; *) exit 4;; esac\necho '{\"ok\": false, \"code\": \"BUCKET_STRATEGY_GUARD_FORWARD_ONLY\", \"errors\": [\"commit: static/a.png\"]}'\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        let repo = proj.join("repo");
        // Genuine upstream via a local bare remote (synthetic tracking refs
        // are rejected by rev-parse @{u}); the stub only asserts argv shape.
        let upstream = proj.join("upstream.git");
        std::process::Command::new("git")
            .args(["init", "-q", "--bare", upstream.to_str().unwrap()])
            .status()
            .unwrap();
        std::process::Command::new("git")
            .args([
                "clone",
                "-q",
                upstream.to_str().unwrap(),
                repo.to_str().unwrap(),
            ])
            .status()
            .unwrap();
        std::process::Command::new("git")
            .args(["checkout", "-qb", "main"])
            .current_dir(&repo)
            .status()
            .unwrap();
        std::process::Command::new("git")
            .args(["config", "user.email", "t@t"])
            .current_dir(&repo)
            .status()
            .unwrap();
        std::process::Command::new("git")
            .args(["config", "user.name", "t"])
            .current_dir(&repo)
            .status()
            .unwrap();
        std::fs::write(repo.join("f"), "x").unwrap();
        std::process::Command::new("git")
            .args(["add", "."])
            .current_dir(&repo)
            .status()
            .unwrap();
        std::process::Command::new("git")
            .args(["commit", "-qm", "init"])
            .current_dir(&repo)
            .status()
            .unwrap();
        // Publish so @{u} resolves (file protocol, offline); the stub
        // reports violations regardless of the true range content.
        std::process::Command::new("git")
            .args(["push", "-q", "-u", "origin", "main"])
            .current_dir(&repo)
            .status()
            .unwrap();
        let verdict = check_push_range(&repo, 10, None)
            .await
            .unwrap()
            .expect("managed repo");
        assert!(!verdict.ok);
        assert_eq!(verdict.code, "BUCKET_STRATEGY_GUARD_FORWARD_ONLY");
        assert!(verdict.errors.iter().any(|e| e.contains("static/a.png")));
    }

    #[tokio::test]
    async fn push_range_none_without_upstream() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = stub_guard(tmp.path(), "repo", "#!/bin/sh\nexit 0\n");
        std::fs::create_dir_all(&repo).unwrap();
        // Not a git repo at all: range unresolvable -> None (summary fallback).
        assert!(check_push_range(&repo, 10, None).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn missing_env_override_fails_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let err = check_staged_forward_only(tmp.path(), 10, Some("/nonexistent/guard.sh"))
            .await
            .unwrap_err();
        assert!(format!("{err:?}").contains("points nowhere"));
    }

    /// ADDED 2026-11-21: a demoted forward-only refusal must be REPORTED to the
    /// caller, not silently swallowed as a clean pass.
    ///
    /// This is the whole safety property of the demotion: the commit is
    /// admitted, so if the check returned `Ok(None)` the retirement would
    /// vanish from every operator surface — the exact "silent asset loss" the
    /// forward-only policy exists to prevent, just with the loss happening
    /// unreported instead of blocked.
    #[tokio::test]
    async fn warn_mode_demotion_is_reported_to_the_caller() {
        let tmp = tempfile::tempdir().unwrap();
        // The wrapper's warn-mode output: rewritten verdict + one machine
        // readable warning line naming the retired path.
        let repo = stub_guard(
            tmp.path(),
            "repo",
            r#"#!/bin/sh
printf '%s\n' '{"ok": true, "code": "OK", "demoted": {"ok": false, "code": "BUCKET_STRATEGY_GUARD_FORWARD_ONLY"}}'
printf '%s\n' 'bucket-guard-warning: {"code":"BUCKET_STRATEGY_GUARD_FORWARD_ONLY","mode":"warn","operations":["staged"],"paths":["static/art/a.png"],"errors":["staged: static/art/a.png"]}' >&2
exit 0
"#,
        );
        std::fs::create_dir_all(&repo).unwrap();
        let demotion = check_staged_forward_only(&repo, 10, None)
            .await
            .expect("admitted")
            .expect("a demotion must be reported, never swallowed");
        assert_eq!(demotion.code, "BUCKET_STRATEGY_GUARD_FORWARD_ONLY");
        assert_eq!(demotion.paths, vec!["static/art/a.png".to_string()]);
        assert_eq!(demotion.operations, vec!["staged".to_string()]);
        // The summary is what the journal/alert/row hint render; it must name
        // the path and the code.
        let summary = demotion.summary();
        assert!(summary.contains("static/art/a.png"), "{summary}");
        assert!(
            summary.contains("BUCKET_STRATEGY_GUARD_FORWARD_ONLY"),
            "{summary}"
        );
    }

    /// A genuinely clean verdict (no demotion line) stays `None`, so the
    /// ordinary pass is not turned into a warning by the plumbing.
    #[tokio::test]
    async fn clean_verdict_reports_no_demotion() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = stub_guard(
            tmp.path(),
            "repo",
            "#!/bin/sh\necho '{\"ok\": true, \"code\": \"OK\"}'\nexit 0\n",
        );
        std::fs::create_dir_all(&repo).unwrap();
        assert!(check_staged_forward_only(&repo, 10, None)
            .await
            .expect("clean")
            .is_none());
    }

    /// The daemon must actually SET the mode, or a wrapper that honours it
    /// would still refuse. The probe stub echoes the environment it received.
    #[tokio::test]
    async fn daemon_invokes_the_guard_in_warn_mode() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = stub_guard(
            tmp.path(),
            "repo",
            "#!/bin/sh\nif [ \"${DRACON_BUCKET_GUARD_MODE-}\" = warn ]; then echo '{\"ok\": true, \"code\": \"OK\"}'; else echo '{\"ok\": false, \"code\": \"BUCKET_STRATEGY_GUARD_MODE_NOT_SET\"}'; exit 1; fi\n",
        );
        std::fs::create_dir_all(&repo).unwrap();
        assert!(
            check_staged_forward_only(&repo, 10, None).await.is_ok(),
            "the daemon's staged check must opt in to the demotion"
        );
    }

    #[test]
    fn demotion_line_is_parsed_from_stderr_only() {
        let stderr = "noise\nbucket-guard-warning: {\"code\":\"BUCKET_STRATEGY_GUARD_FORWARD_ONLY\",\"operations\":[\"ref-deletion\"],\"paths\":[\"refs/heads/scratch\"]}\nmore noise\n";
        let demotion = demotion_from_stderr(stderr).expect("parsed");
        assert_eq!(demotion.paths, vec!["refs/heads/scratch".to_string()]);
        assert_eq!(demotion.operations, vec!["ref-deletion".to_string()]);
        // Malformed or absent lines must not fabricate a demotion.
        assert!(demotion_from_stderr("").is_none());
        assert!(demotion_from_stderr("bucket-guard-warning: not json").is_none());
        assert!(demotion_from_stderr("bucket-guard-warning: {\"mode\":\"warn\"}").is_none());
    }

    /// The record must survive the pass that produced it (the staged tree is
    /// clean afterwards, so the guard stops refusing and would otherwise leave
    /// nothing behind), and it must age out rather than become permanent.
    #[test]
    fn demotion_record_round_trips_and_expires() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let demotion = GuardDemotion {
            code: "BUCKET_STRATEGY_GUARD_FORWARD_ONLY".to_owned(),
            operations: vec!["staged".to_owned()],
            paths: vec!["web/games/static/games/covers/gone.jpg".to_owned()],
        };
        record_demotion(&repo, &demotion);
        let read_back = pending_demotion(&repo)
            .expect("record readable")
            .expect("fresh record reported");
        assert_eq!(read_back, demotion);

        // Backdate past the window: the retirement is still in history, but the
        // table stops pointing at it.
        let path = demotion_record_path(&repo).expect("record path");
        let mut value: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        value["ts_unix"] = serde_json::json!(
            crate::policy::timestamp_secs().saturating_sub(DEMOTION_REPORT_WINDOW_SECS + 60)
        );
        std::fs::write(&path, serde_json::to_vec(&value).unwrap()).unwrap();
        assert!(pending_demotion(&repo).expect("readable").is_none());

        // No record at all: nothing to report, and not an error.
        std::fs::remove_file(&path).unwrap();
        assert!(pending_demotion(&repo)
            .expect("absent is not an error")
            .is_none());
    }

    /// The alert ledger is one of the THREE surfaces a demotion must reach — a
    /// retirement that only hit the journal would be invisible to the health
    /// review that reads the ledger.
    #[test]
    fn demotion_writes_the_alert_ledger() {
        let tmp = tempfile::tempdir().unwrap();
        let _state = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            tmp.path().to_string_lossy().as_ref(),
        );
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let demotion = GuardDemotion {
            code: "BUCKET_STRATEGY_GUARD_FORWARD_ONLY".to_owned(),
            operations: vec!["staged".to_owned()],
            paths: vec!["web/games/static/games/covers/gone.jpg".to_owned()],
        };
        record_demotion(&repo, &demotion);
        let ledger = tmp.path().join("dracon-sync-alerts.jsonl");
        let content = std::fs::read_to_string(&ledger).expect("alert ledger");
        assert!(content.contains("Asset Retirement Admitted"), "{content}");
        // The alert must name the path and the recovery route, not just the code.
        assert!(
            content.contains("web/games/static/games/covers/gone.jpg"),
            "{content}"
        );
        assert!(content.contains("git revert"), "{content}");
    }

    /// A record that exists but cannot be understood is an INSPECTION failure,
    /// never "nothing happened" — silence would hide an admitted retirement.
    #[test]
    fn unreadable_demotion_record_is_an_error() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        let path = demotion_record_path(&repo).expect("record path");
        std::fs::write(&path, "not json").unwrap();
        assert!(pending_demotion(&repo).is_err());
        // A well-formed record missing its timestamp is equally untrustworthy.
        std::fs::write(&path, "{\"code\": \"BUCKET_STRATEGY_GUARD_FORWARD_ONLY\"}").unwrap();
        assert!(pending_demotion(&repo).is_err());
    }
}
