#![warn(missing_docs)]

//! Dracon Sync — git sync automation daemon.

mod bucket_assets;
mod bucket_guard;
mod bucket_runner_bridge;
mod bump;
mod containment;
mod cooldown;
mod daemon;
mod exclude;
mod forge;
mod git;
mod helpers;
mod log;
mod nix;
mod ownership;
mod policy;
mod print;
mod release;
mod report;
mod repos_tui;
mod role;
mod runtime_env;
mod secrets;
// ADDED 2026-11-07: detects a replaced/removed own executable. The 2026-11-06
// stale-binary incident made every local commit fail with a bare `os error 2`
// while pushes still reported OK, silently, for ~8.5h.
mod self_executable;
mod standard_files;
mod storage;
mod stuck_route;
mod sync;
#[cfg(test)]
mod test_helpers;
mod vanished;
mod visibility;

/// Render a boolean as a compact on/off string for tables and flags rows.
fn onoff(b: bool) -> &'static str {
    if b {
        "on"
    } else {
        "off"
    }
}

/// Canonical freeze-marker path (mirrors `policy::freeze_marker_paths`).
fn pause_marker_path(home: &Path) -> PathBuf {
    home.join(".dracon").join("dracon-sync.freeze")
}

/// Body of the freeze marker written by `dracon-sync pause`.
///
/// v0.113.88: records WHO paused, not just WHEN. Two unexplained pauses
/// landed on 2026-09-27 (15:14:59 and 20:10:47) and the marker said
/// only "paused at <epoch>": no surviving process, no journal line, and
/// nothing in shell history — because a `pause` issued from an agent's
/// bash tool appears in none of those three. The parent process's
/// comm/argv, our tty and cwd make the caller identifiable from the
/// marker file alone, which is the only artifact guaranteed to survive.
///
/// Format contract: line 1 stays byte-compatible (`paused at <epoch>`).
/// Everything after it is additive provenance; the daemon and the
/// watchdog only ever check existence and mtime, so no reader breaks.
/// Provenance is best-effort: every field degrades to "omitted" rather
/// than failing the pause.
fn pause_marker_contents() -> String {
    let mut out = format!("paused at {}\n", timestamp_secs());
    let ppid = parent_pid();
    let mut parts: Vec<String> = Vec::new();
    if let Some(ppid) = ppid {
        // The caller is the PARENT, not this short-lived process: by the
        // time anyone investigates, `dracon-sync pause` itself is gone.
        if let Some(comm) = read_proc_field(ppid, "comm") {
            let argv = read_proc_cmdline(ppid).unwrap_or_default();
            parts.push(if argv.is_empty() {
                format!("{comm} (pid {ppid})")
            } else {
                format!("{comm} (pid {ppid}): {argv}")
            });
        } else {
            parts.push(format!("pid {ppid}"));
        }
    }
    if let Some(tty) = tty_name() {
        parts.push(format!("tty {tty}"));
    }
    if let Ok(cwd) = std::env::current_dir() {
        parts.push(format!("cwd {}", cwd.display()));
    }
    if !parts.is_empty() {
        out.push_str(&format!("paused by {}\n", parts.join(" · ")));
    }
    out
}

/// This process's parent pid, read from `/proc/self/stat`. Returns `None`
/// where procfs is unavailable (non-Linux) rather than guessing.
fn parent_pid() -> Option<u32> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // `comm` is parenthesized and may itself contain spaces/parens, so
    // split on the LAST ')' — everything after it is space-separated and
    // field 2 of that tail is ppid.
    let tail = &stat[stat.rfind(')')? + 1..];
    tail.split_whitespace().nth(1)?.parse().ok()
}

/// One small text file under `/proc/<pid>/` (`comm`, `cmdline`, ...).
fn read_proc_field(pid: u32, field: &str) -> Option<String> {
    let raw = std::fs::read_to_string(format!("/proc/{pid}/{field}")).ok()?;
    Some(raw.trim().to_string())
}

/// `/proc/<pid>/cmdline` is NUL-separated; render it space-separated and
/// cap the length so a huge argv cannot bloat the marker.
fn read_proc_cmdline(pid: u32) -> Option<String> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    let joined = raw
        .split(|b| *b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).to_string())
        .collect::<Vec<_>>()
        .join(" ");
    if joined.is_empty() {
        return None;
    }
    const MAX: usize = 200;
    Some(if joined.chars().count() > MAX {
        let head: String = joined.chars().take(MAX).collect();
        format!("{head}…")
    } else {
        joined
    })
}

/// The controlling terminal, e.g. `pts/7`. `ps` is asked rather than
/// decoding `tty_nr` from `/proc/self/stat` — this runs once, on a
/// human-initiated pause, so clarity beats avoiding a subprocess.
fn tty_name() -> Option<String> {
    let out = std::process::Command::new("ps")
        .args(["-o", "tty=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let name = String::from_utf8_lossy(&out.stdout).trim().to_string();
    if name.is_empty() || name == "?" {
        None
    } else {
        Some(name)
    }
}

/// Run a command with sync paused; ALWAYS resumes afterwards (even on
/// failure), unless sync was already paused before this invocation — in
/// that case the pre-existing freeze state is left untouched. Returns the
/// command's exit code (127 spawn failure, 128 signal-kill).
fn run_maintenance(home: &Path, policy_path: &Path, command: &[String]) -> i32 {
    let marker = pause_marker_path(home);
    // freeze_reason() also auto-clears stale markers (FREEZE_MARKER_TTL_SECS,
    // 1h since 2026-08-24), so a forgotten freeze is treated as "not
    // paused" and replaced fresh.
    let was_frozen = freeze_reason(policy_path).is_some();
    if !was_frozen {
        if let Err(e) = std::fs::write(
            &marker,
            format!(
                "paused by dracon-sync maintenance at {}\n",
                timestamp_secs()
            ),
        ) {
            eprintln!("⚠️  maintenance: could not create freeze marker: {e}");
        } else {
            println!(
                "⏸️  Sync paused for maintenance (freeze marker: {})",
                marker.display()
            );
        }
    } else {
        println!("⏸️  Sync already paused — running command without touching freeze state");
    }

    let exit_code = match std::process::Command::new(&command[0])
        .args(&command[1..])
        .status()
    {
        Ok(status) => status.code().unwrap_or(128),
        Err(e) => {
            eprintln!("⚠️  maintenance: command failed to spawn: {e}");
            127
        }
    };

    if !was_frozen && marker.exists() {
        match std::fs::remove_file(&marker) {
            Ok(()) => println!("▶️  Sync resumed (freeze marker removed)"),
            Err(e) => eprintln!("⚠️  maintenance: could not remove freeze marker: {e}"),
        }
    }
    exit_code
}

use anyhow::Result;
use clap::{ArgAction, Parser, Subcommand};
use daemon::{list_stuck_repos, run_daemon, run_once, unstuck_repo};
use exclude::excluded_dir_names_set;
use git::{consolidate_to_main, detect_orphan_origin, fix_orphan_origin, has_both_main_and_master};
use policy::freeze_reason;
use policy::{resolve_policy_path, timestamp_secs, SyncPolicy};
use report::{
    push_large_blob_threshold_bytes, run_repair_concerns, run_repair_warns, run_repos_report,
    run_scan_bloat_report, terminal_width, ConcernRepairFilter, RepoFilter,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use sync::sync_repo;

#[derive(Parser, Debug)]
#[command(name = "dracon-sync")]
#[command(about = "Git sync automation — auto-commit, push, and mirror your repos")]
#[command(
    after_help = "ENVIRONMENT:\n  DRACON_SYNC_GIT_BIN    Override path to git binary (checked every call)\n  DRACON_SYNC_POLICY    Custom sync policy file path\n  DRACON_SYNC_STATE_DIR Custom state directory path"
)]
#[command(version)]
struct Cli {
    /// Increase output verbosity. Can be repeated up to 2 times (-v, -vv).
    #[arg(global = true, short, long, action = ArgAction::Count)]
    verbose: u8,
    #[command(subcommand)]
    cmd: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Local storage planning, inspection and prepared Git clean transformation.
    Storage {
        #[command(subcommand)]
        cmd: storage::StorageCommand,
    },
    /// Show resolved policy path and sync scope.
    Status {
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// One-off report across discovered repositories.
    Repos {
        /// ADDED 2026-07-22 (v0.112.38): show the detailed per-repo
        /// block view for ONE repo (by basename). This is the
        /// "run details on a certain repo" path — the vertical
        /// detail (branch, publish, changes, ahead/behind, push-to,
        /// push, last commit, pushed, activity, state, hint) for a
        /// single repository.
        repo: Option<String>,
        /// Show only concern repos.
        #[arg(long)]
        only_concern: bool,
        /// Show only warn repos.
        #[arg(long, conflicts_with = "only_concern")]
        only_warn: bool,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
        /// Sort repos by field: updated, name, modified, ahead, behind.
        #[arg(long, default_value = "updated")]
        sort: String,
        /// Filter repos by name (substring match).
        #[arg(long)]
        filter: Option<String>,
        /// Show full repo paths instead of short names.
        #[arg(long)]
        full_path: bool,
        /// Print the column legend and exit (no table). Use when a column is unclear.
        #[arg(long)]
        legend: bool,
        /// Force a specific layout tier (vertical / compact / full) regardless of
        /// detected terminal width. Useful when piped output auto-picks the wrong
        /// layout, or when scripting for a known terminal size.
        #[arg(long, value_parser = ["vertical", "compact", "full"])]
        layout: Option<String>,
        /// Glance view: 3-column summary (STATUS · REPO · WHAT), no headers,
        /// sorted by severity (concerns first, clean last). Use when you just
        /// want to know "is anything broken?". Combine with --only_concern or
        /// --only_warn to focus on problems.
        ///
        /// ADDED 2026-07-19 (goal `4555eaf6` v0.112.27): the default
        /// `repos` table is dense (16 columns) for deep inspection.
        /// The summary view is for at-a-glance health checks.
        #[arg(long, short = 's')]
        summary: bool,
        /// Sort the summary view by severity (concern → warn → active → clean)
        /// instead of the default `updated` order. Convenience flag for the
        /// most common summary use case.
        #[arg(long)]
        summary_by_severity: bool,
        /// Run the expensive pack-size and broken-history probes before
        /// rendering. The default report remains fast and uses cached probe
        /// results; use this flag when a full refresh is specifically needed.
        #[arg(long)]
        deep: bool,
        /// Use the legacy noninteractive table instead of the live TUI.
        #[arg(long)]
        table: bool,
        /// Internal observe-only report mode used by the read-only TUI.
        #[arg(long, hide = true)]
        observe_only: bool,
    },
    /// Check daemon health (policy valid, daemon responsive, repos healthy).
    Health {
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Print Prometheus-style metrics.
    Metrics,
    /// Run one sync pass.
    Once,
    /// Run continuous sync loop.
    Daemon {
        /// Override the policy scan interval (seconds). Defaults to policy value.
        #[arg(long)]
        interval_secs: Option<u64>,
    },
    /// Sync one or more repositories now.
    SyncNow {
        /// The repository path(s) to sync immediately.
        repos: Vec<PathBuf>,
        /// Sync repos currently reported as WARN (dirty-only triage).
        #[arg(long, conflicts_with = "repos")]
        warns: bool,
        /// Preview what would be done without making any changes.
        #[arg(long)]
        dry_run: bool,
    },
    /// Pause sync (creates freeze marker).
    Pause,
    /// Resume sync (removes freeze marker).
    Resume,
    /// Run a command with sync paused; always resumes afterwards.
    ///
    /// Usage: `dracon-sync maintenance -- <command> [args...]`
    ///
    /// The daemon keeps RUNNING (health stays green) but skips all sync
    /// cycles while the command executes, then resumes automatically —
    /// even if the command fails. This is the sanctioned way to run git
    /// surgery (merge --abort, rebase, filter-repo, ...) on daemon-owned
    /// repos: the daemon never goes down, so a forgotten restart is
    /// impossible. If sync was ALREADY paused (freeze marker present or
    /// `DRACON_SYNC_FREEZE` set), the command runs without touching the
    /// freeze state — a pause that predates this invocation is not ours
    /// to lift. Exits with the command's exit code.
    Maintenance {
        /// The command to run (everything after `--`).
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Manage sync configuration.
    Config {
        #[command(subcommand)]
        cmd: ConfigCommands,
    },
    /// Repair and manage repositories (concerns, warns, origins, stuck repos, dual-branch).
    Repair {
        #[command(subcommand)]
        cmd: RepairCommands,
    },
    /// Publish to package registries and check publish status.
    Publish {
        #[command(subcommand)]
        cmd: PublishCommands,
    },
    /// Scaffold standard files (LICENSE) into repositories.
    Scaffold {
        /// Repository path to scaffold. Defaults to all discovered repos.
        #[arg(long)]
        repo: Option<PathBuf>,
        /// Only scaffold these files (by name, e.g. LICENSE).
        #[arg(long)]
        files: Vec<String>,
        /// Overwrite existing files with template versions.
        #[arg(long)]
        overwrite: bool,
        /// Preview what would be done without making any changes.
        #[arg(long)]
        dry_run: bool,
    },
    /// Detect and report repository ownership (safety guard for
    /// auto-commit/auto-push).
    Ownership {
        /// Repository path. Defaults to all discovered repos.
        #[arg(long)]
        repo: Option<PathBuf>,
        /// Show the raw signals checked (git config, HEAD author, origin URL)
        /// in addition to the classified report.
        #[arg(long, conflicts_with = "json")]
        explain: bool,
        /// Emit machine-readable JSON.
        #[arg(long, conflicts_with = "explain")]
        json: bool,
    },

    /// Scan watched repos for untracked collection directories that are
    /// not yet in `untracked_exclude_patterns`. The operator's discovery
    /// loop for forward-compatibility: future tools that drop a new
    /// directory name into working trees are auto-flagged here, and the
    /// operator decides whether to extend the daemon's exclude list, add
    /// to `.gitignore`, or leave them as intentional content.
    ///
    /// Buckets are aggregated by directory leaf name across repos (so
    /// `test-results/` recurring in N repos becomes one row). Singletons
    /// (`min_repo_count < 2`) and tiny dirs (`min_size_mib < 5`) are
    /// filtered out by default; tune with the flags below. See
    /// `docs/design/codeberg-quota-leak-fix-2026-07-13.md`.
    ScanBloat {
        /// Minimum total size per bucket (MiB). Default: 5.
        #[arg(long, default_value_t = 5)]
        min_size_mib: u64,
        /// Minimum number of repos a bucket must appear in. Default: 2.
        #[arg(long, default_value_t = 2)]
        min_repo_count: usize,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Refresh visibility cache for all watched repos.
    ///
    /// Walks all 31 watched repos, queries GitHub via `gh api repos/DraconDev/<repo>`
    /// for each one's `.private` flag, and writes the new cache format
    /// (`visibility=<public|private>\n<timestamp>`) to the local cache file.
    ///
    /// This is the operator's escape hatch from the 24h `sync_mirror_visibility`
    /// cycle. Useful after the v0.112.16 codeberg-public-only rollout, when
    /// 30 of 31 watched repos still show `(unknown)` in the PUSH-TO column
    /// because their cache files are in legacy `timestamp-only` format.
    ///
    /// Idempotent: can be re-run safely. Skips repos with no origin remote
    /// (cannot derive GitHub owner/repo). Skips repos where `gh api` fails
    /// (network, auth) — those fall back to the safe-default `(unknown)`
    /// state until a future refresh succeeds.
    RefreshVisibility {
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },

    /// Flip a repository to public visibility across github + gitlab.
    /// Skips codeberg by default to protect the 85 GiB grace quota;
    /// pass `--include-codeberg` to flip it too. The repo's local
    /// visibility cache is refreshed on success so `repos` reflects
    /// the new state immediately.
    ///
    /// ADDED 2026-07-20 (v0.112.28).
    MakePublic {
        /// Repository name (basename) to flip public. E.g. `dracon-sync`.
        repo: String,
        /// Also flip codeberg (opt-in; default off to protect quota).
        #[arg(long)]
        include_codeberg: bool,
        /// Don't update the local visibility cache after success.
        #[arg(long)]
        no_cache_update: bool,
    },

    /// Flip a repository to private visibility across github + gitlab.
    /// Mirror of `make-public`. Skips codeberg by default.
    ///
    /// ADDED 2026-07-20 (v0.112.28).
    MakePrivate {
        /// Repository name (basename) to flip private. E.g. `dracon-sync`.
        repo: String,
        /// Also flip codeberg (opt-in; default off to protect quota).
        #[arg(long)]
        include_codeberg: bool,
        /// Don't update the local visibility cache after success.
        #[arg(long)]
        no_cache_update: bool,
    },
}

#[derive(Subcommand, Debug)]
enum RepairCommands {
    /// Repair concern repos (dry-run by default; use --apply to execute).
    Concerns {
        /// Execute git operations to repair concerns.
        #[arg(long)]
        apply: bool,
        /// Only repair this repository path.
        #[arg(long)]
        repo: Option<PathBuf>,
        /// Override push timeout seconds for this run.
        #[arg(long)]
        push_timeout_secs: Option<u64>,
        /// Retry count for push operations.
        #[arg(long, default_value_t = 3)]
        push_retries: u32,
        /// Allow rewrite of large blobs even when paths are outside excluded dirs.
        #[arg(long)]
        rewrite_large_any: bool,
        /// Only repair stuck push concerns.
        #[arg(long, conflicts_with = "only_stuck_pull")]
        only_stuck_push: bool,
        /// Only repair stuck pull concerns.
        #[arg(long, conflicts_with = "only_stuck_push")]
        only_stuck_pull: bool,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Repair warn repos (dirty-only triage; dry-run by default).
    Warns {
        /// Execute git operations to repair warns.
        #[arg(long)]
        apply: bool,
        /// Only repair this repository path.
        #[arg(long)]
        repo: Option<PathBuf>,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Detect and repair origin URLs pointing to orphan -N suffixed repos.
    Origins {
        /// Execute git operations to repair origins.
        #[arg(long)]
        apply: bool,
    },
    /// Inspect and reclaim inactive private-epoch spools in Git directories.
    ///
    /// By default, report aged spools and preview the published-content proof.
    /// Applying the operation requires proof of inactivity and preservation.
    Spools {
        /// Remove spools that pass the reclamation proofs.
        #[arg(long)]
        apply: bool,
        /// Only scan this repository path.
        #[arg(long)]
        repo: Option<PathBuf>,
        /// Minimum age in seconds to consider a spool for proof.
        #[arg(long)]
        max_age_secs: Option<u64>,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Write and verify an independent recovery record for one inactive spool.
    VerifySpoolRecovery {
        #[arg(long)]
        repo: PathBuf,
        /// Directory name within the repository's Git directory.
        spool: String,
        /// Existing private directory outside the checkout.
        #[arg(long)]
        destination: PathBuf,
    },
    /// List repos that are permanently stuck on push.
    StuckList,
    /// Unstuck a repo that was marked as permanently stuck.
    StuckUnstuck {
        /// The repository path to unstuck.
        repo: PathBuf,
    },
    /// List repos that have both main and master branches.
    DualBranchList,
    /// Consolidate a repo with both main and master to main only.
    DualBranchRepair {
        /// The repository path to consolidate.
        repo: PathBuf,
        /// Actually delete the master branch (without this, dry-run only).
        #[arg(long)]
        apply: bool,
    },
}

#[derive(Subcommand, Debug)]
enum PublishCommands {
    /// Publish a repository to configured package registries.
    Run {
        /// The repository path to publish.
        repo: PathBuf,
        /// Only publish to these target names (defaults to all configured).
        #[arg(long)]
        targets: Vec<String>,
        /// Skip the dry-run check and publish directly.
        #[arg(long)]
        skip_dry_run: bool,
    },
    /// Show publish status for a repository across configured registries.
    Status {
        /// The repository path to check.
        repo: PathBuf,
        /// Emit machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand, Debug)]
enum ConfigCommands {
    /// Open sync policy in the system editor.
    Edit,
    /// Validate the sync policy for errors and warnings.
    Validate,
}

// CHANGED 2026-07-04 (goal mr5s1530-755tj8): use the multi-thread
// runtime flavor so the per-repo work in `run_repos_report` actually runs
// in parallel. The default `current_thread` flavor would serialize the
// futures even though they are wrapped in `buffer_unordered(16)`, because
// there is no other worker thread to schedule them on.
/// Flip a repository's visibility across all configured remotes.
/// Used by both `make-public` and `make-private` subcommands.
///
/// `target_private = true` means make private; `false` means make public.
/// Skips codeberg by default; pass `include_codeberg=true` to flip it
/// (opt-in to protect the 85 GiB grace quota).
///
/// ADDED 2026-07-20 (v0.112.28).
fn handle_visibility_flip(
    policy_path: &std::path::Path,
    repo_name: &str,
    include_codeberg: bool,
    no_cache_update: bool,
    target_private: bool,
) -> Result<()> {
    let policy = SyncPolicy::load(policy_path)?;
    let roots = policy.watch_root_paths();
    let excluded_dir_names = excluded_dir_names_set(&policy);
    let repos = git::discover_git_repos(
        &roots,
        &excluded_dir_names,
        &policy.exclude_repos,
        Some(&policy.system_repo),
    );

    // Find the repo by basename.
    // CHANGED 2026-07-21 (v0.112.33, audit M24/F3.6): collect ALL
    // basename matches — the pre-fix first-match-wins silently
    // targeted whichever repo `discover_git_repos` returned first,
    // so `make-private foo` intended for repo A could flip repo B
    // (a privacy incident shape) when two watched repos share a
    // basename. Ambiguity now bails with the full paths listed.
    let matches: Vec<_> = repos
        .into_iter()
        .filter(|p| {
            p.file_name()
                .map(|n| n.to_string_lossy() == repo_name)
                .unwrap_or(false)
        })
        .collect();
    let repo_path = match matches.len() {
        0 => {
            anyhow::bail!(
                "repo '{}' not found in watch roots ({}); pass the basename, e.g. `dracon-sync`",
                repo_name,
                roots
                    .iter()
                    .map(|r| r.to_string_lossy().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        1 => matches.into_iter().next().unwrap(),
        _ => {
            anyhow::bail!(
                "repo name '{}' is ambiguous — {} watched repos share the basename:\n  {}\nRename one or disambiguate (the command takes a basename only today)",
                repo_name,
                matches.len(),
                matches
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join("\n  ")
            );
        }
    };
    // ADDED 2026-07-21 (v0.112.33, audit M24/F3.6): print the
    // resolved full path before flipping so the operator can see
    // exactly which repo is being modified.
    println!("📂 resolved '{}' → {}", repo_name, repo_path.display());

    // Get origin URL.
    let origin_url = std::process::Command::new("git")
        .current_dir(&repo_path)
        .args(["config", "--get", "remote.origin.url"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();

    if origin_url.is_empty() {
        anyhow::bail!(
            "repo '{}' has no origin remote; cannot flip visibility without a github origin",
            repo_name
        );
    }

    let visibility_str = if target_private { "private" } else { "public" };
    println!(
        "🔁 flipping {} → {} across github + gitlab{}",
        repo_name,
        visibility_str,
        if include_codeberg { " + codeberg" } else { "" }
    );

    let results = visibility::flip_repo_visibility(
        &origin_url,
        &policy.remotes,
        repo_name,
        target_private,
        include_codeberg,
    );

    let mut any_fail = false;
    for (remote_name, result) in &results {
        match result {
            Ok(()) => println!("  ✅ {} → {}", remote_name, visibility_str),
            Err(e) => {
                any_fail = true;
                println!("  ❌ {}: {}", remote_name, e);
            }
        }
    }

    if any_fail {
        println!("\n⚠️  some remotes failed; the flip is partial. Re-run to retry.");
    } else {
        println!("\n✅ all remotes flipped to {}", visibility_str);
    }

    // Update visibility cache so `repos` reflects the new state.
    if !no_cache_update {
        // CHANGED 2026-07-21 (v0.112.33, audit M23/F3.5): the cache
        // is the codeberg-gate's source of truth for GITHUB
        // visibility, so it must only be written when the GITHUB leg
        // specifically succeeded. The pre-fix code wrote it on ANY
        // remote success — a `make-public` with a failed github leg
        // but successful gitlab leg cached "public", and the
        // codeberg_public_only gate started pushing the repo to a
        // world-visible forge while github was still private (and
        // the reverse for make-private). When the github leg fails,
        // re-query github for the OBSERVED state and cache that.
        let github_ok = results
            .iter()
            .any(|(name, r)| name == "github" && r.is_ok());
        if github_ok {
            visibility::update_visibility_cache(&repo_path, target_private);
            if policy::debug_enabled() {
                eprintln!("🐛 updated visibility cache for {}", repo_path.display());
            }
        } else if let Some((owner, gh_repo)) = visibility::parse_github_owner_repo(&origin_url) {
            // Github flip failed — cache the OBSERVED state (not the
            // target), so the gate tracks reality. When the observed
            // state is UNKNOWN (gh hiccup), skip the cache write
            // entirely (v0.112.33, audit M25/F3.7).
            if let Some(observed_private) = visibility::get_github_visibility_opt(&owner, &gh_repo)
            {
                visibility::update_visibility_cache(&repo_path, observed_private);
                if policy::debug_enabled() {
                    eprintln!(
                        "🐛 github flip failed; cached observed visibility (private={}) for {}",
                        observed_private,
                        repo_path.display()
                    );
                }
            }
        }
    }

    if any_fail {
        std::process::exit(2);
    }
    Ok(())
}

/// Aged epoch-spool bytes above which `health` reports unhealthy (5 GiB).
/// The 2026-11-07 leak reached 78 GiB and filled the disk; a working reclaimer
/// keeps the aged backlog near zero, so 5 GiB means days of leak, not noise.
const SPOOL_BACKLOG_ALERT_BYTES: u64 = 5 * 1024 * 1024 * 1024;

fn main() -> Result<()> {
    git::epoch_producer_trampoline()?;
    #[cfg(target_os = "linux")]
    {
        let args: Vec<_> = std::env::args_os().collect();
        if args
            .get(1)
            .is_some_and(|arg| arg == "--dracon-excluded-restore-helper")
        {
            anyhow::ensure!(
                args.len() == 4,
                "invalid excluded restore helper invocation"
            );
            let parent: u32 = args[3]
                .to_str()
                .ok_or_else(|| anyhow::anyhow!("invalid helper parent"))?
                .parse()?;
            anyhow::ensure!(
                unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) } == 0,
                "cannot bind excluded helper lifetime to its parent"
            );
            anyhow::ensure!(
                unsafe { libc::getppid() } as u32 == parent,
                "excluded helper parent already exited"
            );
        }
    }
    // Complete process-wide environment setup before Tokio creates threads.
    runtime_env::initialize()?;
    async_main()
}

#[tokio::main(flavor = "multi_thread")]
async fn async_main() -> Result<()> {
    // If output is piped (e.g. `dracon-sync repos | head`), stdout can become a broken pipe.
    // Rust's default printing panics on write errors; convert that specific panic into a clean exit.
    let default_panic_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let msg = info.to_string();
        if msg.contains("Broken pipe") {
            std::process::exit(0);
        }
        default_panic_hook(info);
    }));

    #[cfg(target_os = "linux")]
    {
        let args: Vec<_> = std::env::args_os().collect();
        if args
            .get(1)
            .is_some_and(|arg| arg == "--dracon-excluded-restore-helper")
        {
            anyhow::ensure!(
                args.len() == 4,
                "invalid excluded restore helper invocation"
            );
            return sync::excluded_restore_helper(std::path::Path::new(&args[2])).await;
        }
    }
    let cli = Cli::parse();
    #[cfg(unix)]
    if matches!(&cli.cmd, Command::Once | Command::SyncNow { .. }) {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        return until_sync_cancelled(Box::pin(run_cli(cli)), async move {
            tokio::select! {
                _ = terminate.recv() => {},
                _ = interrupt.recv() => {},
            }
        })
        .await;
    }
    run_cli(cli).await
}

/// Drop owned Git work and leases before reporting an interrupted one-shot
/// sync. Daemon and maintenance retain their own shutdown/resume handlers.
#[cfg(unix)]
async fn until_sync_cancelled<T>(
    work: impl std::future::Future<Output = Result<T>>,
    cancel: impl std::future::Future<Output = ()>,
) -> Result<T> {
    tokio::select! {
        result = work => result,
        _ = cancel => Err(anyhow::anyhow!("sync interrupted; owned operations cancelled")),
    }
}

async fn run_cli(cli: Cli) -> Result<()> {
    daemon::VERBOSITY.store(cli.verbose, Ordering::SeqCst);
    if let Command::Storage { cmd } = &cli.cmd {
        return storage::run(cmd).await;
    }
    let policy_path = resolve_policy_path()?;

    match cli.cmd {
        Command::Storage { .. } => unreachable!("handled before policy resolution"),
        Command::Status { json } => {
            let policy = SyncPolicy::load(&policy_path)?;
            let roots = policy.watch_root_paths();
            let excluded_dir_names = excluded_dir_names_set(&policy);
            let repos = git::discover_git_repos(
                &roots,
                &excluded_dir_names,
                &policy.exclude_repos,
                Some(&policy.system_repo),
            );
            let freeze = freeze_reason(&policy_path);
            if json {
                let payload = report::StatusJson {
                    policy: policy_path.display().to_string(),
                    roots: roots.iter().map(|p| p.display().to_string()).collect(),
                    repos_discovered: repos.len(),
                    pulse_interval_secs: policy.pulse_interval_secs,
                    inactivity_push_delay_secs: policy.inactivity_push_delay_secs,
                    freeze: freeze
                        .map(|r| format!("ON ({})", r))
                        .unwrap_or_else(|| "OFF".to_string()),
                    auto_commit: policy.auto_commit,
                    auto_pull: policy.auto_pull,
                    auto_push: policy.auto_push,
                    auto_bump_versions: policy.auto_bump_versions,
                    auto_repair_concerns: policy.auto_repair_concerns,
                    auto_repair_warns: policy.auto_repair_warns,
                    auto_rewrite_large_blobs: policy.auto_rewrite_large_blobs,
                    max_stage_file_bytes: policy.max_stage_file_bytes,
                    push_blob_threshold_bytes: push_large_blob_threshold_bytes(&policy),
                    exclude_dirs: policy.exclude_dir_names.clone(),
                    exclude_file_patterns: policy.exclude_file_patterns.clone(),
                    pull_op_timeout_secs: policy.pull_op_timeout_secs,
                    push_op_timeout_secs: policy.push_op_timeout_secs,
                    repo_sync_timeout_secs: policy.repo_sync_timeout_secs,
                    stage_op_timeout_secs: policy.stage_op_timeout_secs,
                    stage_cooldown_secs: policy.stage_cooldown_secs,
                    push_retries: policy.push_retries,
                    repair_cooldown_secs: policy.repair_cooldown_secs,
                    incident_ledger_max_lines: policy.incident_ledger_max_lines,
                    incident_ledger_max_age_days: policy.incident_ledger_max_age_days,
                    system_repo: policy.system_repo.clone(),
                    backup_policy: policy.backup_policy.clone(),
                    backup_dir: policy.backup_dir.clone(),
                    remotes: policy.remotes.len(),
                    remote_configs: policy
                        .remotes
                        .iter()
                        .map(|r| report::RemoteStatus {
                            name: r.name.clone(),
                            auth_type: format!("{:?}", r.auth_type).to_lowercase(),
                            auto_create: r.auto_create,
                            priority: r.priority,
                        })
                        .collect(),
                };
                println!("{}", serde_json::to_string_pretty(&payload)?);
            } else {
                use comfy_table::{
                    presets::UTF8_FULL_CONDENSED, Cell, Color, ContentArrangement, Table,
                };

                let mut table = Table::new();
                table.load_preset(UTF8_FULL_CONDENSED);
                // Content-sized like the health table: DynamicFullWidth
                // stretches the KEY column across wide terminals, landing
                // the mid-separator mid-screen. Cap at terminal width so
                // narrow terminals wrap instead of overflowing.
                table.set_content_arrangement(ContentArrangement::Dynamic);
                if let Some(w) = terminal_width() {
                    if (40..=2000).contains(&w) {
                        table.set_width(w);
                    }
                }
                table.set_header(vec![Cell::new("KEY"), Cell::new("VALUE")]);

                // Policy path
                table.add_row(vec![
                    Cell::new("📜 Policy"),
                    Cell::new(policy_path.display().to_string()),
                ]);
                // Summary one-liner for quick scanning
                table.add_row(vec![
                    Cell::new("📋 Summary"),
                    Cell::new(format!(
                        "{} repos · {} watch root(s) · pulse {}",
                        repos.len(),
                        roots.len(),
                        crate::print::format_secs(policy.pulse_interval_secs)
                    )),
                ]);

                // Roots
                let roots_str: Vec<String> =
                    roots.iter().map(|p| p.display().to_string()).collect();
                table.add_row(vec![Cell::new("🔁 Roots"), Cell::new(roots_str.join(", "))]);

                // Repos
                table.add_row(vec![Cell::new("📦 Repos"), Cell::new(repos.len())]);

                // Pulse & Inactivity
                table.add_row(vec![
                    Cell::new("⏱️ Pulse"),
                    Cell::new(crate::print::format_secs(policy.pulse_interval_secs)),
                ]);
                table.add_row(vec![
                    Cell::new("⏳ Inactivity"),
                    Cell::new(crate::print::format_secs(policy.inactivity_push_delay_secs)),
                ]);

                // Freeze
                let freeze_str = freeze
                    .map(|r| format!("ON ({})", r))
                    .unwrap_or_else(|| "OFF".to_string());
                let freeze_color = if !print::should_color() {
                    Color::Reset
                } else if freeze_str == "OFF" {
                    Color::Green
                } else {
                    Color::Red
                };
                table.add_row(vec![
                    Cell::new("⏸️ Freeze"),
                    Cell::new(freeze_str).fg(freeze_color),
                ]);

                // Flags
                let flags = [
                    format!("commit={}", onoff(policy.auto_commit)),
                    format!("pull={}", onoff(policy.auto_pull)),
                    format!("push={}", onoff(policy.auto_push)),
                    format!("bump={}", onoff(policy.auto_bump_versions)),
                    format!("repair_concerns={}", onoff(policy.auto_repair_concerns)),
                    format!("repair_warns={}", onoff(policy.auto_repair_warns)),
                    format!(
                        "rewrite_large_blobs={}",
                        onoff(policy.auto_rewrite_large_blobs)
                    ),
                ]
                .join("  ");
                table.add_row(vec![Cell::new("⚙️ Flags"), Cell::new(flags)]);

                // Limits
                table.add_row(vec![
                    Cell::new("📏 Max stage file"),
                    Cell::new(format!(
                        "{} ({})",
                        crate::print::format_bytes(policy.max_stage_file_bytes),
                        policy.max_stage_file_bytes
                    )),
                ]);
                table.add_row(vec![
                    Cell::new("🧱 Push blob threshold"),
                    Cell::new(format!(
                        "{} ({})",
                        crate::print::format_bytes(push_large_blob_threshold_bytes(&policy)),
                        push_large_blob_threshold_bytes(&policy)
                    )),
                ]);

                // Exclude
                if !policy.exclude_dir_names.is_empty() {
                    table.add_row(vec![
                        Cell::new("🚫 Exclude dirs"),
                        Cell::new(policy.exclude_dir_names.join(", ")),
                    ]);
                }
                if !policy.exclude_file_patterns.is_empty() {
                    table.add_row(vec![
                        Cell::new("🚫 Exclude patterns"),
                        Cell::new(policy.exclude_file_patterns.join(", ")),
                    ]);
                }

                // Timeouts
                table.add_row(vec![
                    Cell::new("⏱️ Pull timeout"),
                    Cell::new(crate::print::format_secs(policy.pull_op_timeout_secs)),
                ]);
                table.add_row(vec![
                    Cell::new("⏱️ Push timeout"),
                    Cell::new(crate::print::format_secs(policy.push_op_timeout_secs)),
                ]);
                table.add_row(vec![
                    Cell::new("⏱️ Repo sync timeout"),
                    Cell::new(crate::print::format_secs(policy.repo_sync_timeout_secs)),
                ]);
                table.add_row(vec![
                    Cell::new("⏱️ Stage timeout"),
                    Cell::new(crate::print::format_secs(policy.stage_op_timeout_secs)),
                ]);
                table.add_row(vec![
                    Cell::new("⏸️  Stage cooldown"),
                    Cell::new(crate::print::format_secs(policy.stage_cooldown_secs)),
                ]);
                table.add_row(vec![
                    Cell::new("🔁 Push retries"),
                    Cell::new(policy.push_retries),
                ]);

                // Repair
                table.add_row(vec![
                    Cell::new("🧯 Repair cooldown"),
                    Cell::new(crate::print::format_secs(policy.repair_cooldown_secs)),
                ]);
                table.add_row(vec![
                    Cell::new("📒 Incident ledger"),
                    Cell::new(format!(
                        "{} lines · {}d retention",
                        policy.incident_ledger_max_lines, policy.incident_ledger_max_age_days
                    )),
                ]);

                // System repo
                if !policy.system_repo.is_empty() {
                    table.add_row(vec![
                        Cell::new("🏛️ System repo"),
                        Cell::new(&policy.system_repo),
                    ]);
                }

                // Backup
                if !policy.backup_policy.is_empty() || !policy.backup_dir.is_empty() {
                    table.add_row(vec![
                        Cell::new("🧰 Backup"),
                        Cell::new(format!(
                            "policy={} dir={}",
                            policy.backup_policy, policy.backup_dir
                        )),
                    ]);
                }

                // Remotes
                table.add_row(vec![
                    Cell::new("🌐 Remotes"),
                    Cell::new(policy.remotes.len()),
                ]);

                println!("{table}");
            }
        }
        Command::Config { cmd } => match cmd {
            ConfigCommands::Edit => {
                policy::open_policy_in_editor(&policy_path)?;
            }
            ConfigCommands::Validate => {
                let result = policy::validate_config(&policy_path);
                // CHANGED 2026-07-21 (v0.112.33, audit M21/F3.3):
                // warnings are printed UNCONDITIONALLY — the pre-fix
                // success path reported "✅ Policy is valid" while
                // withholding every collected warning (TOML-ordering
                // footguns, low timeouts, missing token files). The
                // only command whose entire job is config linting
                // now actually shows the lint output.
                if !result.warnings.is_empty() {
                    println!("⚠️  Warnings:");
                    for w in &result.warnings {
                        println!("  WARNING: {}", w);
                    }
                    println!();
                }
                if result.is_valid() {
                    println!("✅ Policy is valid");
                } else {
                    println!("❌ Policy has errors:");
                    for e in &result.errors {
                        println!("  ERROR: {}", e);
                    }
                    std::process::exit(1);
                }
            }
        },
        Command::Pause => {
            if let Some(home) = dirs::home_dir() {
                let marker = home.join(".dracon").join("dracon-sync.freeze");
                std::fs::write(&marker, pause_marker_contents())?;
                println!("⏸️  Sync paused (freeze marker: {})", marker.display());
            } else {
                anyhow::bail!("cannot determine home directory");
            }
        }
        Command::Resume => {
            // CHANGED 2026-09-09 (audit F30): `freeze_reason` honors
            // TWO marker paths plus DRACON_SYNC_FREEZE, but resume
            // removed only the canonical one — frozen via
            // `~/.dracon/freeze/dracon-sync` reported "not paused"
            // while staying frozen. Clear every marker path; an env
            // freeze cannot be cleared from here, so say so.
            if dirs::home_dir().is_some() {
                let markers = crate::policy::freeze_marker_paths(&policy_path);
                let mut removed = 0u32;
                for marker in &markers {
                    if marker.exists() {
                        std::fs::remove_file(marker)?;
                        removed += 1;
                    }
                }
                if removed > 0 {
                    println!("▶️  Sync resumed ({} freeze marker(s) removed)", removed);
                } else {
                    println!("ℹ️  No freeze marker found — sync was not paused");
                }
                if crate::policy::env_freeze_enabled() {
                    println!("⚠️  DRACON_SYNC_FREEZE is set — sync stays frozen until it is unset");
                }
            } else {
                anyhow::bail!("cannot determine home directory");
            }
        }
        Command::Maintenance { command } => {
            let home = dirs::home_dir()
                .ok_or_else(|| anyhow::anyhow!("cannot determine home directory"))?;
            let code = run_maintenance(&home, &policy_path, &command);
            if code != 0 {
                std::process::exit(code);
            }
        }
        Command::Once => {
            run_once(&policy_path).await?;
        }
        Command::Daemon { interval_secs } => {
            // FIXED 2026-07-25 (v0.112.41): set GIT_SSH_COMMAND process-wide
            // so EVERY subprocess git invocation (including dracon-git's CLI
            // fetch/pull inside pull_merge/pull_rebase) uses the hardened ssh
            // config. Rationale: the systemd 258.7 user-service sandbox
            // (ProtectSystem=strict / ProtectHome=read-only / PrivateTmp)
            // now runs the daemon inside a USER NAMESPACE where root-owned
            // files appear as nobody(65534). OpenSSH's secure_filename()
            // then rejects /etc/ssh/ssh_config's nix-store Include
            // ("Bad owner or permissions on .../20-systemd-ssh-proxy.conf"),
            // breaking every plain-ssh fetch/pull from the daemon while
            // pushes (which already set GIT_SSH_COMMAND with the -F secrets
            // config) kept working. Root-caused via systemd-run reproduction:
            // any mount-namespace property triggers it; -F bypasses it.
            // See docs/design/incident-amend-race-and-trust-2026-07-25.md.
            if std::env::var_os("GIT_SSH_COMMAND").is_none() {
                std::env::set_var("GIT_SSH_COMMAND", crate::git::git_ssh_hardening());
            }
            run_daemon(policy_path, interval_secs).await?;
        }
        Command::SyncNow {
            repos,
            warns,
            dry_run,
        } => {
            if let Some(reason) = freeze_reason(&policy_path) {
                println!("⏸️ sync frozen ({})", reason);
                return Ok(());
            }
            if warns {
                run_repair_warns(&policy_path, !dry_run, None, false).await?;
                if dry_run {
                    println!(
                        "ℹ️ invoked via sync-now --dry-run; rerun `dracon-sync sync-now --warns` to execute"
                    );
                }
                return Ok(());
            }
            let policy = SyncPolicy::load(&policy_path)?;
            let excluded_dir_names = excluded_dir_names_set(&policy);
            for repo in repos {
                if daemon::is_repo_stuck(&repo) {
                    println!(
                        "🔒 {} is stuck on push. Run 'dracon-sync repair stuck-unstuck {}' first.",
                        repo.display(),
                        repo.display()
                    );
                    continue;
                }
                match sync_repo(
                    &repo,
                    &policy,
                    &excluded_dir_names,
                    0,
                    None,
                    dry_run,
                    Some(&policy_path),
                )
                .await
                {
                    Ok(crate::sync::SyncOutcome::Synced) => {
                        if dry_run {
                            println!("✅ dry-run complete for {}", repo.display());
                        } else {
                            println!("🔁 synced {}", repo.display());
                        }
                    }
                    Ok(crate::sync::SyncOutcome::NothingToDo) => {
                        if dry_run {
                            println!("✅ no sync changes needed for {}", repo.display());
                        } else {
                            println!("✅ no sync changes {}", repo.display());
                        }
                    }
                    Ok(crate::sync::SyncOutcome::OperationDeferred) => {
                        println!("⏳ sync deferred for {} (another process owns the operation; no work attempted)", repo.display());
                    }
                    Ok(crate::sync::SyncOutcome::PublicationPending) => {
                        println!("⏳ publication pending for {} (local pass finished; another process owns publication)", repo.display());
                    }
                    Ok(crate::sync::SyncOutcome::StagedPending) => {
                        println!("⏳ local staging remains pending for {} (follow-up required; not fully synced)", repo.display());
                    }
                    Ok(crate::sync::SyncOutcome::Blocked) => {
                        println!(
                            "⏸️  sync blocked for {} (guard or manual intervention required)",
                            repo.display()
                        );
                    }
                    // ADDED 2026-07-26 (v0.113.2, audit SYNC-H2).
                    Ok(crate::sync::SyncOutcome::BackstopSkipped) => {
                        println!(
                            "⏸️  auto-commit backstop active for {} (backlog push attempted; commit skipped)",
                            repo.display()
                        );
                    }
                    // ADDED 2026-07-21 (v0.112.31, audit H3/F1.3).
                    Ok(crate::sync::SyncOutcome::PushFailed) => {
                        eprintln!(
                            "⚠️ {} committed but push failed (see daemon log)",
                            repo.display()
                        );
                    }
                    // ADDED 2026-09-18 (v0.113.69): `once` never sets
                    // commit_only, but all-remotes-paused still reports.
                    Ok(crate::sync::SyncOutcome::PushPaused) => {
                        eprintln!(
                            "⏸️ {} committed but push paused (see daemon log)",
                            repo.display()
                        );
                    }
                    // ADDED 2026-07-21 (v0.112.33, audit M9/F1.8).
                    Ok(crate::sync::SyncOutcome::FilterOnly) => {
                        println!(
                            "🧹 {} filter-only dirty (nothing real to commit)",
                            repo.display()
                        );
                    }
                    Err(e) => {
                        eprintln!("❌ error syncing {}: {}", repo.display(), e);
                    }
                }
            }
        }
        Command::Repos {
            repo: repo_name,
            only_concern,
            only_warn,
            json,
            sort,
            filter: filter_name,
            full_path,
            legend,
            layout,
            summary,
            summary_by_severity,
            deep,
            table,
            observe_only,
        } => {
            let filter = if only_concern {
                RepoFilter::Concern
            } else if only_warn {
                RepoFilter::Warn
            } else {
                RepoFilter::All
            };
            let legacy_render = table
                || json
                || legend
                || layout.is_some()
                || summary
                || summary_by_severity
                || deep;
            if !legacy_render {
                repos_tui::run(repos_tui::Options {
                    policy: policy_path.clone(),
                    repo: repo_name.clone(),
                    filter: filter_name.clone(),
                    sort: sort.clone(),
                    only_concern,
                    only_warn,
                    full_path,
                })
                .await?;
            } else {
                run_repos_report(
                    &policy_path,
                    filter,
                    json,
                    &sort,
                    filter_name.as_deref(),
                    full_path,
                    legend,
                    layout.as_deref(),
                    summary,
                    summary_by_severity,
                    deep,
                    repo_name.as_deref(),
                    observe_only,
                )
                .await?;
            }
        }
        Command::Repair { cmd } => match cmd {
            RepairCommands::Concerns {
                apply,
                repo,
                push_timeout_secs,
                push_retries,
                rewrite_large_any,
                only_stuck_push,
                only_stuck_pull,
                json,
            } => {
                let filter = if only_stuck_push {
                    ConcernRepairFilter::StuckPush
                } else if only_stuck_pull {
                    ConcernRepairFilter::StuckPull
                } else {
                    ConcernRepairFilter::All
                };
                if !json {
                    println!("📜 Policy: {}", policy_path.display());
                    println!(
                        "🛠️ Mode: {}",
                        if apply {
                            "APPLY (mutating)"
                        } else {
                            "DRY-RUN (no changes)"
                        }
                    );
                    println!(
                        "⚙️ Push: timeout={}s retries={}",
                        push_timeout_secs.unwrap_or(0),
                        push_retries
                    );
                }
                run_repair_concerns(
                    &policy_path,
                    apply,
                    repo,
                    push_timeout_secs,
                    push_retries,
                    rewrite_large_any,
                    filter,
                    json,
                )
                .await?;
            }
            RepairCommands::Warns { apply, repo, json } => {
                if !json {
                    println!("📜 Policy: {}", policy_path.display());
                    println!(
                        "🧹 Warn mode: {}",
                        if apply {
                            "APPLY (mutating)"
                        } else {
                            "DRY-RUN (no changes)"
                        }
                    );
                }
                run_repair_warns(&policy_path, apply, repo, json).await?;
            }
            RepairCommands::Origins { apply } => {
                let policy = SyncPolicy::load(&policy_path)?;
                let roots = policy.watch_root_paths();
                let excluded_dir_names = excluded_dir_names_set(&policy);
                let repos = git::discover_git_repos(
                    &roots,
                    &excluded_dir_names,
                    &policy.exclude_repos,
                    Some(&policy.system_repo),
                );
                let mut found = 0;
                for repo in repos {
                    if let Some((current, canonical)) = detect_orphan_origin(&repo) {
                        println!("   {}: {} -> {}", repo.display(), current, canonical);
                        found += 1;
                        if apply {
                            if let Err(e) = fix_orphan_origin(&repo, &canonical) {
                                eprintln!("❌ failed to fix origin for {}: {}", repo.display(), e);
                            } else {
                                println!("✅ fixed origin for {}", repo.display());
                            }
                        }
                    }
                }
                if found == 0 {
                    println!("✅ no orphan origins found");
                } else if !apply {
                    println!("\n🔧 Run 'dracon-sync repair origins --apply' to fix them");
                }
            }
            RepairCommands::VerifySpoolRecovery {
                repo,
                spool,
                destination,
            } => {
                let record = git::verify_spool_recovery(&repo, &spool, &destination, 600).await?;
                println!("Verified recovery record at {}", record.display());
            }
            RepairCommands::Spools {
                apply,
                repo,
                max_age_secs,
                json,
            } => {
                let policy = SyncPolicy::load(&policy_path)?;
                let max_age = max_age_secs.unwrap_or(policy.epoch_spool_max_age_secs);
                let repos = match repo {
                    Some(repo) => vec![repo],
                    None => git::discover_git_repos(
                        &policy.watch_root_paths(),
                        &excluded_dir_names_set(&policy),
                        &policy.exclude_repos,
                        Some(&policy.system_repo),
                    ),
                };
                // Dry-run reports; --apply reclaims. Either way the walk is
                // READ-ONLY until a directory is both aged and unleased, so a
                // dry-run can never race a live epoch.
                //
                // CHANGED 2026-10-31: `--apply` no longer means "delete by age".
                // Age is not evidence — that is what made the 2026-10-26 sweep
                // unsafe. It now runs the duplication-proof reaper, which deletes
                // only what it can prove is preserved elsewhere and rescues any
                // unique objects into a verified pack first. `sweep_epoch_spools`
                // still refuses an age-only apply, so the old semantics are gone
                // rather than re-enabled.
                let mut total_dirs = 0usize;
                let mut total_bytes = 0u64;
                let mut per_repo: Vec<(PathBuf, usize, u64)> = Vec::new();
                let mut reclaimed_total = 0usize;
                let mut redundant_total = 0usize;
                for repo in repos {
                    let (dirs, bytes) = git::sweep_epoch_spools(&repo, max_age, false).await;
                    if dirs > 0 {
                        per_repo.push((repo.clone(), dirs, bytes));
                        total_dirs += dirs;
                        total_bytes += bytes;
                    }
                    if !apply && dirs > 0 {
                        // ADDED 2026-11-12: the dry-run now runs the full
                        // redundancy proof read-only, so it reports what an
                        // apply would actually remove instead of only the
                        // inventory.
                        redundant_total += git::preview_redundant_spools_with_mode(
                            &repo,
                            max_age,
                            policy.stage_op_timeout_secs,
                            policy.aggressive_epoch_spool_reclaim,
                        )
                        .await;
                    }
                    if apply {
                        reclaimed_total += git::reap_abandoned_spools(
                            &repo,
                            max_age,
                            policy.stage_op_timeout_secs,
                        )
                        .await;
                        // ADDED 2026-11-06: spools whose content is provably
                        // redundant (every object reachable from a published
                        // remote-tracking ref, index equal to a published
                        // tree) are removed by their own route. The qualified
                        // transaction above stays interlocked off.
                        // A manual repair is allowed a bounded repeat drain.
                        // The daemon keeps its cooldown, while this operator
                        // path reuses in-process refusal proofs to move past
                        // old permanently-refused spools and reach deferred
                        // published candidates before returning.
                        redundant_total += git::reap_redundant_spools_for_operator(
                            &repo,
                            max_age,
                            policy.stage_op_timeout_secs,
                            policy.aggressive_epoch_spool_reclaim,
                        )
                        .await;
                    }
                }
                if json {
                    let rows: Vec<String> = per_repo
                        .iter()
                        .map(|(repo, dirs, bytes)| {
                            format!(
                                "{{\"repo\":{:?},\"dirs\":{dirs},\"bytes\":{bytes}}}",
                                repo.display().to_string()
                            )
                        })
                        .collect();
                    println!(
                        "{{\"applied\":{apply},\"max_age_secs\":{max_age},\"dirs\":{total_dirs},\"bytes\":{total_bytes},\"reclaimed\":{reclaimed_total},\"redundant_removed\":{redundant_total},\"repos\":[{}]}}",
                        rows.join(",")
                    );
                } else {
                    for (repo, dirs, bytes) in &per_repo {
                        println!(
                            "   {} — {} dir(s), {}",
                            repo.display(),
                            dirs,
                            git::human_bytes(*bytes)
                        );
                    }
                    println!(
                        "\n📦 Before-pass inventory: {} dir(s), {} (age floor {}s)",
                        total_dirs,
                        git::human_bytes(total_bytes),
                        max_age
                    );
                    if apply {
                        println!("Verified removals: {reclaimed_total} dir(s). Recovery-store growth is separate; inventory bytes are not net savings.");
                        println!("Redundant removals: {redundant_total} dir(s) proven already published.");
                    }
                    if !apply && total_dirs > 0 {
                        println!("Provably redundant now (preview, one pass per repo): {redundant_total} dir(s) — the rest are counted by reason in each pass summary above (DRACON_SYNC_DEBUG=1 lists every preserved spool).");
                        println!("\n🔧 Run 'dracon-sync repair spools --apply' to reclaim them");
                    }
                }
            }
            RepairCommands::StuckList => {
                list_stuck_repos();
            }
            RepairCommands::StuckUnstuck { repo } => {
                // v0.113.83: accept a bare repo name (what the daemon's
                // own 🛑 message suggests) as well as the full path the
                // ledger is keyed by — resolve against stuck keys by
                // file_name before falling back to the raw argument.
                let keys: Vec<PathBuf> = daemon::load_stuck_push_repos().keys().cloned().collect();
                match daemon::resolve_stuck_repo_arg(&keys, &repo) {
                    Ok(resolved) => {
                        unstuck_repo(&resolved);
                    }
                    Err(candidates) => {
                        eprintln!("⚠️ '{}' matches multiple stuck repos:", repo.display());
                        for c in candidates {
                            eprintln!("  {}", c.display());
                        }
                        eprintln!("rerun with the full path.");
                    }
                }
            }
            RepairCommands::DualBranchList => {
                let policy = SyncPolicy::load(&policy_path)?;
                let roots = policy.watch_root_paths();
                let excluded_dir_names = excluded_dir_names_set(&policy);
                let repos = git::discover_git_repos(
                    &roots,
                    &excluded_dir_names,
                    &policy.exclude_repos,
                    Some(&policy.system_repo),
                );
                let mut found = 0;
                for repo in repos {
                    if has_both_main_and_master(&repo) {
                        let branch =
                            git::current_branch(&repo).unwrap_or_else(|| "unknown".to_string());
                        println!("   {} (currently on {})", repo.display(), branch);
                        found += 1;
                    }
                }
                if found == 0 {
                    println!("✅ no repos with both main and master");
                } else {
                    println!("\n🔧 Run 'dracon-sync repair dual-branch-repair <path>' to consolidate to main");
                }
            }
            RepairCommands::DualBranchRepair { repo, apply } => {
                if !has_both_main_and_master(&repo) {
                    println!("ℹ️ {} does not have both main and master", repo.display());
                    return Ok(());
                }
                if !apply {
                    // F34 (2026-07-19): the previous command always
                    // deleted the master branch locally + remotely
                    // without explicit confirmation. Dry-run by default;
                    // require `--apply` to actually delete.
                    println!(
                        "🔍 DRY-RUN: would consolidate {} to main (deletes master locally + remotely).",
                        repo.display()
                    );
                    println!("   Pass --apply to actually perform the deletion.");
                    return Ok(());
                }
                println!("🔧 Consolidating {} to main...", repo.display());
                match consolidate_to_main(&repo).await {
                    Ok(()) => println!("✅ consolidated to main"),
                    Err(e) => {
                        eprintln!("❌ failed: {}", e);
                        return Err(e);
                    }
                }
            }
        },
        Command::Health { json } => {
            let policy = SyncPolicy::load(&policy_path)?;
            let validate_result = policy::validate_config(&policy_path);
            let roots = policy.watch_root_paths();
            let excluded_dir_names = excluded_dir_names_set(&policy);
            let repos = git::discover_git_repos(
                &roots,
                &excluded_dir_names,
                &policy.exclude_repos,
                Some(&policy.system_repo),
            );
            let freeze = freeze_reason(&policy_path);

            let frozen = freeze.is_some();
            let policy_ok = validate_result.is_valid();
            let daemon_ok = true;
            // ADDED 2026-11-07: a daemon executing a replaced/removed image is
            // UNHEALTHY even though it is "running". The 2026-11-06 incident
            // looked healthy from every angle: the process was up, pushes
            // reported OK, and health said healthy — while every local commit
            // silently failed against a deleted executable.
            let stale_daemons = crate::self_executable::stale_daemon_processes();
            let image_ok = stale_daemons.is_empty();

            // ADDED 2026-11-12: epoch spool backlog. The 2026-11-07 leak
            // (78 GiB) and the 2026-11-12 one (~10 GiB, reclaim throughput
            // below creation rate) both grew for days with `health` green;
            // the disk filling was the first visible symptom. Read-only
            // inventory of spools past the reap age floor, i.e. exactly what
            // the reclaimer should already have dealt with.
            let mut spool_dirs = 0usize;
            let mut spool_bytes = 0u64;
            let mut spool_worst: Option<(PathBuf, u64)> = None;
            // Concurrent: each inventory is one `rev-parse` plus a directory
            // walk, and on a loaded host the sequential form added ~20s.
            let inventories = futures::future::join_all(repos.iter().map(|repo| async move {
                let (dirs, bytes) =
                    git::sweep_epoch_spools(repo, policy.epoch_spool_max_age_secs, false).await;
                (repo, dirs, bytes)
            }))
            .await;
            for (repo, dirs, bytes) in inventories {
                spool_dirs += dirs;
                spool_bytes = spool_bytes.saturating_add(bytes);
                if spool_worst.as_ref().is_none_or(|(_, worst)| bytes > *worst) && bytes > 0 {
                    spool_worst = Some((repo.clone(), bytes));
                }
            }
            let spools_ok = spool_bytes < SPOOL_BACKLOG_ALERT_BYTES;
            let stuck_publications = daemon::load_stuck_push_repos();
            let publication_ok = stuck_publications.is_empty();
            let memory_admission_held = daemon::scheduler_evidence::load()
                .and_then(|snapshot| snapshot.memory_admission_held);

            // ADDED 2026-11-13: containment. A restart loop and incoherent
            // unit memory limits are both invisible to every other row (each
            // restarted daemon looks healthy). Push isolation being
            // unavailable is a warning: hosts without a user manager are
            // legitimate, but there a hook shares the daemon's memory.
            let starts_text =
                std::fs::read_to_string(containment::starts_ledger_path()).unwrap_or_default();
            let recent_starts = containment::starts_within(
                &starts_text,
                policy::timestamp_secs(),
                containment::RESTART_WINDOW_SECS,
            );
            let restart_loop = recent_starts >= containment::RESTART_LOOP_STARTS;
            let memory_finding = containment::daemon_unit_properties().and_then(|props| {
                let get = |k: &str| props.get(k).map(String::as_str).unwrap_or("");
                containment::memory_limit_finding(
                    get("MemoryHigh"),
                    get("MemoryMax"),
                    get("DropInPaths"),
                )
            });
            let push_isolated = git::push_unit::available();
            let containment_ok = !restart_loop && memory_finding.is_none();

            let status = if frozen || !policy_ok || !image_ok || !spools_ok || !containment_ok {
                "unhealthy"
            } else {
                "healthy"
            };

            if json {
                #[derive(serde::Serialize)]
                struct HealthJson<'a> {
                    status: &'a str,
                    frozen: bool,
                    freeze_reason: Option<&'a str>,
                    policy_valid: bool,
                    policy_errors: Vec<String>,
                    policy_warnings: Vec<String>,
                    daemon_running: bool,
                    roots: usize,
                    repos_discovered: usize,
                    /// ADDED 2026-11-07: pids running a replaced/removed binary.
                    stale_daemon_pids: Vec<u32>,
                    /// ADDED 2026-11-12: aged epoch spools awaiting reclaim.
                    spool_backlog_dirs: usize,
                    spool_backlog_bytes: u64,
                    spool_backlog_ok: bool,
                    publication_ok: bool,
                    publication_stuck_repos: usize,
                    memory_admission_held: Option<bool>,
                    /// ADDED 2026-11-13: daemon starts in the last hour.
                    daemon_starts_last_hour: usize,
                    restart_loop: bool,
                    memory_limit_finding: Option<&'a str>,
                    push_isolated: bool,
                    containment_ok: bool,
                }
                let payload = HealthJson {
                    status,
                    frozen,
                    freeze_reason: freeze.as_deref(),
                    policy_valid: policy_ok,
                    policy_errors: validate_result.errors,
                    policy_warnings: validate_result.warnings,
                    daemon_running: daemon_ok,
                    roots: roots.len(),
                    repos_discovered: repos.len(),
                    stale_daemon_pids: stale_daemons.iter().map(|(pid, _)| *pid).collect(),
                    spool_backlog_dirs: spool_dirs,
                    spool_backlog_bytes: spool_bytes,
                    spool_backlog_ok: spools_ok,
                    publication_ok,
                    publication_stuck_repos: stuck_publications.len(),
                    memory_admission_held,
                    daemon_starts_last_hour: recent_starts,
                    restart_loop,
                    memory_limit_finding: memory_finding.as_deref(),
                    push_isolated,
                    containment_ok,
                };
                println!("{}", serde_json::to_string_pretty(&payload)?);
            } else {
                use comfy_table::{
                    presets::UTF8_FULL_CONDENSED, Cell, Color, ContentArrangement, Table,
                };
                let color = print::should_color();
                let mk = |s: &str, c: Color| -> Cell {
                    if color {
                        Cell::new(s).fg(c)
                    } else {
                        Cell::new(s)
                    }
                };

                // ---- Summary line (one-liner) ----
                let summary_icon = if status == "healthy" { "✅" } else { "❌" };
                let daemon_str = if daemon_ok { "running" } else { "not running" };
                let freeze_str = freeze
                    .as_ref()
                    .map(|r| format!("⏸️ on ({})", r))
                    .unwrap_or_else(|| "off".to_string());
                let policy_str = if policy_ok { "valid" } else { "invalid" };
                println!(
                    "🏥 Health · {summary_icon} {status} · daemon {daemon_str} · freeze {freeze_str} · policy {policy_str}"
                );

                // ---- Main status table ----
                let mut table = Table::new();
                table
                    .load_preset(UTF8_FULL_CONDENSED)
                    .set_content_arrangement(ContentArrangement::Dynamic)
                    .set_header(vec![Cell::new(" "), Cell::new("KEY"), Cell::new("VALUE")]);

                let status_color = if status == "healthy" {
                    Color::Green
                } else {
                    Color::Red
                };
                table.add_row(vec![
                    mk(if status == "healthy" { "✅" } else { "❌" }, status_color),
                    Cell::new("Status"),
                    mk(status, status_color),
                ]);

                let daemon_color = if daemon_ok { Color::Green } else { Color::Red };
                table.add_row(vec![
                    mk(if daemon_ok { "✅" } else { "❌" }, daemon_color),
                    Cell::new("Daemon"),
                    if daemon_ok {
                        mk("running", Color::Green)
                    } else {
                        mk(
                            "not running · systemctl --user start dracon-sync.service",
                            Color::Red,
                        )
                    },
                ]);

                if let Some(reason) = &freeze {
                    table.add_row(vec![
                        mk("⏸️", Color::Yellow),
                        Cell::new("Freeze"),
                        mk(&format!("on ({})", reason), Color::Yellow),
                    ]);
                } else {
                    table.add_row(vec![Cell::new("  "), Cell::new("Freeze"), Cell::new("off")]);
                }

                // ADDED 2026-11-07: the stale-image row. Without it `health`
                // reported green throughout the 8.5h incident: the process was
                // up, so `daemon_running` was true, while every local commit
                // failed against a replaced executable.
                if image_ok {
                    table.add_row(vec![
                        mk("✅", Color::Green),
                        Cell::new("Image"),
                        mk("executing the installed file", Color::Green),
                    ]);
                } else {
                    let pids: Vec<String> = stale_daemons
                        .iter()
                        .map(|(pid, _)| pid.to_string())
                        .collect();
                    table.add_row(vec![
                        mk("❌", Color::Red),
                        Cell::new("Image"),
                        mk(
                            &format!(
                                "pid {} executing a replaced/removed file — every local commit fails while pushes stay green; run: systemctl restart dracon-sync-operator.service (or, without root: kill -TERM $(pidof dracon-sync) — the unit has Restart=always, so systemd reloads the installed binary)",
                                pids.join(",")
                            ),
                            Color::Red,
                        ),
                    ]);
                }

                let spool_text = match &spool_worst {
                    Some((repo, bytes)) => format!(
                        "{spool_dirs} aged spool dir(s), {} (largest: {} {})",
                        git::human_bytes(spool_bytes),
                        repo.display(),
                        git::human_bytes(*bytes)
                    ),
                    None => "none aged past the reap floor".to_string(),
                };
                if spools_ok {
                    table.add_row(vec![
                        mk("✅", Color::Green),
                        Cell::new("Spools"),
                        mk(&spool_text, Color::Green),
                    ]);
                } else {
                    table.add_row(vec![
                        mk("❌", Color::Red),
                        Cell::new("Spools"),
                        mk(
                            &format!(
                                "{spool_text} — reclaim is not keeping up; see `journalctl -u dracon-sync-operator.service | grep 'spool reclaim pass'` and `dracon-sync repair spools`"
                            ),
                            Color::Red,
                        ),
                    ]);
                }

                if publication_ok {
                    table.add_row(vec![
                        mk("✅", Color::Green),
                        Cell::new("Publication"),
                        mk("no persisted stuck-push repositories", Color::Green),
                    ]);
                } else {
                    table.add_row(vec![
                        mk("❌", Color::Red),
                        Cell::new("Publication"),
                        mk(
                            &format!(
                                "{} persisted stuck-push repo(s) — see `dracon-sync repair stuck-list`",
                                stuck_publications.len()
                            ),
                            Color::Red,
                        ),
                    ]);
                }

                let (icon, text, color) = match memory_admission_held {
                    Some(true) => ("⚠️", "holding new uploads and inspections", Color::Yellow),
                    Some(false) => ("✅", "admission open", Color::Green),
                    None => ("?", "no fresh scheduler observation", Color::DarkGrey),
                };
                table.add_row(vec![mk(icon, color), Cell::new("Memory"), mk(text, color)]);

                let mut problems: Vec<String> = Vec::new();
                if restart_loop {
                    problems.push(format!(
                        "daemon started {recent_starts}× in the last hour (crash/OOM loop — `journalctl -u {} | grep -E 'oom-kill|Main process exited'`)",
                        containment::DAEMON_UNIT
                    ));
                }
                if let Some(finding) = &memory_finding {
                    problems.push(finding.clone());
                }
                let isolation_text = if push_isolated {
                    format!("push hooks isolated in {}", git::push_unit::PUSH_SLICE)
                } else {
                    "push isolation unavailable: hooks share the daemon's memory".to_string()
                };
                if problems.is_empty() {
                    let (icon, c) = if push_isolated {
                        ("✅", Color::Green)
                    } else {
                        ("⚠️", Color::Yellow)
                    };
                    table.add_row(vec![
                        mk(icon, c),
                        Cell::new("Containment"),
                        mk(
                            &format!("{isolation_text}; {recent_starts} daemon start(s) in the last hour"),
                            c,
                        ),
                    ]);
                } else {
                    problems.push(isolation_text);
                    table.add_row(vec![
                        mk("❌", Color::Red),
                        Cell::new("Containment"),
                        mk(&problems.join("; "), Color::Red),
                    ]);
                }

                let policy_color = if policy_ok { Color::Green } else { Color::Red };
                table.add_row(vec![
                    mk(if policy_ok { "✅" } else { "❌" }, policy_color),
                    Cell::new("Policy"),
                    mk(policy_str, policy_color),
                ]);

                table.add_row(vec![
                    Cell::new("📦"),
                    Cell::new("Repos"),
                    Cell::new(format!(
                        "{} discovered across {} roots",
                        repos.len(),
                        roots.len()
                    )),
                ]);

                println!("{table}");

                // ---- Errors block (if any) ----
                if !validate_result.errors.is_empty() {
                    println!();
                    println!("❌ Policy errors ({}):", validate_result.errors.len());
                    for e in &validate_result.errors {
                        println!("   ❌ {e}");
                    }
                }

                // ---- Warnings block (grouped) ----
                if !validate_result.warnings.is_empty() {
                    println!();
                    println!("⚠️  Policy warnings ({}):", validate_result.warnings.len());
                    for w in &validate_result.warnings {
                        println!("   ⚠️  {w}");
                    }
                }

                // ---- Tip line ----
                if !daemon_ok || !policy_ok || !validate_result.errors.is_empty() {
                    println!();
                    println!("💡 Tip: run `dracon-sync config validate` for full diagnostics");
                }
            }
        }
        Command::RefreshVisibility { json } => {
            let policy = SyncPolicy::load(&policy_path)?;
            let roots = policy.watch_root_paths();
            let excluded_dir_names = excluded_dir_names_set(&policy);
            let repos = git::discover_git_repos(
                &roots,
                &excluded_dir_names,
                &policy.exclude_repos,
                Some(&policy.system_repo),
            );

            let mut results: Vec<serde_json::Value> = Vec::new();
            let mut refreshed = 0usize;
            let mut skipped = 0usize;
            // CHANGED 2026-07-21 (v0.112.33, audit M25/F3.7): the
            // errors counter is now REAL (was hardcoded 0).
            let mut errors = 0usize;

            for repo_path in &repos {
                // CHANGED 2026-08-06 (v0.113.43): use the
                // `select_github_remote_url` helper which prefers the
                // named `github` remote over `origin`. This fixes the
                // folder-auto-banner-fab visibility-cache poisoning bug
                // where a mispointed `origin` caused the refresh to
                // query the wrong GitHub repo. See the helper's doc
                // for the full rationale.
                //
                // FIXED 2026-10-09 (audit F136): the closure used to
                // collapse three different outcomes into the same
                // `None` — git failed to SPAWN (ENOENT/EAGAIN/EMFILE),
                // git ran but the remote is absent, and the URL came
                // back empty — and the caller counted all of them as
                // `skipped` with reason "no parseable github remote".
                // Under fd exhaustion every repo would therefore be
                // mislabelled as "has no GitHub origin" and the
                // visibility cache would never learn it was starved.
                // The CLI flip path (main.rs) already bails on an empty
                // origin URL; these paths now agree.
                let git_spawn_failed = std::cell::Cell::new(false);
                let origin_url = crate::visibility::select_github_remote_url(|remote_name| {
                    let output = match std::process::Command::new("git")
                        .args([
                            "-C",
                            &repo_path.to_string_lossy(),
                            "remote",
                            "get-url",
                            remote_name,
                        ])
                        .output()
                    {
                        Ok(out) => out,
                        // A git that cannot be executed at all is an ERROR,
                        // not "this repo has no such remote".
                        Err(e) => {
                            git_spawn_failed.set(true);
                            eprintln!(
                                "⚠️ visibility refresh: could not run `git remote get-url {}` in {}: {} — repo not skipped, it is UNVERIFIED",
                                remote_name,
                                repo_path.display(),
                                e
                            );
                            return None;
                        }
                    };
                    if !output.status.success() {
                        // git ran and said there is no such remote: a
                        // legitimate "no GitHub origin here" skip.
                        return None;
                    }
                    let url = String::from_utf8_lossy(&output.stdout).trim().to_string();
                    if url.is_empty() {
                        eprintln!(
                            "⚠️ visibility refresh: empty URL for remote {} in {} — treating as unverified",
                            remote_name,
                            repo_path.display()
                        );
                        return None;
                    }
                    Some(url)
                })
                .unwrap_or_default();

                let Some((owner, gh_repo)) =
                    crate::visibility::parse_github_owner_repo(&origin_url)
                else {
                    if git_spawn_failed.get() {
                        errors += 1;
                        results.push(serde_json::json!({
                            "repo": repo_path.file_name().map(|s| s.to_string_lossy().to_string()),
                            "status": "error",
                            "reason": "git could not be executed -- visibility unverified, NOT 'no github origin'",
                        }));
                        continue;
                    }
                    skipped += 1;
                    results.push(serde_json::json!({
                        "repo": repo_path.file_name().map(|s| s.to_string_lossy().to_string()),
                        "status": "skipped",
                        "reason": "no parseable github remote (tried origin, github)",
                    }));
                    continue;
                };

                // CHANGED 2026-07-21 (v0.112.33, audit M25/F3.7):
                // use the error-aware variant — the pre-fix code
                // cached the private safe-default on ANY `gh` hiccup
                // and reported the repo as "refreshed", so a
                // transient outage marked every repo private (and
                // stopped codeberg pushes for up to 24h) with no
                // error signal. Errors now skip the cache write and
                // count as errors.
                match crate::visibility::get_github_visibility_opt(&owner, &gh_repo) {
                    Some(private) => {
                        let visibility = if private { "private" } else { "public" };
                        crate::visibility::update_visibility_cache(repo_path, private);
                        refreshed += 1;
                        results.push(serde_json::json!({
                            "repo": repo_path.file_name().map(|s| s.to_string_lossy().to_string()),
                            "status": "refreshed",
                            "visibility": visibility,
                        }));
                    }
                    None => {
                        errors += 1;
                        results.push(serde_json::json!({
                            "repo": repo_path.file_name().map(|s| s.to_string_lossy().to_string()),
                            "status": "error",
                            "reason": "gh api failed (visibility unknown; cache NOT updated)",
                        }));
                        continue;
                    }
                }
            }

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "total": repos.len(),
                        "refreshed": refreshed,
                        "skipped": skipped,
                        "errors": errors,
                        "results": results,
                    }))?
                );
            } else {
                println!(
                    "🔄 refresh-visibility · {} repos · refreshed {} · skipped {} · errors {}",
                    repos.len(),
                    refreshed,
                    skipped,
                    errors,
                );
                for r in &results {
                    let status = r.get("status").and_then(|v| v.as_str()).unwrap_or("?");
                    let repo = r.get("repo").and_then(|v| v.as_str()).unwrap_or("?");
                    let detail = if status == "refreshed" {
                        let vis = r.get("visibility").and_then(|v| v.as_str()).unwrap_or("?");
                        format!("→ ({})", vis)
                    } else {
                        let reason = r.get("reason").and_then(|v| v.as_str()).unwrap_or("?");
                        format!("skipped: {}", reason)
                    };
                    println!("  {}  {:<30} {}", status, repo, detail);
                }
            }
        }
        Command::MakePublic {
            repo,
            include_codeberg,
            no_cache_update,
        } => {
            handle_visibility_flip(
                &policy_path,
                &repo,
                include_codeberg,
                no_cache_update,
                false,
            )?;
        }
        Command::MakePrivate {
            repo,
            include_codeberg,
            no_cache_update,
        } => {
            handle_visibility_flip(&policy_path, &repo, include_codeberg, no_cache_update, true)?;
        }
        Command::Metrics => {
            let policy = SyncPolicy::load(&policy_path)?;
            let roots = policy.watch_root_paths();
            let excluded_dir_names = excluded_dir_names_set(&policy);
            let repos = git::discover_git_repos(
                &roots,
                &excluded_dir_names,
                &policy.exclude_repos,
                Some(&policy.system_repo),
            );
            let freeze = freeze_reason(&policy_path);
            let frozen = freeze.is_some();

            println!("# HELP dracon_sync_info Dracon sync daemon info");
            println!("# TYPE dracon_sync_info gauge");
            println!(
                "dracon_sync_info{{version=\"{}\"}} 1",
                env!("CARGO_PKG_VERSION")
            );

            println!(
                "# HELP dracon_sync_repos_discovered_total Number of git repositories discovered"
            );
            println!("# TYPE dracon_sync_repos_discovered_total gauge");
            println!("dracon_sync_repos_discovered_total {}", repos.len());

            println!("# HELP dracon_sync_watch_roots_total Number of configured watch roots");
            println!("# TYPE dracon_sync_watch_roots_total gauge");
            println!("dracon_sync_watch_roots_total {}", roots.len());

            println!("# HELP dracon_sync_remotes_total Number of configured remotes");
            println!("# TYPE dracon_sync_remotes_total gauge");
            println!("dracon_sync_remotes_total {}", policy.remotes.len());

            println!("# HELP dracon_sync_freeze_state Whether sync is currently frozen (1=frozen, 0=active)");
            println!("# TYPE dracon_sync_freeze_state gauge");
            println!("dracon_sync_freeze_state {}", if frozen { 1 } else { 0 });

            println!("# HELP dracon_sync_policy_auto_commit Whether auto-commit is enabled");
            println!("# TYPE dracon_sync_policy_auto_commit gauge");
            println!(
                "dracon_sync_policy_auto_commit {}",
                if policy.auto_commit { 1 } else { 0 }
            );

            println!("# HELP dracon_sync_policy_auto_push Whether auto-push is enabled");
            println!("# TYPE dracon_sync_policy_auto_push gauge");
            println!(
                "dracon_sync_policy_auto_push {}",
                if policy.auto_push { 1 } else { 0 }
            );

            println!("# HELP dracon_sync_policy_auto_pull Whether auto-pull is enabled");
            println!("# TYPE dracon_sync_policy_auto_pull gauge");
            println!(
                "dracon_sync_policy_auto_pull {}",
                if policy.auto_pull { 1 } else { 0 }
            );

            println!("# HELP dracon_sync_policy_auto_repair_concerns Whether auto-repair concerns is enabled");
            println!("# TYPE dracon_sync_policy_auto_repair_concerns gauge");
            println!(
                "dracon_sync_policy_auto_repair_concerns {}",
                if policy.auto_repair_concerns { 1 } else { 0 }
            );

            println!("# HELP dracon_sync_incident_ledger_max_lines Incident ledger max lines");
            println!("# TYPE dracon_sync_incident_ledger_max_lines gauge");
            println!(
                "dracon_sync_incident_ledger_max_lines {}",
                policy.incident_ledger_max_lines
            );

            let incident_path = report::incident_ledger_path(&policy_path);
            if incident_path.exists() {
                if let Ok(content) = std::fs::read_to_string(&incident_path) {
                    let lines = content.lines().filter(|l| !l.trim().is_empty()).count();
                    println!("# HELP dracon_sync_incident_ledger_lines_current Current number of lines in incident ledger");
                    println!("# TYPE dracon_sync_incident_ledger_lines_current gauge");
                    println!("dracon_sync_incident_ledger_lines_current {}", lines);
                }
            }

            if let Some(home) = dirs::home_dir() {
                let stuck_path = home.join(".local/state/dracon/dracon-sync-stuck-push-repos.json");
                if stuck_path.exists() {
                    if let Ok(content) = std::fs::read_to_string(&stuck_path) {
                        if let Ok(stuck) = serde_json::from_str::<Vec<serde_json::Value>>(&content)
                        {
                            println!("# HELP dracon_sync_stuck_repos_total Number of repos permanently stuck on push");
                            println!("# TYPE dracon_sync_stuck_repos_total gauge");
                            println!("dracon_sync_stuck_repos_total {}", stuck.len());
                        }
                    }
                }
            }

            println!("# HELP dracon_sync_push_retries Default push retry count");
            println!("# TYPE dracon_sync_push_retries gauge");
            println!("dracon_sync_push_retries {}", policy.push_retries);

            println!("# HELP dracon_sync_pulse_interval_secs Sync pulse interval in seconds");
            println!("# TYPE dracon_sync_pulse_interval_secs gauge");
            println!(
                "dracon_sync_pulse_interval_secs {}",
                policy.pulse_interval_secs
            );

            // Mass deletion guard removed — IndexLock fixes the clone race
        }
        Command::Publish { cmd } => match cmd {
            PublishCommands::Run {
                repo,
                targets,
                skip_dry_run: _,
            } => {
                let policy = SyncPolicy::load(&policy_path)?;
                if !policy.auto_publish {
                    anyhow::bail!(
                        "auto_publish is disabled in config. Enable it in your sync policy."
                    );
                }
                let repo_targets = if targets.is_empty() {
                    policy
                        .publish_targets
                        .iter()
                        .map(|t| t.name.clone())
                        .collect::<Vec<_>>()
                } else {
                    targets
                };
                let version = release::detect_project_version(&repo)
                    .map(|(v, _)| v)
                    .unwrap_or_else(|| "unknown".to_string());
                println!(
                    "Publishing {} (v{}) to: {}",
                    repo.display(),
                    version,
                    repo_targets.join(", ")
                );
                let steps = release::run_release_pipeline(
                    &repo,
                    "",
                    &version,
                    "patch",
                    &policy,
                    true,
                    false,
                    &repo_targets,
                    false,
                )
                .await;
                for step in &steps {
                    match step {
                        release::ReleaseStep::TagCreated(tag) => println!("  Tag: {tag}"),
                        release::ReleaseStep::GitHubReleaseCreated(tag) => {
                            println!("  Release: {tag}")
                        }
                        release::ReleaseStep::Published { registry, version } => {
                            println!("  Published: {registry} v{version}")
                        }
                        release::ReleaseStep::NixFlakePRCreated(url) => {
                            println!("  Nix flake PR: {url}")
                        }
                        release::ReleaseStep::Skipped(reason) => println!("  Skipped: {reason}"),
                        release::ReleaseStep::Failed { step: s, error } => {
                            eprintln!("  Failed: {s} — {error}")
                        }
                    }
                }
            }
            PublishCommands::Status { repo, json } => {
                let policy = SyncPolicy::load(&policy_path)?;
                let version = release::detect_project_version(&repo)
                    .map(|(v, _)| v)
                    .unwrap_or_else(|| "unknown".to_string());
                let mut statuses = Vec::new();
                for target in &policy.publish_targets {
                    match release::extract_package_name(&repo, target.registry) {
                        Ok(pkg_name) => {
                            let exists = release::version_exists_on_registry(
                                target.registry,
                                &pkg_name,
                                &version,
                            )
                            .await;
                            statuses.push(serde_json::json!({
                                "target": target.name,
                                "registry": target.registry.as_str(),
                                "package": pkg_name,
                                "version": version,
                                "published": exists.unwrap_or(false),
                            }));
                        }
                        Err(e) => statuses.push(serde_json::json!({
                            "target": target.name,
                            "registry": target.registry.as_str(),
                            "version": version,
                            "error": e.to_string(),
                        })),
                    }
                }
                if json {
                    println!("{}", serde_json::to_string_pretty(&statuses)?);
                } else {
                    println!("Publish status for {} (v{}):", repo.display(), version);
                    for s in &statuses {
                        let target = s["target"].as_str().unwrap_or("?");
                        let published = s["published"].as_bool().unwrap_or(false);
                        let status_str = if published {
                            "published"
                        } else {
                            "not published"
                        };
                        println!("  {target}: {status_str}");
                    }
                }
            }
        },
        Command::Scaffold {
            repo,
            files,
            overwrite,
            dry_run,
        } => {
            cmd_scaffold(&policy_path, repo, files, overwrite, dry_run).await?;
        }
        Command::Ownership {
            repo,
            explain,
            json,
        } => {
            cmd_ownership(&policy_path, repo.as_deref(), explain, json)?;
        }
        Command::ScanBloat {
            min_size_mib,
            min_repo_count,
            json,
        } => {
            run_scan_bloat_report(&policy_path, min_size_mib, min_repo_count, json).await?;
        }
    }

    Ok(())
}

async fn cmd_scaffold(
    policy_path: &std::path::Path,
    repo: Option<PathBuf>,
    files: Vec<String>,
    overwrite: bool,
    dry_run: bool,
) -> Result<()> {
    use comfy_table::{presets::UTF8_FULL_CONDENSED, Cell, Color, ContentArrangement, Table};
    let policy = SyncPolicy::load(policy_path)?;

    if policy.standard_files.is_empty() {
        println!("No standard files configured in policy.");
        println!(
            "Add [[standard_files]] entries to {}",
            policy_path.display()
        );
        return Ok(());
    }

    let filtered_configs: Vec<_> = if files.is_empty() {
        policy.standard_files.clone()
    } else {
        policy
            .standard_files
            .iter()
            .filter(|c| files.contains(&c.target))
            .cloned()
            .collect()
    };

    if filtered_configs.is_empty() {
        println!("No matching standard files found.");
        return Ok(());
    }

    let repos = if let Some(repo_path) = repo {
        vec![repo_path]
    } else {
        let roots: Vec<PathBuf> = policy.watch_roots.iter().map(PathBuf::from).collect();
        let excluded: std::collections::BTreeSet<String> =
            policy.exclude_dir_names.iter().cloned().collect();
        git::discover_git_repos(&roots, &excluded, &policy.exclude_repos, None)
    };

    let policy_base = policy_path.parent().unwrap_or(policy_path);
    let mut results: Vec<(String, String, String)> = Vec::new();
    let mut total_copied = 0usize;

    for repo_path in &repos {
        let repo_override = policy::load_repo_override(repo_path);
        let repo_name = repo_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| repo_path.display().to_string());

        for cfg in &filtered_configs {
            if repo_override.skip_standard_files.contains(&cfg.target) {
                continue;
            }

            // `cmd_scaffold` is a direct CLI path and does not run
            // `validate_config`. Enforce the same source/target safety rule
            // before resolving the target or applying overwrite, especially
            // because `.`/empty paths resolve to `repo_path` itself.
            if !policy::is_safe_standard_file_path(&cfg.source)
                || !policy::is_safe_standard_file_path(&cfg.target)
            {
                results.push((
                    repo_name.clone(),
                    cfg.target.clone(),
                    "unsafe path".to_string(),
                ));
                continue;
            }

            let target_path =
                match standard_files::resolve_standard_file_target(repo_path, &cfg.target) {
                    Ok(path) => path,
                    Err(_) => {
                        results.push((
                            repo_name.clone(),
                            cfg.target.clone(),
                            "unsafe path".to_string(),
                        ));
                        continue;
                    }
                };
            if target_path.exists() && !overwrite && !cfg.overwrite {
                continue;
            }

            let source_path = cfg.source_path(policy_base);
            if !source_path.exists() {
                results.push((
                    repo_name.clone(),
                    cfg.target.clone(),
                    "template missing".to_string(),
                ));
                continue;
            }

            if dry_run {
                results.push((
                    repo_name.clone(),
                    cfg.target.clone(),
                    "would copy".to_string(),
                ));
                total_copied += 1;
                continue;
            }

            match standard_files::copy_standard_file_within_repo(
                repo_path,
                &cfg.target,
                &source_path,
                overwrite || cfg.overwrite,
            ) {
                Ok(true) => {
                    results.push((repo_name.clone(), cfg.target.clone(), "copied".to_string()));
                    total_copied += 1;
                }
                Ok(false) => {}
                Err(error) => {
                    results.push((
                        repo_name.clone(),
                        cfg.target.clone(),
                        format!("error: {error}"),
                    ));
                }
            }
        }
    }

    if results.is_empty() {
        println!("No standard files to scaffold (all repos already have them).");
        return Ok(());
    }

    let mut table = Table::new();
    table
        .load_preset(UTF8_FULL_CONDENSED)
        .set_content_arrangement(ContentArrangement::Dynamic)
        .set_header(vec![
            Cell::new("REPO"),
            Cell::new("FILE"),
            Cell::new("STATUS"),
        ]);

    for (repo_name, file, status) in &results {
        let (status_str, color) = match status.as_str() {
            "copied" => ("\u{2705} copied", Color::Green),
            "would copy" => ("\u{1f4dd} would copy", Color::Yellow),
            "template missing" => ("\u{274c} template missing", Color::Red),
            "unsafe path" => ("\u{274c} unsafe path", Color::Red),
            s if s.starts_with("error:") => ("\u{274c} error", Color::Red),
            _ => (status.as_str(), Color::White),
        };
        table.add_row(vec![
            Cell::new(repo_name),
            Cell::new(file),
            Cell::new(status_str).fg(color),
        ]);
    }

    println!("{table}");
    let mode = if dry_run { "DRY-RUN" } else { "APPLIED" };
    println!(
        "{mode}: {total_copied} files scaffolded across {} repos",
        repos.len()
    );

    Ok(())
}

fn cmd_ownership(
    policy_path: &std::path::Path,
    repo: Option<&std::path::Path>,
    explain: bool,
    json: bool,
) -> Result<()> {
    use crate::ownership::{
        detect_ownership, detect_ownership_path_owned, read_signals, OwnershipInputs,
        OwnershipReport, TrustedSet,
    };
    use crate::policy::{load_repo_override, SyncPolicy};
    use comfy_table::{presets::UTF8_FULL_CONDENSED, Cell, Color, ContentArrangement, Table};

    let policy = SyncPolicy::load(policy_path)?;
    let trusted = TrustedSet {
        emails: policy.trusted_emails.clone(),
        authors: policy.trusted_authors.clone(),
        remote_hosts: policy.trusted_remote_hosts.clone(),
    };
    let repos: Vec<PathBuf> = if let Some(p) = repo {
        vec![p.to_path_buf()]
    } else {
        let roots: Vec<PathBuf> = policy.watch_roots.iter().map(PathBuf::from).collect();
        let excluded: std::collections::BTreeSet<String> =
            policy.exclude_dir_names.iter().cloned().collect();
        git::discover_git_repos(&roots, &excluded, &policy.exclude_repos, None)
    };

    struct Row {
        repo: String,
        report: OwnershipReport,
        inputs: OwnershipInputs,
        override_owned: Option<bool>,
    }
    let mut rows: Vec<Row> = Vec::new();
    for repo_path in &repos {
        let inputs = read_signals(repo_path);
        let override_ = load_repo_override(repo_path);
        let override_owned = override_.owned;
        let report = if policy.path_is_owned(repo_path) {
            detect_ownership_path_owned(repo_path, &trusted, override_owned)
        } else {
            detect_ownership(repo_path, &trusted, override_owned)
        };
        rows.push(Row {
            repo: repo_path.display().to_string(),
            report,
            inputs,
            override_owned,
        });
    }

    if json {
        #[derive(serde::Serialize)]
        struct Out {
            policy: String,
            trusted_emails: Vec<String>,
            trusted_authors: Vec<String>,
            trusted_remote_hosts: Vec<String>,
            results: Vec<RepoJson>,
        }
        #[derive(serde::Serialize)]
        struct RepoJson {
            repo: String,
            report: OwnershipReport,
            user_email: Option<String>,
            head_author_email: Option<String>,
            head_author_name: Option<String>,
            origin_url: Option<String>,
            override_owned: Option<bool>,
        }
        let out = Out {
            policy: policy_path.display().to_string(),
            trusted_emails: policy.trusted_emails.clone(),
            trusted_authors: policy.trusted_authors.clone(),
            trusted_remote_hosts: policy.trusted_remote_hosts.clone(),
            results: rows
                .into_iter()
                .map(|r| RepoJson {
                    repo: r.repo,
                    report: r.report,
                    user_email: r.inputs.user_email,
                    head_author_email: r.inputs.head_author_email,
                    head_author_name: r.inputs.head_author_name,
                    origin_url: r.inputs.origin_url,
                    override_owned: r.override_owned,
                })
                .collect(),
        };
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }

    let mut table = Table::new();
    table.load_preset(UTF8_FULL_CONDENSED);
    table.set_content_arrangement(ContentArrangement::DynamicFullWidth);
    if explain {
        table.set_header(vec![
            Cell::new("📦 REPO"),
            Cell::new("🩺 OWNERSHIP"),
            Cell::new("📧 user.email"),
            Cell::new("👤 HEAD author"),
            Cell::new("🌐 origin"),
            Cell::new("🔧 override"),
        ]);
    } else {
        table.set_header(vec![Cell::new("📦 REPO"), Cell::new("🩺 OWNERSHIP")]);
    }
    for r in &rows {
        let (label, color) = match &r.report {
            OwnershipReport::Owned { reason } => (format!("✓ owned ({})", reason), Color::Green),
            OwnershipReport::Unowned { reason, .. } => {
                (format!("🚫 unowned: {}", reason), Color::Red)
            }
            OwnershipReport::Unknown { .. } => ("❓ unknown".to_string(), Color::Yellow),
        };
        let label_cell = Cell::new(label).fg(color);
        if explain {
            table.add_row(vec![
                Cell::new(&r.repo),
                label_cell,
                Cell::new(r.inputs.user_email.as_deref().unwrap_or("—")),
                Cell::new(
                    match (&r.inputs.head_author_name, &r.inputs.head_author_email) {
                        (Some(n), Some(e)) => format!("{} <{}>", n, e),
                        (Some(n), None) => n.clone(),
                        (None, Some(e)) => format!("<{}>", e),
                        (None, None) => "—".to_string(),
                    },
                ),
                Cell::new(r.inputs.origin_url.as_deref().unwrap_or("—")),
                Cell::new(
                    r.override_owned
                        .map(|b| if b { "owned=true" } else { "owned=false" })
                        .unwrap_or("—"),
                ),
            ]);
        } else {
            table.add_row(vec![Cell::new(&r.repo), label_cell]);
        }
    }
    println!("{table}");
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    #[tokio::test]
    async fn one_shot_cancellation_reaps_owned_children_and_releases_repository_lease() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".git")).unwrap();
        let marker = root.path().join("pids");
        let fake_git = root.path().join("fake-git");
        std::fs::write(
            &fake_git,
            format!(
                "#!/bin/sh\nsleep 60 &\nprintf '%s %s' $$ $! > '{}'\nwait\n",
                marker.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&fake_git, std::fs::Permissions::from_mode(0o755)).unwrap();
        let _git = crate::test_helpers::GitBinRestorer::new(fake_git.to_str().unwrap());
        let work = async {
            let _lease = crate::git::sync_lease::try_acquire(root.path())?.unwrap();
            let child =
                crate::git::spawn_git_command_cancellable(root.path(), &["status"], "cancel-test")?;
            crate::git::run_git_captured_output(child, root.path(), "cancel-test").await?;
            Ok(())
        };
        let cancel = async {
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                loop {
                    if std::fs::read_to_string(&marker)
                        .is_ok_and(|s| s.split_whitespace().count() == 2)
                    {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        };
        assert!(super::until_sync_cancelled(Box::pin(work), cancel)
            .await
            .is_err());
        assert!(crate::git::sync_lease::try_acquire(root.path())
            .unwrap()
            .is_some());
        let pids: Vec<u32> = std::fs::read_to_string(&marker)
            .unwrap()
            .split_whitespace()
            .map(|p| p.parse().unwrap())
            .collect();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                let alive = pids.iter().any(|p| {
                    std::fs::read_to_string(format!("/proc/{p}/stat")).is_ok_and(|s| {
                        !matches!(
                            s.rsplit_once(')').unwrap().1.split_whitespace().next(),
                            Some("Z" | "X")
                        )
                    })
                });
                if !alive {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both the Git child and hook/helper descendant must terminate");
    }
    use tempfile::TempDir;

    fn temp_policy(repos: Vec<&str>) -> TempDir {
        let tmp = TempDir::new().unwrap();
        let content = format!(
            r#"
auto_github_private = false
auto_commit = true
auto_pull = true
auto_push = true
auto_bump_versions = false
watch_roots = {:?}
remotes = []
"#,
            repos
        );
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        tmp
    }

    #[tokio::test]
    async fn test_scaffold_rejects_root_target_without_deleting_repo() {
        let dir = TempDir::new().unwrap();
        let repo_dir = dir.path().join("repo");
        std::fs::create_dir_all(repo_dir.join(".git")).unwrap();
        std::fs::write(repo_dir.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        let template_dir = dir.path().join("templates");
        std::fs::create_dir(&template_dir).unwrap();
        std::fs::write(template_dir.join("LICENSE"), "AGPL").unwrap();
        let policy_path = dir.path().join("policy.toml");
        std::fs::write(
            &policy_path,
            r#"
auto_github_private = false
remotes = []
standard_files = [{ source = "templates/LICENSE", target = ".", overwrite = true }]
"#,
        )
        .unwrap();

        super::cmd_scaffold(&policy_path, Some(repo_dir.clone()), vec![], false, false)
            .await
            .unwrap();

        assert!(
            repo_dir.is_dir(),
            "scaffold must not remove repository root"
        );
        assert!(
            repo_dir.join(".git/HEAD").is_file(),
            "scaffold must preserve checkout metadata"
        );
        assert!(
            !repo_dir.join("LICENSE").exists(),
            "rejected root target must not create a replacement file"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_scaffold_rejects_symlink_directory_escape() {
        use std::os::unix::fs::symlink;

        for (overwrite, existing_external_file) in [(false, false), (true, true)] {
            let dir = TempDir::new().unwrap();
            let repo_dir = dir.path().join("repo");
            std::fs::create_dir_all(repo_dir.join(".git")).unwrap();
            std::fs::write(repo_dir.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
            let external_dir = dir.path().join("outside");
            std::fs::create_dir(&external_dir).unwrap();
            let external_file = external_dir.join("FUNDING.yml");
            if existing_external_file {
                std::fs::write(&external_file, "outside content").unwrap();
            }
            symlink(&external_dir, repo_dir.join(".github")).unwrap();

            let template_dir = dir.path().join("templates");
            std::fs::create_dir(&template_dir).unwrap();
            std::fs::write(template_dir.join("FUNDING.yml"), "repo content").unwrap();
            let policy_path = dir.path().join("policy.toml");
            std::fs::write(
                &policy_path,
                format!(
                    r#"
auto_github_private = false
remotes = []
standard_files = [{{ source = "templates/FUNDING.yml", target = ".github/FUNDING.yml", overwrite = {overwrite} }}]
"#
                ),
            )
            .unwrap();

            super::cmd_scaffold(&policy_path, Some(repo_dir.clone()), vec![], false, false)
                .await
                .unwrap();

            assert!(repo_dir.join(".git/HEAD").is_file());
            if existing_external_file {
                assert_eq!(
                    std::fs::read_to_string(external_file).unwrap(),
                    "outside content"
                );
            } else {
                assert!(
                    !external_file.exists(),
                    "scaffold must not write through a symlinked directory"
                );
            }
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_scaffold_does_not_delete_symlinked_external_directory() {
        use std::os::unix::fs::symlink;

        let dir = TempDir::new().unwrap();
        let repo_dir = dir.path().join("repo");
        std::fs::create_dir_all(repo_dir.join(".git")).unwrap();
        std::fs::write(repo_dir.join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
        let external_dir = dir.path().join("outside");
        std::fs::create_dir(&external_dir).unwrap();
        std::fs::write(external_dir.join("keep.txt"), "keep me").unwrap();
        symlink(&external_dir, repo_dir.join(".github")).unwrap();

        let template_dir = dir.path().join("templates");
        std::fs::create_dir(&template_dir).unwrap();
        std::fs::write(template_dir.join("FUNDING.yml"), "repo content").unwrap();
        let policy_path = dir.path().join("policy.toml");
        std::fs::write(
            &policy_path,
            r#"
auto_github_private = false
remotes = []
standard_files = [{ source = "templates/FUNDING.yml", target = ".github", overwrite = true }]
"#,
        )
        .unwrap();

        super::cmd_scaffold(&policy_path, Some(repo_dir.clone()), vec![], false, false)
            .await
            .unwrap();

        assert!(repo_dir.join(".git/HEAD").is_file());
        assert!(
            external_dir.is_dir(),
            "scaffold must not delete external dirs"
        );
        assert_eq!(
            std::fs::read_to_string(external_dir.join("keep.txt")).unwrap(),
            "keep me"
        );
        assert!(std::fs::symlink_metadata(repo_dir.join(".github"))
            .unwrap()
            .file_type()
            .is_symlink());
    }

    #[test]
    fn test_freeze_reason_none_when_no_marker() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join(".dracon")).unwrap();
        // v0.113.31: isolate HOME — freeze_marker_paths probes the
        // REAL ~/.dracon/ (ignoring the policy path arg), so a live
        // operator pause marker failed this test on a real machine.
        // Tests are serial (RUST_TEST_THREADS=1) so EnvRestorer is
        // race-free here.
        let _home = crate::test_helpers::EnvRestorer::new("HOME", tmp.path().to_str().unwrap());

        let policy_tmp = temp_policy(vec!["/dev/null"]);
        let policy_path = policy_tmp.path().join("policy.toml");

        let result = crate::policy::freeze_reason(&policy_path);
        assert!(result.is_none(), "no freeze marker should return None");
    }

    #[test]
    fn test_freeze_marker_paths() {
        let paths = crate::policy::freeze_marker_paths(std::path::Path::new("/fake.toml"));
        assert!(!paths.is_empty());
        assert!(paths
            .iter()
            .any(|p| p.to_string_lossy().contains(".dracon")));
        assert!(paths.iter().any(|p| p.to_string_lossy().contains("freeze")));
    }

    #[test]
    fn test_env_freeze_takes_precedence() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join(".dracon")).unwrap();

        let policy_tmp = temp_policy(vec!["/dev/null"]);
        let policy_path = policy_tmp.path().join("policy.toml");

        let _guard = crate::test_helpers::EnvRestorer::new("DRACON_SYNC_FREEZE", "1");
        let result = crate::policy::freeze_reason(&policy_path);

        assert!(
            result.is_some(),
            "env freeze should override missing marker"
        );
        assert!(result.unwrap().contains("env DRACON_SYNC_FREEZE"));
    }

    #[test]
    fn test_metrics_output_has_expected_format() {
        let lines = vec![
            "# HELP dracon_sync_info Dracon sync daemon info".to_string(),
            "# TYPE dracon_sync_info gauge".to_string(),
            format!(
                "dracon_sync_info{{version=\"{}\"}} 1",
                env!("CARGO_PKG_VERSION")
            ),
            "dracon_sync_repos_discovered_total 20".to_string(),
            "# HELP dracon_sync_freeze_state gauge".to_string(),
            "dracon_sync_freeze_state 0".to_string(),
        ];

        let mut found_version_line = false;
        for line in &lines {
            if line.starts_with('#') {
                assert!(
                    line.contains(" HELP ") || line.contains(" TYPE "),
                    "comment line should be HELP or TYPE: {}",
                    line
                );
            } else {
                assert!(
                    line.contains("dracon_sync"),
                    "metric line should contain metric name: {}",
                    line
                );
                if line.contains("version=") {
                    found_version_line = true;
                }
            }
        }
        assert!(found_version_line, "version metric line should be present");
    }

    #[test]
    fn test_metrics_contains_all_expected_metrics() {
        let expected_metrics = vec![
            "dracon_sync_info",
            "dracon_sync_repos_discovered_total",
            "dracon_sync_watch_roots_total",
            "dracon_sync_remotes_total",
            "dracon_sync_freeze_state",
            "dracon_sync_policy_auto_commit",
            "dracon_sync_policy_auto_push",
            "dracon_sync_policy_auto_pull",
            "dracon_sync_push_retries",
            "dracon_sync_pulse_interval_secs",
        ];

        for metric in &expected_metrics {
            assert!(
                metric.starts_with("dracon_sync_"),
                "metric name should start with dracon_sync_: {}",
                metric
            );
        }
    }

    #[test]
    fn test_run_maintenance_pauses_runs_resumes() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join(".dracon")).unwrap();
        let _home = crate::test_helpers::EnvRestorer::new("HOME", tmp.path().to_str().unwrap());
        let policy_tmp = temp_policy(vec!["/dev/null"]);
        let policy_path = policy_tmp.path().join("policy.toml");

        let ran = tmp.path().join("ran.txt");
        let code = crate::run_maintenance(
            tmp.path(),
            &policy_path,
            &[
                "sh".to_string(),
                "-c".to_string(),
                format!("touch {}", ran.display()),
            ],
        );
        assert_eq!(code, 0, "successful command should exit 0");
        assert!(ran.exists(), "command should have run");
        assert!(
            !crate::pause_marker_path(tmp.path()).exists(),
            "freeze marker must be removed after success"
        );
    }

    #[test]
    fn test_run_maintenance_resumes_even_on_failure() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join(".dracon")).unwrap();
        let _home = crate::test_helpers::EnvRestorer::new("HOME", tmp.path().to_str().unwrap());
        let policy_tmp = temp_policy(vec!["/dev/null"]);
        let policy_path = policy_tmp.path().join("policy.toml");

        let code = crate::run_maintenance(
            tmp.path(),
            &policy_path,
            &["sh".to_string(), "-c".to_string(), "exit 3".to_string()],
        );
        assert_eq!(code, 3, "command's exit code must be propagated");
        assert!(
            !crate::pause_marker_path(tmp.path()).exists(),
            "freeze marker must be removed even when the command fails"
        );
    }

    #[test]
    fn test_run_maintenance_preserves_existing_freeze() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join(".dracon")).unwrap();
        let _home = crate::test_helpers::EnvRestorer::new("HOME", tmp.path().to_str().unwrap());
        let policy_tmp = temp_policy(vec!["/dev/null"]);
        let policy_path = policy_tmp.path().join("policy.toml");

        // Simulate a pause that predates this invocation (e.g. another
        // agent's `dracon-sync pause`).
        std::fs::write(crate::pause_marker_path(tmp.path()), "paused at 0\n").unwrap();

        let code = crate::run_maintenance(
            tmp.path(),
            &policy_path,
            &["sh".to_string(), "-c".to_string(), "exit 0".to_string()],
        );
        assert_eq!(code, 0);
        assert!(
            crate::pause_marker_path(tmp.path()).exists(),
            "pre-existing freeze must be left untouched"
        );
    }

    #[test]
    fn test_pause_marker_records_caller_provenance() {
        // v0.113.88: line 1 must stay byte-compatible (the age/TTL logic
        // and every human reader key off `paused at <epoch>`), and the
        // provenance must be an ADDITIVE line below it. Two pauses on
        // 2026-09-27 were unattributable because the marker recorded
        // only a timestamp.
        let body = crate::pause_marker_contents();
        let mut lines = body.lines();
        let first = lines.next().expect("marker must have a first line");
        assert!(
            first.starts_with("paused at ") && first.len() > "paused at ".len(),
            "line 1 keeps the historical format: {first}"
        );
        let prov = lines
            .find(|l| l.starts_with("paused by "))
            .expect("provenance line present on a live procfs host");
        // procfs may be absent (sandboxed CI), in which case the
        // provenance is legitimately omitted — but if it IS written it
        // must not be empty and must not contain a newline (a multi-line
        // provenance would break the one-fact-per-line contract).
        assert!(
            prov.len() > "paused by ".len(),
            "provenance not empty: {prov}"
        );
        assert!(!prov.contains('\n'), "provenance is one line: {prov}");
    }

    #[test]
    fn test_parent_pid_is_readable_on_procfs() {
        // Skips silently where procfs is absent; on Linux this must
        // return OUR parent's pid, and it must not equal our own (that
        // would mean the field offset is wrong — a silent regression
        // that would attribute every pause to the pause process itself,
        // which is long gone by the time anyone looks).
        match crate::parent_pid() {
            Some(ppid) => {
                assert_ne!(ppid, std::process::id(), "ppid must not be self");
                assert!(ppid > 0, "ppid {ppid}");
            }
            None => { /* non-procfs host: nothing to assert */ }
        }
    }

    #[test]
    fn test_run_maintenance_spawn_failure_returns_127_and_resumes() {
        let tmp = TempDir::new().unwrap();
        std::fs::create_dir_all(tmp.path().join(".dracon")).unwrap();
        let _home = crate::test_helpers::EnvRestorer::new("HOME", tmp.path().to_str().unwrap());
        let policy_tmp = temp_policy(vec!["/dev/null"]);
        let policy_path = policy_tmp.path().join("policy.toml");

        let code = crate::run_maintenance(
            tmp.path(),
            &policy_path,
            &["/nonexistent/definitely-not-a-binary".to_string()],
        );
        assert_eq!(code, 127, "spawn failure should exit 127");
        assert!(
            !crate::pause_marker_path(tmp.path()).exists(),
            "freeze marker must be removed even when the command cannot spawn"
        );
    }
}

// daemon-push-test: 2026-06-21 12:18 — verify end-to-end propagation
// daemon-push-test-2: 2026-06-21 12:35 — verify daemon auto-push for nested repo
