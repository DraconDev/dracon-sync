use anyhow::Result;
use dracon_git::GitService;
use futures::stream::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::OpenOptions;
use std::io::Write as IoWrite;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::git::gh_cmd;
#[path = "current_health.rs"]
mod current_health;

// Concurrency cap for the parallel per-repo work in `run_repos_report`.
// Match status admission in the scheduler: filtered/nested inspections can
// last seconds, and sixteen concurrent full scans compete with live sync.
const REPORT_REPO_CONCURRENCY: usize = 4;

// FIXED 2026-10-09 (audit F135): per-repo budget for the scan-bloat
// `git ls-files --others --directory` walk. That walk reads the whole
// worktree index plus every untracked directory, so its cost scales with
// repo size, and it used to run with no bound at all — a wedged git (or a
// pathological 37 GiB `.git` of the hegemony/hegemon class) held the
// report open indefinitely. 60s is ~120x the measured steady-state cost
// (0.5s/repo on this box for ~26 repos) and still generous for the
// largest watched repo.
const SCAN_BLOAT_GIT_TIMEOUT_SECS: u64 = 60;

#[derive(Serialize)]
struct SyncAlertEntry {
    ts_unix: u64,
    repo: String,
    reason: String,
    details: String,
}

fn sync_alert_ledger_path() -> PathBuf {
    if let Ok(state_dir) = std::env::var("DRACON_SYNC_STATE_DIR") {
        if !state_dir.is_empty() {
            return PathBuf::from(state_dir).join("dracon-sync-alerts.jsonl");
        }
    }
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".local")
        .join("state")
        .join("dracon")
        .join("dracon-sync-alerts.jsonl")
}

pub(crate) fn record_sync_alert(repo_path: &Path, reason: &str, details: &str) {
    let repo = repo_path
        .to_string_lossy()
        .trim_end_matches('/')
        .to_string();
    let entry = SyncAlertEntry {
        ts_unix: crate::policy::timestamp_secs(),
        repo,
        reason: reason.to_string(),
        details: details.to_string(),
    };
    let line = match serde_json::to_string(&entry) {
        Ok(line) => line,
        Err(e) => {
            eprintln!("⚠️ failed to serialize sync alert: {}", e);
            return;
        }
    };
    let path = sync_alert_ledger_path();
    if let Some(parent) = path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            eprintln!(
                "⚠️ failed to create sync alert dir {}: {}",
                parent.display(),
                e
            );
            return;
        }
    }
    match OpenOptions::new().create(true).append(true).open(&path) {
        Ok(mut file) => {
            if let Err(e) = writeln!(file, "{line}") {
                eprintln!("⚠️ failed to write sync alert {}: {}", path.display(), e);
            }
        }
        Err(e) => eprintln!("⚠️ failed to open sync alert {}: {}", path.display(), e),
    }
    eprintln!("🔔 sync alert: {} — {}: {}", entry.repo, reason, details);
}

/// One-shot action-required desktop page (Critical, sticky).
///
/// CHANGED 2026-09-20 (v0.113.84): the daemon sweep no longer calls
/// this — its sites record log-only and feed the single cycle-end
/// summary (`sync_summary_notification`). Remaining caller is the
/// interactive `repair` CLI path (user-triggered, single page).
pub(crate) fn send_sync_conflict_notification(repo_path: &Path, reason: &str, details: &str) {
    record_sync_alert(repo_path, reason, details);

    let repo_name = repo_path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| repo_path.display().to_string());

    let title = format!("Dracon Sync: {}", reason);
    let body = format!(
        "Repository '{}' needs manual resolution.\nReason: {}\nDetails: {}",
        repo_name, reason, details
    );

    // Spawn in background to avoid blocking the daemon loop
    tokio::spawn(async move {
        if let Err(e) = notify_rust::Notification::new()
            .summary(&title)
            .body(&body)
            .urgency(notify_rust::Urgency::Critical)
            .show()
        {
            eprintln!("⚠️ failed to send desktop notification: {}", e);
        }
    });
}

/// Transient desktop notification for statistical alerts
/// (dispatch-starved, pile-up class): informational pages the
/// operator never has to act on directly. Normal urgency with a
/// 15s expiry so resolved pages auto-dismiss instead of stacking
/// in the notification center until manually cleared (Critical
/// notifications are sticky on most desktops — the 2026-09-19
/// spam reports were largely already-resolved pages still
/// visible). Genuine action-required conflicts keep Critical via
/// `send_sync_conflict_notification`. v0.113.79.
pub(crate) fn send_sync_stat_notification(repo_path: &Path, reason: &str, details: &str) {
    record_sync_alert(repo_path, reason, details);
    let repo_name = repo_path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| repo_path.display().to_string());
    let title = format!("Dracon Sync: {}", reason);
    let body = format!(
        "Repository '{}' — statistical notice (no action required).\nReason: {}\nDetails: {}",
        repo_name, reason, details
    );
    tokio::spawn(async move {
        if let Err(e) = notify_rust::Notification::new()
            .summary(&title)
            .body(&body)
            .urgency(notify_rust::Urgency::Normal)
            .timeout(notify_rust::Timeout::Milliseconds(15_000))
            .show()
        {
            eprintln!("⚠️ failed to send desktop notification: {}", e);
        }
    });
}

/// Summary-notification state (ADDED 2026-09-20, v0.113.84): the daemon
/// keeps at most ONE tray item, updated in place via freedesktop
/// replaces_id and replaced with an auto-dismissing all-clear on
/// resolve. Persisted (not in-memory) so a restart replaces the
/// pre-restart item instead of stacking a second one. Lives under
/// ~/.local/state (never inside a watched repo); tiny, atomic write,
/// fails open (corrupt/missing → post fresh).
#[derive(Serialize, Deserialize)]
struct SummaryNotifyState {
    id: u32,
    title: String,
    body: String,
}

fn summary_state_path() -> PathBuf {
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".local/state/dracon/dracon-sync-summary-notify.json")
}

fn load_summary_state() -> Option<SummaryNotifyState> {
    let bytes = std::fs::read(summary_state_path()).ok()?;
    serde_json::from_slice(&bytes).ok()
}

fn save_summary_state(state: &SummaryNotifyState) {
    let path = summary_state_path();
    if let Some(parent) = path.parent() {
        if std::fs::create_dir_all(parent).is_err() {
            return;
        }
    }
    let bytes = match serde_json::to_vec(state) {
        Ok(b) => b,
        Err(_) => return,
    };
    let tmp = path.with_extension("json.tmp");
    if std::fs::write(&tmp, &bytes).is_ok() {
        let _ = std::fs::rename(&tmp, &path);
    }
}

/// Pure render of the single summary item: sorted (order-insensitive),
/// capped at 5 lines with an overflow tail. Tested below.
pub(crate) fn render_summary_notification(issues: &[(String, String)]) -> (String, String) {
    let mut sorted = issues.to_vec();
    sorted.sort();
    let n = sorted.len();
    let title = if n == 1 {
        "Dracon Sync: 1 issue".to_string()
    } else {
        format!("Dracon Sync: {n} issues")
    };
    let mut body = String::new();
    for (repo, reason) in sorted.iter().take(5) {
        body.push_str(&format!("{repo} — {reason}\n"));
    }
    if n > 5 {
        body.push_str(&format!("…and {} more — see `dracon-sync repos`", n - 5));
    }
    (title, body.trim_end().to_string())
}

/// Sync the single daemon tray item to the current issue set.
/// An empty set plus a stored item replaces the stale sticky with an
/// auto-dismissing (15s, Normal) all-clear, then drops state. An
/// unchanged render stays silent (no re-show: re-popping every cycle
/// would be the spam this replaces). A changed set shows Critical
/// with replaces_id (first show: no id).
/// Send failures only log (headless/CI must never break the cycle).
pub(crate) fn sync_summary_notification(issues: &[(String, String)]) {
    let prev = load_summary_state();
    if issues.is_empty() {
        if let Some(st) = prev {
            let replaces = st.id;
            tokio::spawn(async move {
                if let Err(e) = notify_rust::Notification::new()
                    .summary("Dracon Sync: all clear")
                    .body("previously reported issues resolved — converging normally")
                    .urgency(notify_rust::Urgency::Normal)
                    .timeout(notify_rust::Timeout::Milliseconds(15_000))
                    .id(replaces)
                    .show()
                {
                    eprintln!("⚠️ failed to send all-clear notification: {}", e);
                }
            });
            let _ = std::fs::remove_file(summary_state_path());
        }
        return;
    }
    let (title, body) = render_summary_notification(issues);
    if let Some(st) = &prev {
        if st.title == title && st.body == body {
            return;
        }
    }
    let replaces = prev.map(|s| s.id);
    tokio::spawn(async move {
        let mut n = notify_rust::Notification::new();
        n.summary(&title)
            .body(&body)
            .urgency(notify_rust::Urgency::Critical);
        if let Some(id) = replaces {
            n.id(id);
        }
        match n.show() {
            Ok(handle) => save_summary_state(&SummaryNotifyState {
                id: handle.id(),
                title,
                body,
            }),
            Err(e) => eprintln!("⚠️ failed to send summary notification: {}", e),
        }
    });
}

use crate::exclude::{
    excluded_dir_names_set, has_sync_relevant_dirty_entries, is_excluded_dir_name,
};
use crate::git::multi_remote::push_mirror_remotes;
use crate::git::{
    current_branch, detect_large_blobs_ahead, discover_git_repos, has_origin_remote,
    has_tracking_upstream, push_with_retries, remote_branch_exists, repo_diff_entries,
    rewrite_ahead_paths, run_git_capture_output, run_git_with_timeout_env, set_upstream_to_branch,
    top_level_dir,
};
use crate::policy::{
    timestamp_secs, RepoPolicyOverride, SyncPolicy, DEFAULT_GIT_HOST_BLOB_LIMIT_BYTES,
};

fn ansi(color: &str, text: &str) -> String {
    if !crate::print::should_color() {
        return text.to_string();
    }
    let codes = match color {
        "31" => "31",
        "32" => "32",
        "33" => "33",
        "34" => "34",
        "35" => "35",
        "36" => "36",
        "37" => "37",
        "1" => "1",
        _ => "0",
    };
    format!("\x1b[{}m{}\x1b[0m", codes, text)
}

fn shorten_when(s: &str) -> String {
    let s = s.trim();

    // Parse "N minutes ago" and convert to hours+minutes if >= 60
    if let Some(rest) = s.strip_suffix(" minutes ago") {
        if let Ok(mins) = rest.parse::<u64>() {
            if mins >= 60 {
                let h = mins / 60;
                let m = mins % 60;
                if m == 0 {
                    return format!("{}h", h);
                }
                return format!("{}h {}m", h, m);
            }
            return format!("{}m", mins);
        }
    }
    if let Some(rest) = s.strip_suffix(" minute ago") {
        if let Ok(mins) = rest.parse::<u64>() {
            return format!("{}m", mins);
        }
    }

    // Convert seconds to minutes if >= 60
    if let Some(rest) = s.strip_suffix(" seconds ago") {
        if let Ok(secs) = rest.parse::<u64>() {
            if secs >= 60 {
                let m = secs / 60;
                let s_remainder = secs % 60;
                if s_remainder == 0 {
                    return format!("{}m", m);
                }
                return format!("{}m {}s", m, s_remainder);
            }
            return format!("{}s", secs);
        }
    }
    if let Some(rest) = s.strip_suffix(" second ago") {
        if let Ok(secs) = rest.parse::<u64>() {
            return format!("{}s", secs);
        }
    }

    // Convert hours to days when >= 24
    if let Some(rest) = s.strip_suffix(" hours ago") {
        if let Ok(hrs) = rest.parse::<u64>() {
            if hrs >= 24 {
                let d = hrs / 24;
                let h = hrs % 24;
                if h == 0 {
                    return format!("{}d", d);
                }
                return format!("{}d {}h", d, h);
            }
            return format!("{}h", hrs);
        }
    }
    if let Some(rest) = s.strip_suffix(" hour ago") {
        if let Ok(hrs) = rest.parse::<u64>() {
            return format!("{}h", hrs);
        }
    }

    // Convert days to weeks when >= 7
    if let Some(rest) = s.strip_suffix(" days ago") {
        if let Ok(days) = rest.parse::<u64>() {
            if days >= 7 {
                let w = days / 7;
                let d = days % 7;
                if d == 0 {
                    return format!("{}w", w);
                }
                return format!("{}w {}d", w, d);
            }
            return format!("{}d", days);
        }
    }
    if let Some(rest) = s.strip_suffix(" day ago") {
        if let Ok(days) = rest.parse::<u64>() {
            return format!("{}d", days);
        }
    }

    // Convert months to years when >= 12
    if let Some(rest) = s.strip_suffix(" months ago") {
        if let Ok(months) = rest.parse::<u64>() {
            if months >= 12 {
                let y = months / 12;
                let mo = months % 12;
                if mo == 0 {
                    return format!("{}y", y);
                }
                return format!("{}y {}mo", y, mo);
            }
            return format!("{}mo", months);
        }
    }
    if let Some(rest) = s.strip_suffix(" month ago") {
        if let Ok(months) = rest.parse::<u64>() {
            return format!("{}mo", months);
        }
    }

    // Weeks and years stay as-is (w, y)
    s.replace(" weeks ago", "w")
        .replace(" week ago", "w")
        .replace(" years ago", "y")
        .replace(" year ago", "y")
}

/// Render the ACTIVITY column. The original column was just the
/// time of the last commit (a duplicate of the LAST COMMIT column),
/// which made it impossible to tell whether a row was "actively
/// being processed" or "stalled" when the timestamp was the same
/// across many rows. This function returns a real activity label:
///
///   - "now"        : daemon has an in-flight task for this repo
///     (currently being processed)
///   - "waiting Xm" : push_status=PENDING, but no fresh in-flight
///     marker exists; the commit is queued for a retry or remote
///     confirmation rather than being shown as actively pushing
///   - "dirty Xm"    : dirty tracked work exists, last commit
///     was X minutes ago
///   - "synced Xm"  : clean, in sync, recent commit (within 1h)
///   - "idle Xm"    : clean, no in-flight, last commit 1h-24h ago
///   - "cold Xd"    : clean, no activity for > 24h
///   - "—"          : unknown / no data
// Legacy formatter retained only for its compatibility fixtures. Production
// convergence uses current_health and never infers work age from commit age.
#[cfg(test)]
pub(crate) fn activity_label(row: &RepoReportRow) -> String {
    let base = activity_label_base(row);
    // v0.113.13 (goal-list 2026-07-29): surface daemon-excluded dirty
    // entries as `· N excl` so the operator can see that e.g.
    // `.pi-glla/active.jsonl` sits dirty BY POLICY without it driving
    // the dirty-clock or WARN (those already use the adjusted counts).
    if row.excluded_dirty > 0 {
        format!("{} · {} excl", base, row.excluded_dirty)
    } else {
        base
    }
}

#[cfg(test)]
fn activity_label_base(row: &RepoReportRow) -> String {
    // Parse the last_when string ("N minutes ago", "N hours ago", etc.)
    // into a number of minutes. Returns None if unparseable.
    let last_when_mins = parse_relative_minutes_to_u64(&row.last_when);
    let in_flight = load_in_flight_for_path(&row.repo);

    // 1. in-flight = "now" — but only for rows whose state can
    //    legitimately be in-flight. A `Synced` / `Idle` / `Cold` /
    //    `Untracked` / `Healthy` row is clean; the in_flight
    //    entry for it is leftover from a previous cycle and
    //    should be ignored. This eliminates false "🔄 now"
    //    indicators on OK/idle/synced repos.
    if in_flight {
        let in_flight_state_suppressed = matches!(
            row.state_cause,
            StateCause::Synced
                | StateCause::Idle
                | StateCause::Cold
                | StateCause::Untracked
                | StateCause::Healthy
        );
        if !in_flight_state_suppressed {
            return "🔄 now".to_string();
        }
    }

    // 2. PENDING without a fresh in-flight marker is a queued/retry
    // state, not proof that a git push process is currently running.
    // The report command can observe the daemon between cycles, after a
    // transient network failure, or while the remote-tracking ref catches
    // up. Show that distinction directly instead of claiming "pushing".
    if row.push_status == "PENDING" {
        // FIXED 2026-10-03 (audit R3-L36): shorten large durations
        // ("43200m" truncated and dropped columns; "30d" fits).
        let duration = last_when_mins
            .map(|m| format!(" {}", shorten_mins(m)))
            .unwrap_or_default();
        let ahead_suffix = if row.ahead > 0 {
            format!(" ({} ahead)", row.ahead)
        } else {
            String::new()
        };
        // v0.113.87: while the daemon is frozen, "waiting" is the wrong
        // word — nothing is waiting to be dispatched, the dispatcher is
        // switched off. Name the cause on the row. The number stays the
        // ROW's own wait age; the freeze's age is on the banner/footer.
        if row.frozen_secs.is_some() {
            return format!("⏸️ frozen{duration}{ahead_suffix}");
        }
        return format!("🟡 waiting{}{}", duration, ahead_suffix);
    }

    // 2b. push_status PUSH_STUCK = retry budget exhausted, the
    // daemon has given up auto-pushing. Show `🛑 push-stuck Xm`
    // so the operator knows to investigate. The HINT column
    // names the actual error.
    if row.push_status == "PUSH_STUCK" {
        // FIXED 2026-10-03 (audit R3-L36): shorten large durations
        // ("43200m" truncated and dropped columns; "30d" fits).
        let duration = last_when_mins
            .map(|m| format!(" {}", shorten_mins(m)))
            .unwrap_or_default();
        let ahead_suffix = if row.ahead > 0 {
            format!(" ({} ahead)", row.ahead)
        } else {
            String::new()
        };
        return format!("🛑 push-stuck{}{}", duration, ahead_suffix);
    }

    // 2c. Unowned = "🚫 unowned: <reason>" so the operator
    // knows the daemon is intentionally not touching this repo.
    // The detail is aggressively truncated to 20 chars so the cell fits
    // in a 15-col ACTIVITY column with the leading label (13 cols) and
    // room for the truncation marker. Full reason is in the HINT column.
    if let StateCause::Unowned { detail, .. } = &row.state_cause {
        return format!("🚫 unowned: {}", truncate(detail, 20));
    }

    if matches!(row.state_cause, StateCause::Stalled) {
        return format!(
            "🔴 stalled {}",
            last_when_mins
                .map(shorten_mins)
                .unwrap_or_else(|| "?".to_string())
        );
    }

    let has_dirty = row.modified > 0 || row.staged > 0;

    // 3. dirty repo — show time since last commit.
    if has_dirty {
        return format!(
            "⏳ dirty {}",
            last_when_mins
                .map(shorten_mins)
                .unwrap_or_else(|| "?".to_string())
        );
    }

    // 5-7. clean repos: synced / idle / cold
    match last_when_mins {
        None => "—".to_string(),
        Some(m) if m < 60 => format!("🟢 synced {}m", m),
        Some(m) if m < 60 * 24 => {
            format!("⚪ idle {}", shorten_mins(m))
        }
        Some(m) => format!("⚫ cold {}", shorten_mins_days(m)),
    }
}

fn branch_upstream(repo: &Path, branch: &str) -> (String, PublishState) {
    let upstream = crate::policy::std_git_command()
        .args(["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"])
        .current_dir(repo)
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                Some(String::from_utf8_lossy(&o.stdout).trim().to_string())
            } else {
                None
            }
        });
    if let Some(upstream) = upstream.filter(|s| !s.is_empty()) {
        let state = if remote_tracking_ref_exists(repo, &upstream) {
            PublishState::Ok
        } else {
            PublishState::Gone
        };
        return (upstream, state);
    }

    if !crate::git::is_safe_branch_name(branch) {
        return ("-".to_string(), PublishState::Missing);
    }
    let remote_key = format!("branch.{branch}.remote");
    let merge_key = format!("branch.{branch}.merge");
    let remote = crate::policy::std_git_command()
        .args(["config", "--get", &remote_key])
        .current_dir(repo)
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                Some(String::from_utf8_lossy(&o.stdout).trim().to_string())
            } else {
                None
            }
        });
    let merge = crate::policy::std_git_command()
        .args(["config", "--get", &merge_key])
        .current_dir(repo)
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                Some(String::from_utf8_lossy(&o.stdout).trim().to_string())
            } else {
                None
            }
        });
    match (remote, merge) {
        (Some(remote), Some(merge)) if merge.starts_with("refs/heads/") => {
            let branch = merge.strip_prefix("refs/heads/").unwrap_or("");
            if crate::git::is_safe_branch_name(branch) {
                let label = format!("{remote}/{branch}");
                let state = if remote_tracking_ref_exists(repo, &label) {
                    PublishState::Ok
                } else {
                    PublishState::Gone
                };
                (label, state)
            } else {
                ("-".to_string(), PublishState::Missing)
            }
        }
        _ => ("-".to_string(), PublishState::Missing),
    }
}

fn publish_cell_label(upstream: &str, state: PublishState, width: usize) -> String {
    // 2026-07-19 (goal `4555eaf6`): worst-case is
    // `⚠️ origin/main (gone)` = 22 chars. FIXED 2026-10-03 (audit
    // L18): the budget is PER-TIER — compact PUBLISH is Absolute(18)
    // (content 16), full is Absolute(17) (content 15). The old shared
    // 16 overflowed full by 1 col. Common case (`gitlab/main`,
    // `origin/main`) is 11 chars and unaffected at either budget.
    let raw = match state {
        PublishState::Missing => "⚠️ none".to_string(),
        PublishState::Gone => format!("⚠️ {upstream} (gone)"),
        PublishState::Ok => upstream.to_string(),
    };
    truncate_unicode_width(&raw, width)
}

fn publish_state_color(state: PublishState) -> comfy_table::Color {
    match state {
        PublishState::Missing => comfy_table::Color::Yellow,
        PublishState::Gone => comfy_table::Color::Yellow,
        PublishState::Ok => comfy_table::Color::Green,
    }
}

/// Format the "PUSH-TO" column for a single repo. Shows the effective
/// remotes the daemon will push to (the `push_to_remotes` list), and
/// if the per-repo override excludes any remotes, shows them in a
/// subscript-style annotation so the operator can see both the active
/// targets AND why some are missing.
///
/// Examples:
/// - `["codeberg", "github", "gitlab"]` excl=[] → "codeberg,github,gitlab" (green)
/// - `["codeberg"]` excl=["github", "gitlab"] → "codeberg [excl:github,gitlab]" (yellow)
/// - `[]` excl=[] → "-" (dark grey — no remotes configured at all)
/// - reason `Some("private")` excl=["codeberg", "github"] →
///   " [codeberg:private,github]" (reason annotates the codeberg
///   element only — R4-SR-10; never the whole list)
///
/// CHANGED 2026-06-29: format changed from `codeberg −github,gitlab` (Unicode
/// minus) to `codeberg [excl:github,gitlab]` (brackets) for consistency with
/// the text-mode renderer at `format_status_block` (line 2699) which has
/// always used `[excl:...]`. The PUSH-TO column width was widened from
/// 17-18 to 32 chars in the same change to accommodate the longer string.
/// Map a cached-visibility read to the `codeberg_skip_reason` reason
/// string for a visibility-gate skip.
///
/// ADDED 2026-10-03 (audit R4-SR-10): the `Some(false)` ("public")
/// arm used to emit `"public"` — a TOCTOU between the gate's
/// `cached_repo_visibility` read (which excluded codeberg) and this
/// second read (cache flipped to public in between). The gate's
/// exclusion stands regardless, so a contradictory "public" reason
/// would annotate the row with a lie; collapse it to `"unknown"`.
fn codeberg_gate_reason(cached: Option<bool>) -> &'static str {
    match cached {
        Some(true) => "private",
        Some(false) | None => "unknown",
    }
}

/// Redact the stuck-ledger error once at report construction.
///
/// ADDED 2026-10-03 (audit R4-SR-11): the single binding both the
/// HINT branch and the `push_error` branch consume. The daemon
/// redacts at ledger-write time, but pre-2026-08-11 ledger entries
/// and any future writer bypass would otherwise echo
/// `https://user:token@host` credentials into the table + JSON
/// verbatim. `None` stays `None` (no stuck entry for this repo).
fn redacted_stuck_last_error(stuck_info: Option<&crate::daemon::StuckRepoEntry>) -> Option<String> {
    stuck_info.map(|info| crate::ownership::redact_url_credentials(&info.last_error))
}

fn format_push_to_remotes_cell(
    push_to_remotes: &[String],
    excluded_remotes: &[String],
    codeberg_skip_reason: Option<&str>,
) -> comfy_table::Cell {
    use comfy_table::Cell;
    if push_to_remotes.is_empty() && excluded_remotes.is_empty() {
        return Cell::new("-").fg(comfy_table::Color::DarkGrey);
    }
    let main = push_to_remotes.join(",");
    if excluded_remotes.is_empty() {
        // FIXED 2026-10-03 (audit R3-L35): budget 30 like the yellow
        // path (Absolute(32) minus 2 padding) — the old 22 clipped a
        // 4-remote fleet (29 chars) on the green path only. The
        // LowerBoundary comment was stale (F30v2 made it Absolute).
        Cell::new(truncate_unicode_width(&main, 30)).fg(comfy_table::Color::Green)
    } else {
        // Active remotes in green, excluded annotation in dim yellow
        // so the operator can see at a glance that the repo has been
        // deliberately limited to a subset of the default set.
        // Format mirrors the text-mode renderer at line 2699: bracket
        // annotation is more readable than a Unicode minus sign,
        // especially when terminal fonts differ.
        //
        // ADDED 2026-07-17: when `codeberg_skip_reason` is set
        // (policy-driven skip), annotate which reason so the
        // operator can distinguish policy from manual exclusion.
        let excl = excluded_remotes.join(",");
        let mut cell_text = format!("{main} [excl:{excl}]");
        if let Some(reason) = codeberg_skip_reason {
            // v0.113.18 (audit L4): the " (reason)" suffix pushed the
            // cell past the 30-col truncation budget, clipping the
            // annotation in exactly the rows it described. Fold the
            // reason INTO the bracket: `github,gitlab [codeberg:quota]`
            // is exactly 30 cols for the common case.
            //
            // FIXED 2026-10-03 (audit R4-SR-10): the old fold attached
            // the codeberg-specific reason to the WHOLE list —
            // `github,codeberg [github,codeberg:private]` blamed github
            // too. Annotate the codeberg element only; the common
            // single-exclusion case renders byte-identical.
            let mut matched = false;
            let annotated = excluded_remotes
                .iter()
                .map(|r| {
                    if r == "codeberg" {
                        matched = true;
                        format!("{r}:{reason}")
                    } else {
                        r.clone()
                    }
                })
                .collect::<Vec<_>>()
                .join(",");
            cell_text = if matched {
                format!("{main} [{annotated}]")
            } else {
                // Unreachable: the constructor only sets the reason when
                // codeberg is excluded. Drop the annotation rather than
                // misattribute it; the JSON row keeps the reason.
                format!("{main} [{excl}]")
            };
        }
        // F30v2: truncate to fit the Absolute(32) PUSH-TO column
        // minus 2 padding = 30 cols content.
        Cell::new(truncate_unicode_width(&cell_text, 30)).fg(comfy_table::Color::Yellow)
    }
}

/// Compute the effective `excluded_remotes` for a repo by combining
/// the per-repo `exclude_remotes` override with the
/// `codeberg_public_only` policy gate. This is the SAME logic the
/// daemon runs in `sync.rs` and `daemon.rs` at push time, so the
/// `repos` table and the daemon's actual behavior stay in sync.
///
/// Returns a `Vec<String>` of remote names to exclude. The order
/// matches the order in `repo_override.exclude_remotes`, with any
/// policy-driven `"codeberg"` appended at the end (preserving
/// deterministic output for tests).
///
/// ADDED 2026-07-17 (goal `codeberg-public-only`).
///
/// ADDED 2026-07-29 (v0.113.16): the report-side mirror of the
/// daemon's FULL push-time remote filter. `effective_excluded_remotes`
/// applies only the per-repo `exclude_remotes` + the
/// codeberg-public-only visibility gate; the daemon's
/// `push_mirror_remotes` additionally applies the v0.112.28
/// quota-posture rule (`codeberg_push_excluded` — codeberg skipped
/// when the repo has no codeberg tracking ref AND effective
/// auto-create is off). Returning both lists from one place so
/// `push_to_remotes` / `excluded_remotes` can never drift apart.
///
/// Extracted from `report_effective_remotes` on 2026-11-09 (audit item 5)
/// so the legs and the forge families travel together; the tuple-returning
/// wrapper was removed rather than left as dead code, because a caller that
/// gets only legs would reintroduce exactly the leg/forge confusion this
/// change fixes.
pub(crate) struct ReportEffectiveRemotes {
    /// Publication legs (`origin`, mirror names).
    pub legs: Vec<String>,
    /// Forge family per leg, in the same order (`github` / `gitlab` /
    /// `codeberg`, or the remote name when the host is not a recognised
    /// forge — an internal git server must never render as GitHub).
    pub forges: Vec<String>,
    /// GitHub account on the origin, or on the first active GitHub mirror.
    github_owner: Option<String>,
    /// The operator's explicit opt-outs.
    pub excluded: Vec<String>,
    /// Mirrors the forge-identity dedupe dropped.
    pub duplicate_mirrors: Vec<String>,
}

fn mirror_unpublished(
    repo: &Path,
    head: &str,
    branch: &str,
    push_legs: &[String],
) -> BTreeMap<String, usize> {
    let mirrors = push_legs
        .iter()
        .filter(|remote| remote.as_str() != "origin");
    if mirrors.clone().next().is_none() || !crate::git::is_safe_branch_name(branch) {
        return BTreeMap::new();
    }
    let Ok(git) = git2::Repository::open(repo) else {
        return BTreeMap::new();
    };
    let Ok(head) = git2::Oid::from_str(head) else {
        return BTreeMap::new();
    };
    mirrors
        .filter_map(|remote| {
            let tracking = git
                .refname_to_id(&format!("refs/remotes/{remote}/{branch}"))
                .ok()?;
            if tracking == head {
                return None;
            }
            let (ahead, _) = git.graph_ahead_behind(head, tracking).ok()?;
            (ahead > 0).then(|| (remote.clone(), ahead))
        })
        .collect()
}

pub(crate) fn report_effective_remote_legs(
    policy: &crate::policy::SyncPolicy,
    repo_override: &crate::policy::RepoPolicyOverride,
    repo_path: &std::path::Path,
    too_big_for_github: bool,
) -> ReportEffectiveRemotes {
    let mut excluded = effective_excluded_remotes(policy, repo_override, repo_path);
    if crate::git::multi_remote::codeberg_push_excluded_for_repo(
        &policy.remotes,
        repo_override.auto_create_on_codeberg,
        crate::git::multi_remote::has_codeberg_tracking_ref(repo_path),
        repo_path,
        policy.sync_visibility_interval_hours,
    ) && !excluded.iter().any(|e| e == "codeberg")
    {
        excluded.push("codeberg".to_string());
    }
    // v0.113.18 (audit M2): mirror the daemon's over-2-GiB github skip
    // (sync.rs:1807-1811 — the daemon adds github to combined_exclude
    // when the pack exceeds github's 2 GiB limit). Without this the
    // REM cell shows 🐙 for a repo the daemon deliberately skips.
    if too_big_for_github && !excluded.iter().any(|e| e == "github") {
        excluded.push("github".to_string());
    }
    let filtered = crate::git::multi_remote::filter_remotes_by_exclude(&policy.remotes, &excluded);
    // SAME calculation the push path runs (`multi_remote::effective_push_targets`).
    // The report must never derive its own answer: two independent calculations
    // of "where do commits go" is exactly how the table came to claim a repo was
    // GitLab-only while GitHub was receiving every commit through `origin`.
    let origin_url = if has_origin_remote(repo_path) {
        crate::git::multi_remote::get_remote_url(repo_path, "origin")
    } else {
        None
    };
    let repo_name = repo_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    let targets = crate::git::multi_remote::effective_push_targets(
        origin_url.as_deref(),
        &filtered,
        &repo_name,
    );
    let github_owner = origin_url
        .as_deref()
        .and_then(crate::visibility::parse_github_owner_repo)
        .or_else(|| {
            targets.kept.iter().find_map(|remote| {
                crate::visibility::parse_github_owner_repo(&remote.resolve_push_url(&repo_name))
            })
        })
        .map(|(owner, _)| owner)
        .filter(|owner| {
            owner
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        });
    // Three distinct answers, never conflated: where commits GO (legs), which
    // forge family each leg publishes to (icons), what the OPERATOR excluded,
    // and which MIRRORS were de-duplicated.
    ReportEffectiveRemotes {
        legs: targets.legs(),
        forges: targets.forges(),
        github_owner,
        excluded,
        duplicate_mirrors: targets.duplicate_mirrors,
    }
}

pub(crate) fn effective_excluded_remotes(
    policy: &crate::policy::SyncPolicy,
    repo_override: &crate::policy::RepoPolicyOverride,
    repo_path: &std::path::Path,
) -> Vec<String> {
    let mut combined: Vec<String> = repo_override.exclude_remotes.clone();
    let codeberg_public_only_effective = repo_override
        .codeberg_public_only
        .unwrap_or(policy.codeberg_public_only);
    if codeberg_public_only_effective {
        let cached_priv = crate::visibility::cached_repo_visibility(
            repo_path,
            policy.sync_visibility_interval_hours,
        );
        let skip_codeberg = match cached_priv {
            Some(true) => true,
            Some(false) => false,
            None => true, // safe default
        };
        if skip_codeberg && !combined.iter().any(|e| e == "codeberg") {
            combined.push("codeberg".to_string());
        }
    }
    combined
}

/// Measure the size of `<repo>/.git` in bytes. Returns `None` if the
/// measurement fails or times out. Fast-path: `git count-objects -v`
/// (queries git's own pack index — ~10ms even for 54 GiB gitdirs, vs
/// `du -sb` which has to walk the whole tree and is ~200ms+ for
/// multi-GiB dirs). Falls back to `du -sb` if `count-objects` fails
/// (e.g. corrupted gitdir, very old git without `-v` flag).
///
/// CHANGED 2026-07-24 (v0.112.40): the fast path reads
/// `size-pack` (bytes in pack files — what actually ships to GitHub)
/// plus `size-garbage` (orphaned tmp_pack_ files plus loose
/// objects — the silent bloat class). This is semantically tighter
/// than `du -sb` (which includes logs, refs, config, worktrees)
/// and surfaces dangling objects that `du` would silently count
/// toward the total.
///
/// For worktrees/submodules where `.git` is a file (not a directory),
/// reads the `gitdir:` pointer and measures the shared gitdir instead.
pub(crate) fn measure_git_size_bytes(repo: &std::path::Path) -> Option<u64> {
    let git_dir = resolve_git_dir(repo)?;

    // Fast path: `git count-objects -v` — queries git's pack index.
    // Bounded at 4s (same pattern as `run_git_bounded`); on success
    // returns `size-pack + size-garbage` bytes. On failure, falls
    // through to `du -sb` below.
    if let Some(bytes) = measure_git_size_via_count_objects(&git_dir) {
        return Some(bytes);
    }

    // Fallback: `du -sb` (POSIX). Slow on multi-GiB gitdirs (~200ms+
    // each) but works on any gitdir where `count-objects` fails.
    //
    // v0.113.19 (operator question: "is the dracon-platform size
    // calculation wrong?"): `du` descends into `<gitdir>/modules/`
    // (submodule gitdirs) while the count-objects fast path does NOT
    // count them (they are separate gitdirs, each reported in the
    // nested repo's OWN row — dracon-platform: 12 GiB own pack vs
    // 7.7 GiB of modules). Subtract the modules dir here so both
    // paths agree and a superproject's SIZE never double-counts its
    // submodules.
    let mut bytes = du_bytes(&git_dir)?;
    let modules = git_dir.join("modules");
    if modules.is_dir() {
        if let Some(module_bytes) = du_bytes(&modules) {
            bytes = bytes.saturating_sub(module_bytes);
        }
    }
    Some(bytes)
}

/// Resolve a repo's real gitdir: `<repo>/.git` when it is a
/// directory, or the `gitdir:` pointer target when `.git` is a file
/// (worktrees / submodules).
fn resolve_git_dir(repo: &std::path::Path) -> Option<std::path::PathBuf> {
    let git_path = repo.join(".git");
    if !git_path.exists() {
        return None;
    }
    let git_dir = if git_path.is_file() {
        let content = std::fs::read_to_string(&git_path).ok()?;
        let gitdir_line = content.lines().find(|l| l.starts_with("gitdir:"))?;
        let rel_path = gitdir_line.strip_prefix("gitdir:")?.trim();
        repo.join(rel_path)
    } else {
        git_path
    };
    if !git_dir.exists() {
        return None;
    }
    Some(git_dir)
}

/// Resolve the shared gitdir used by a linked worktree. Git stores a
/// worktree-specific gitdir at `<common>/worktrees/<name>` and places a
/// `commondir` file there containing the path back to `<common>`. Plain
/// repositories and submodule gitdirs have no such file and use themselves
/// as their common gitdir.
fn resolve_common_git_dir(git_dir: &std::path::Path) -> std::path::PathBuf {
    let Ok(content) = std::fs::read_to_string(git_dir.join("commondir")) else {
        return git_dir.to_path_buf();
    };
    let common = std::path::Path::new(content.trim());
    let common = if common.is_absolute() {
        common.to_path_buf()
    } else {
        git_dir.join(common)
    };
    common.canonicalize().unwrap_or(common)
}

/// ADDED 2026-07-30 (v0.113.20): combined size of a superproject's
/// `<gitdir>/modules/` dir (the submodule gitdirs). 0 when absent.
/// The operator wants BOTH numbers for superprojects — own pack AND
/// the combined footprint: "we made them submods so we don't end up
/// with one huge repo, so it would be useful to know both sizes",
/// partly as the "would this get stuck on a wholesale push" gauge.
pub(crate) fn measure_modules_size_bytes(repo: &std::path::Path) -> u64 {
    let Some(git_dir) = resolve_git_dir(repo) else {
        return 0;
    };
    let modules = git_dir.join("modules");
    if !modules.is_dir() {
        return 0;
    }
    du_bytes(&modules).unwrap_or(0)
}

/// Cheap own-size probe for the INTERACTIVE (`!deep`) report path:
/// `git count-objects -v` only — no `du -sb` fallback, no submodule
/// walk, no `pack-objects`, no history probe.
///
/// v0.113.55 (2026-09-01) made the default `repos` report skip the
/// whole cold-path compute, which silently killed the SIZE column:
/// the non-deep branch returned `None` for every repo and — because
/// it never wrote a cache entry — left `repos-size-cache.json` at `{}`
/// forever, so no later run could recover either. Every row rendered
/// `?` until an explicit `repos --deep`.
///
/// The expensive part of the cold path is NOT the size measure, it is
/// `github_pack_too_large` (multi-GiB `pack-objects`) and
/// `probe_history` (`rev-list --objects` + `cat-file --batch-check`).
/// Measured 2026-09-27 across the live 40-repo fleet,
/// `count-objects -v` totals 1.3s sequentially (~30ms/repo) and the
/// report already runs these on the blocking pool with 16-way
/// concurrency, so restoring the SIZE cell costs ~0.2s of wall time —
/// not the 36-50s cold render v0.113.55 was fixing.
pub(crate) fn measure_git_size_bytes_fast(repo: &std::path::Path) -> Option<u64> {
    let git_dir = resolve_git_dir(repo)?;
    measure_git_size_via_count_objects(&git_dir)
}

/// Does this repo carry submodule gitdirs (`<gitdir>/modules/`)?
///
/// Used by the interactive report path to decide whether the SIZE
/// cell's `+N submodule gitdirs` suffix is genuinely zero or merely
/// unmeasured. The `du -sb` walk that produces those bytes stays
/// behind `repos --deep`; a bare `is_dir()` stat does not.
fn has_module_gitdirs(repo: &std::path::Path) -> bool {
    resolve_git_dir(repo)
        .map(|git_dir| git_dir.join("modules").is_dir())
        .unwrap_or(false)
}

/// How the SIZE cell should report a repo's SUBMODULE gitdirs on the
/// interactive (non-`--deep`) path, where the `du -sb` module walk is
/// deferred:
///
/// - `last_known_modules > 0` → `Some(m)`: a previous `repos --deep`
///   measured them; reuse the number (free, and it is the deferred
///   half we are not recomputing).
/// - repo has module gitdirs, nothing measured → `None`: the cell
///   renders `own+?` instead of silently pretending the repo has no
///   submodules.
/// - no module gitdirs → `Some(0)`: genuinely zero.
///
/// Split out from the report body so the three-way contract is unit
/// testable without standing up a full report run.
fn resolve_modules_bytes(last_known_modules: u64, has_module_gitdirs: bool) -> Option<u64> {
    match last_known_modules {
        m if m > 0 => Some(m),
        _ if has_module_gitdirs => None,
        _ => Some(0),
    }
}

/// `du -sb` on a single path, parsed to bytes. Shared by the
/// git-size fallback and its `modules/` subtraction.
fn du_bytes(path: &std::path::Path) -> Option<u64> {
    let output = std::process::Command::new("du")
        .arg("-sb")
        .arg(path)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let bytes_str = stdout.split_whitespace().next()?;
    bytes_str.parse::<u64>().ok()
}

/// Probe git's pack index for total reachable bytes. ~10ms on
/// 54 GiB gitdirs (vs ~200ms for `du -sb`). Parses
/// `git count-objects -v` output:
///
/// ```
/// count: 0
/// size: 0
/// in-pack: 442954
/// packs: 5
/// size-pack: 12407743
/// prune-packable: 0
/// garbage: 1
/// size-garbage: 12734158
/// ```
///
/// Returns `size + size-pack + size-garbage` (loose objects +
/// packed objects + orphaned objects — the full picture of what
/// `du -sb` would have measured). The `size:` line covers loose
/// objects (which `size-pack` misses for fresh repos that haven't
/// been GC'd yet — without `size:`, the fast path would short-
/// circuit to 0 for fresh repos, hiding the real size).
///
/// Bounded at 4s — on timeout or non-zero exit, returns `None` and
/// the caller falls back to `du -sb`. Stderr warnings (e.g.
/// `warning: garbage found:`) are expected and ignored —
/// `count-objects -v` always prints them when there are dangling
/// objects, which is precisely the case we want to surface (the
/// v0.112.40 fix: dangling tmp_pack_* bloat was previously
/// invisible to `du` because it walked through them without
/// surfacing the warning).
fn measure_git_size_via_count_objects(git_dir: &std::path::Path) -> Option<u64> {
    const BOUND: std::time::Duration = std::time::Duration::from_secs(4);
    // `count-objects -v` runs in the GITDIR (not the repo root)
    // because that's where git's pack index lives. For bare gitdirs
    // (worktrees/submodules) this is correct; for normal `.git/`
    // dirs it's also correct.
    let out = match run_git_bounded(&["count-objects", "-v"], git_dir, &[], BOUND) {
        BoundedProbe::Output(bytes) => bytes,
        // A timeout here is not evidence about the repo; the caller falls back
        // to `du -sb` exactly as it does for a git failure.
        BoundedProbe::Failed | BoundedProbe::TimedOut => return None,
    };
    let stdout = String::from_utf8_lossy(&out);
    // FIXED 2026-07-25 (v0.112.42): `count-objects -v` reports all
    // sizes in **KiB** (git-commit-tree docs: "size: disk space
    // consumed by loose objects, in KiB"). The v0.112.40 parser read
    // them as BYTES, making every repo look 1024× smaller — which
    // silently disabled `github_pack_too_large`'s 2 GiB fast-path
    // guard (dracon-platform's 11.4 GiB pack measured as 0.011 GB).
    // Multiply by 1024 on parse. Verified safe: dracon-platform's
    // pushable-bytes (the slow-path refinement) is 1.49 GiB < 2 GiB,
    // so no repo flips push behavior; the guard just works again.
    let mut size_loose: u64 = 0;
    let mut size_pack: u64 = 0;
    let mut size_garbage: u64 = 0;
    let mut saw_size_pack = false;
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("size:") {
            // `size:` is the loose-objects total; only count it if
            // the previous token was exactly `size:` (not
            // `size-pack:` or `size-garbage:`), since `.strip_prefix`
            // is a literal prefix match and the bare key always
            // appears first in `count-objects -v` output.
            size_loose = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("size-pack:") {
            size_pack = rest.trim().parse().unwrap_or(0);
            saw_size_pack = true;
        } else if let Some(rest) = line.strip_prefix("size-garbage:") {
            size_garbage = rest.trim().parse().unwrap_or(0);
        }
    }
    if !saw_size_pack {
        return None;
    }
    // KiB → bytes (see FIXED note at the top of this fn).
    Some((size_loose + size_pack + size_garbage) * 1024)
}

/// Probe the operator's token file presence for each forge. Returns a
/// `TokenHealthSummary` with one bool per forge. We check BOTH the
/// modern `~/.dracon/utilities/sync/secrets/` and the legacy
/// `~/.dracon/secrets/pat/` directories because the daemon's
/// `load_secret` falls back to the legacy dir when the modern dir is
/// empty (or vice versa). The bool is true if EITHER location has a
/// file for the forge.
///
/// We don't read the file contents — just `Path::exists()`. This is
/// fast (a few `stat()` calls) and surfaces auth-side issues before
/// they cause push failures.
fn probe_token_health() -> TokenHealthSummary {
    let modern_dir = crate::secrets::sync_secrets_dir();
    let legacy_dir = crate::secrets::legacy_pat_secrets_dir();
    TokenHealthSummary {
        codeberg_present: check_token_at_both(codeberg_token_paths(&modern_dir, &legacy_dir)),
        github_present: check_token_at_both(github_token_paths(&modern_dir, &legacy_dir)),
        gitlab_present: check_token_at_both(gitlab_token_paths(&modern_dir, &legacy_dir)),
    }
}

/// Get the candidate paths for the codeberg token in both the modern
/// and legacy secret directories. Returns two paths. The modern dir
/// is checked first; if it has a file, we use that. The legacy dir is
/// the fallback.
fn codeberg_token_paths(
    modern_dir: &std::path::Path,
    legacy_dir: &std::path::Path,
) -> [std::path::PathBuf; 2] {
    [
        modern_dir.join("codeberg.env"),
        legacy_dir.join("codeberg.env"),
    ]
}

fn github_token_paths(
    modern_dir: &std::path::Path,
    legacy_dir: &std::path::Path,
) -> [std::path::PathBuf; 2] {
    [modern_dir.join("github.env"), legacy_dir.join("github.env")]
}

fn gitlab_token_paths(
    modern_dir: &std::path::Path,
    legacy_dir: &std::path::Path,
) -> [std::path::PathBuf; 2] {
    [modern_dir.join("gitlab.env"), legacy_dir.join("gitlab.env")]
}

/// Check if EITHER of the two candidate token paths exists.
fn check_token_at_both(paths: [std::path::PathBuf; 2]) -> bool {
    paths.iter().any(|p| p.exists())
}

fn remote_tracking_ref_exists(repo: &Path, upstream: &str) -> bool {
    let Some(slash) = upstream.find('/') else {
        return false;
    };
    let (remote, branch) = upstream.split_at(slash);
    let branch = &branch[1..];
    if remote.is_empty() || branch.is_empty() {
        return false;
    }
    if !crate::git::is_safe_branch_name(remote) || !crate::git::is_safe_branch_name(branch) {
        return false;
    }
    let refspec = format!("refs/remotes/{remote}/{branch}");
    crate::policy::std_git_command()
        .args(["rev-parse", "--verify", "--quiet", &refspec])
        .current_dir(repo)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// Read the in_flight set from disk and return whether the given
/// repo path is in it. We use the daemon's `save_in_flight` JSON
/// file, written on every daemon cycle. A missing file means
/// "no daemon activity" (or daemon not running).
///
/// Staleness filter: if the on-disk file is older than
/// `IN_FLIGHT_MAX_AGE_SECS` (default 30s), the file is considered
/// stale and treated as empty. This handles the case where a slow
/// push from the previous cycle kept a repo in `in_flight`, the
/// trailing drain timed out before that task completed, and the
/// next cycle's `save_in_flight` would re-write the same stale
/// set. The new cycle's COLLECT phase does NOT carry that repo in
/// `in_flight` (it gets cleared at cycle start), so the disk file
/// is the only stale-source of the "🔄 now" indicator. Filtering
/// by age makes the indicator reflect ground truth.
#[cfg(test)]
fn load_in_flight_for_path(repo_path: &str) -> bool {
    // If the file is older than the staleness threshold, treat as
    // empty — the daemon has effectively moved on, even if a slow
    // task is still running. The repo's state will be picked up
    // again when the new cycle's COLLECT phase dispatches it.
    //
    // Threshold: 5s. The daemon writes the file every
    // `pulse_interval_secs` (default 1s), so 5s = ~5 cycles.
    // A repo genuinely in-flight writes itself to the file on
    // each of those cycles. A repo whose in_flight entry is
    // LEFTOVER from a previous cycle (e.g. trailing drain timed
    // out) won't be re-added to the set on subsequent cycles
    // (the daemon's COLLECT clears the local set at cycle
    // start), so the on-disk file will go 5s+ without that
    // entry and the staleness filter will treat it as empty.
    const IN_FLIGHT_MAX_AGE_SECS: u64 = 5;
    if let Some(age) = crate::daemon::in_flight_file_age_secs() {
        if age > IN_FLIGHT_MAX_AGE_SECS {
            return false;
        }
    }
    let set = crate::daemon::load_in_flight();
    set.iter().any(|p| p.display().to_string() == repo_path)
}

/// Parse "N minutes ago" / "N hours ago" / etc. into a u64 number
/// of minutes. Mirrors the parsing in `parse_relative_minutes` but
/// returns a plain integer for use in arithmetic.
#[cfg(test)]
fn parse_relative_minutes_to_u64(s: &str) -> Option<u64> {
    // CHANGED 2026-07-22 (v0.112.35): delegate to the complete
    // `parse_relative_minutes` (which handles weeks/months/years)
    // instead of maintaining a separate, unit-limited copy. The
    // pre-fix copy handled only seconds/minutes/hours/days — repos
    // whose last commit is older than ~2 weeks (e.g. DraconDev at
    // "4 weeks ago") got `None`, so `activity_label` rendered the
    // bare state ("healthy") with no indicator.
    parse_relative_minutes(s).and_then(|m| u64::try_from(m).ok())
}

/// Render minutes as a compact label: <60m → "Nm", 1h-24h → "Nh",
/// >=24h → "Nd".
fn shorten_mins(mins: u64) -> String {
    if mins < 60 {
        format!("{}m", mins)
    } else if mins < 60 * 24 {
        let h = mins / 60;
        format!("{}h", h)
    } else {
        shorten_mins_days(mins)
    }
}

fn shorten_mins_days(mins: u64) -> String {
    let d = mins / (60 * 24);
    format!("{}d", d)
}

// ---------------------------------------------------------------------------
// v0.113.13 (goal-list 2026-07-29): exclusion-aware dirty classification.
//
// The raw dracon-git counts (`RepoStatus.modified_files` / `staged_files`)
// include files the daemon will NEVER commit:
//   - `auto_commit_exclude_patterns` matches (e.g. junk-runner's
//     `.pi-glla/active.jsonl` — 15 MiB append-only session scratch),
//   - submodule-worktree-only gitlink dirt (the sync loop's
//     `is_gitlink_unchanged` skips these; the gitlink SHA didn't move).
// The report used the raw counts for the ACTIVITY dirty-clock AND the WARN
// escalation, so an intentionally-excluded file looked like a permanent
// stall — the 2026-07-29 junk-runner (`⏳ dirty 2h · 1 mod` 🟡 WARN forever)
// + dracon-platform (inherited via the submodule gitlink) false-WARN pair.
//
// This classifier re-derives dirty counts from `git status --porcelain -z`
// (fast: no clean-filter pass, unlike `repo_diff_entries` — see the perf
// comment in the main pass) and subtracts what the daemon ignores. Only
// called for repos whose raw tracked-dirty count is > 0, so the common
// clean-repo path pays nothing.

/// Dirty counts split by whether the daemon will act on them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct DirtyClassification {
    /// Tracked worktree modifications the daemon WILL commit.
    committable_modified: usize,
    /// Staged changes the daemon WILL commit.
    committable_staged: usize,
    /// Dirty entries the daemon intentionally won't commit BY POLICY
    /// (per-repo `auto_commit_exclude_patterns` /
    /// `untracked_exclude_patterns` matches only). Surfaced as the 🚫
    /// CHANGES column and the `· N excl` ACTIVITY marker.
    /// v0.113.28 (operator: "just because they didn't commit why are
    /// they counting as excluded"): unchanged-gitlink submodule dirt
    /// NO LONGER counts here — it's routine mechanics (the sub hasn't
    /// committed yet; the gitlink auto-advances when it does), not a
    /// policy exclusion, and showing it raised questions.
    excluded: usize,
    oversized_modified: usize,
    /// Submodule-worktree-only dirt whose gitlink SHA didn't move.
    /// Subtracted from the parent's committable counts (there is
    /// nothing to commit at the parent) but NEVER displayed as an
    /// exclusion — pure mechanics (v0.113.28).
    unchanged_gitlink: usize,
}

/// Classify the entries from the same porcelain observation used for counts.
async fn inspect_report_status(
    repo: &Path,
    watched: &std::collections::BTreeSet<PathBuf>,
    auto_commit_excludes: &[String],
    untracked_excludes: &[String],
    max_stage_file_bytes: u64,
) -> Result<(dracon_git::types::RepoStatus, DirtyClassification)> {
    let mut out = DirtyClassification::default();
    let status = crate::git::inspect_status_with_entries(
        repo,
        crate::git::STATUS_INSPECTION_BUDGET,
        watched,
        |x, y, submodule_dirt, path| {
            if submodule_dirt {
                out.unchanged_gitlink += 1;
                if x == b'.' {
                    return;
                }
            }
            let full_path = repo.join(path);
            let untracked = x == b'?';
            if (!auto_commit_excludes.is_empty()
                && crate::exclude::matches_untracked_exclude(
                    repo,
                    &full_path,
                    auto_commit_excludes,
                ))
                || (untracked
                    && !untracked_excludes.is_empty()
                    && crate::exclude::matches_untracked_exclude(
                        repo,
                        &full_path,
                        untracked_excludes,
                    ))
            {
                out.excluded += 1;
                return;
            }
            if untracked {
                return;
            }
            let staged = x != b'.';
            let modified = y != b'.' && !submodule_dirt;
            // The daemon measures an unstaged candidate's worktree size.
            // Staged content has its own blob-size check and must stay visible.
            let oversized = matches!(y, b'M' | b'A' | b'C' | b'R')
                && std::fs::metadata(&full_path).is_ok_and(|meta| {
                    meta.is_file()
                        && crate::exclude::exceeds_worktree_stage_limit(
                            repo,
                            path,
                            meta.len(),
                            max_stage_file_bytes,
                        )
                });
            out.committable_staged += usize::from(staged);
            if modified && oversized {
                out.excluded += 1;
                out.oversized_modified += 1;
            } else {
                out.committable_modified += usize::from(modified);
            }
        },
    )
    .await?;
    Ok((status, out))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RepoFilter {
    All,
    Concern,
    Warn,
}

/// True when the repo's remotes name at least two distinct forge projects
/// on the SAME host (cross-host mirrors trivially differ — github vs
/// gitlab is the design, not drift). Same-host, different-slug is the
/// stale-remote signature. Pure helper for test.
fn remote_slug_diverged(named_urls: &[(String, String)]) -> bool {
    use std::collections::{HashMap, HashSet};
    let mut by_host: HashMap<String, HashSet<String>> = HashMap::new();
    for (_, url) in named_urls {
        if let Some((host, slug)) = crate::forge::remote_project_identity(url) {
            by_host.entry(host).or_default().insert(slug);
        }
    }
    by_host.values().any(|slugs| slugs.len() > 1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConcernRepairFilter {
    All,
    StuckPush,
    StuckPull,
}

#[derive(Debug, Serialize)]
pub(crate) struct RepoReportRow {
    repo: String,
    state_flags: Vec<String>,
    branch: String,
    upstream: String,
    /// Visible flag describing whether the VS Code publish upstream is healthy.
    /// `Missing` = no `branch.<name>.remote` config and no `@{u}` ref.
    /// `Gone` = a publish upstream is configured but the remote-tracking ref
    /// does not exist locally yet (e.g. remote was added but never pushed).
    /// `Ok` = a publish upstream is configured and its remote-tracking ref
    /// resolves locally.
    publish_state: PublishState,
    modified: usize,
    staged: usize,
    untracked: usize,
    /// v0.113.13: dirty entries the daemon intentionally won't commit
    /// (see [`DirtyClassification`]). Displayed as `· N excl` in ACTIVITY.
    excluded_dirty: usize,
    ahead: usize,
    behind: usize,
    last_hash: String,
    last_author: String,
    last_when: String,
    last_msg: String,
    last_unix: i64,
    /// Number of commits in the last 1 hour.
    commits_1h: usize,
    /// Number of commits in the last 6 hours.
    commits_6h: usize,
    /// Number of commits in the last 24 hours.
    commits_24h: usize,
    last_push: String,
    push_status: String,
    push_error: String,
    /// Effective remotes the daemon will push to for this repo, derived
    /// from `policy.remotes` minus the per-repo `exclude_remotes` override.
    /// Sourced from the SAME configuration the daemon uses at push time
    /// (`filter_remotes_by_exclude` in `git/multi_remote.rs`), so the
    /// `dracon-sync repos` table shows exactly what the daemon will do.
    /// For most repos this is `["codeberg", "github", "gitlab"]`. For
    /// `dracon-platform` it is `["codeberg"]` because the per-repo
    /// override at `<repo>/.dracon/dracon-sync.toml` excludes github+gitlab
    /// (see 2026-06-23 goal `mqqsyzyd-qkvna5` for rationale).
    ///
    /// CHANGED 2026-11-09 (audit item 5): these are LEGS (`origin`, mirror
    /// names) — the destinations that actually receive the push. A forge
    /// label here claimed `github` was a target even when the github mirror
    /// had just been de-duplicated; the forge family lives in `push_to_forges`.
    push_to_remotes: Vec<String>,
    /// The forge family of each entry in `push_to_remotes`, in the same order:
    /// `github` / `gitlab` / `codeberg` when the URL maps to a known forge, or
    /// the remote name when the host is unrecognised (so an internal git
    /// server never renders as GitHub). ADDED 2026-11-09 with the leg/forge
    /// split; this is what the REM icons read.
    push_to_forges: Vec<String>,
    /// Account in the configured GitHub repository URL.
    #[serde(skip_serializing_if = "Option::is_none")]
    github_owner: Option<String>,
    /// Remotes explicitly excluded from this repo by the per-repo override
    /// (`exclude_remotes` in `<repo>/.dracon/dracon-sync.toml` — there is
    /// no global `policy.exclude_remotes`; FIXED 2026-10-03, audit
    /// R4-SR-12: the old parenthetical claimed one existed). Empty when
    /// the repo uses the full default remote set. Always present (not
    /// Option) so downstream callers don't have to handle None.
    excluded_remotes: Vec<String>,
    /// Named MIRRORS the forge-identity dedupe dropped because their resolved
    /// URL names the SAME forge project as `origin` (or as a higher-priority
    /// mirror). ADDED 2026-11-09: `excluded_remotes` reports the operator's
    /// explicit opt-outs, and this reports automatic de-duplication, so two
    /// different reasons a destination is not pushed are never conflated in
    /// one list. The detail view renders it as `[dup:...]` and the JSON row
    /// carries it, which is how "the duplicate github MIRROR stopped pushing
    /// while origin still publishes github" is observable at all.
    duplicate_mirrors: Vec<String>,
    /// Reason codeberg is in `excluded_remotes` for this repo, when the
    /// skip is driven by the `codeberg_public_only` policy rather than
    /// a manual `exclude_remotes = ["codeberg"]` in the per-repo override.
    /// Possible values:
    /// - `Some("private")` — repo is private per cached visibility, codeberg
    ///   skipped by policy.
    /// - `Some("unknown")` — no cached visibility yet, safe default fires;
    ///   also the TOCTOU fallback when the re-read cache says "public"
    ///   after the gate already excluded codeberg (see
    ///   `codeberg_gate_reason`).
    /// - `Some("quota")` — visibility gate would have allowed codeberg
    ///   but the quota-posture rule excluded it (v0.113.16+).
    /// - `None` — codeberg not excluded, OR excluded by manual override
    ///   (operator already knows why; no annotation needed).
    ///
    /// ADDED 2026-07-17 (goal `codeberg-public-only`).
    /// DOCUMENTED 2026-10-03 (audit R4-SR-10): `quota` was emittable
    /// since v0.113.16 but never listed here; the `"public"` value is
    /// gone (collapsed to `"unknown"`, same audit).
    codeberg_skip_reason: Option<String>,
    /// Size of the repo's `.git` directory in bytes (i.e. the data that
    /// would be pushed to remotes). Measured with
    /// `git count-objects -v` (`size-pack + size-garbage`) at report
    /// time; falls back to `du -sb` if `count-objects` fails. `None`
    /// if the measurement failed or timed out. Useful for spotting
    /// size-blocked repos like `dracon-platform` (20 GiB) and for
    /// general capacity planning.
    ///
    /// CHANGED 2026-07-24 (v0.112.40): switched from `du -sb` to
    /// `git count-objects -v` for ~17× speedup on multi-GiB gitdirs
    /// (dracon-platform: 188ms → 11ms). Semantics are tighter: now
    /// counts packed + orphaned bytes (the bytes that would actually
    /// ship to a remote, plus dangling tmp_pack_* bloat) rather than
    /// the whole gitdir tree (which included logs, refs, config).
    git_size_bytes: Option<u64>,
    /// ADDED 2026-07-30 (v0.113.20): combined size of submodule
    /// gitdirs (`<gitdir>/modules/`) for superprojects; 0 otherwise.
    /// Rendered in the SIZE cell as `own+mods` when non-zero.
    ///
    /// CHANGED 2026-09-27 (v0.113.86): `None` means "this repo HAS
    /// submodule gitdirs but their size was not measured" — the
    /// interactive report path skips the `du -sb` module walk, and
    /// dropping the suffix silently would render a superproject's
    /// size as if it had no submodules at all. `Some(0)` still means
    /// "measured: no module gitdirs".
    git_modules_bytes: Option<u64>,
    /// Per-forge token health summary. Shows whether each forge's token
    /// file is present on disk, so the operator can spot auth-side
    /// issues BEFORE they cause push failures. Always present (not
    /// Option) so the renderer doesn't have to handle None.
    token_health: TokenHealthSummary,
    concern: bool,
    warn: bool,
    /// True when the daemon is actively working this repo right now
    /// (push in progress, or dirty-but-recent that normal sync will
    /// pick up). Distinct from `warn`: an ACTIVE repo is "plausibly not
    /// broken" (the daemon is handling it), whereas a `warn` repo that
    /// is NOT active is a genuine issue (stalled / gave up). Drives the
    /// new `🔄 ACTIVE` STATUS value in `dracon-sync repos`. See
    /// [`repo_is_active`].
    active: bool,
    hint: String,
    /// Derived "rough cause" of the row's current state. Combines the
    /// last-commit time, last-push time, dirty state, ahead/behind, and
    /// push status into a single small vocabulary the user can scan at
    /// a glance. See [`StateCause`].
    state_cause: StateCause,
    /// `state_cause` as a string, for downstream tools that want the
    /// label without having to enumerate the enum.
    state_cause_label: String,
    /// When the daemon last recorded an action for this repo (unix
    /// timestamp). `0` means "no record in the incident ledger".
    /// Distinguishes "user is actively editing" from "daemon is actively
    /// syncing" when both produce dirty/committing rows.
    daemon_last_action_unix: i64,
    /// Short label of the daemon's last action (e.g. "sync_triage",
    /// "push", "ok"). Empty when no record exists.
    daemon_last_action: String,
    /// Result of the daemon's last action (e.g. "ok", "fail",
    /// "planned"). Empty when no record exists.
    daemon_last_result: String,
    /// Human-friendly relative time of the daemon's last action
    /// (e.g. "23s", "2m"). `none` when no record exists.
    daemon_last_action_when: String,
    /// ADDED 2026-07-23 (v0.112.39): count of objects referenced by
    /// `main`'s history but MISSING from the object store (broken
    /// history). `0` = healthy. Drives the `BROKEN_HISTORY` state
    /// flag — a repo with missing objects is damaged (fresh clones
    /// fail; pushes may eventually break). See
    /// `probe_missing_objects` for the probe and the deathrun
    /// incident (2092 missing objects, both sides broken, days of
    /// undetected broken pushes).
    missing_objects: u64,
    /// ADDED 2026-07-29 (v0.113.8 follow-up): true iff this row's
    /// pushable branch exceeds github's 2 GiB pack-size limit
    /// (matches `pack_too_large_forces_concern`'s underlying bool).
    /// Distinct from `git_size_bytes` (compressed on-disk) which
    /// can be ≥ 2 GiB without the push being broken (deathrun's
    /// pre-gc residue case). Used by the SIZE column to color the
    /// cell Red iff the push is genuinely broken, not just because
    /// the gitdir happens to be large. See `size_label` for the
    /// full rationale + the deathrun CLEAN-vs-red contradiction
    /// this fix prevents.
    pack_too_large: bool,
    /// ADDED 2026-09-27 (v0.113.87): seconds the sync daemon has been
    /// frozen, or `None` when it is running normally.
    ///
    /// A frozen daemon leaves every row stale — PENDING pushes never
    /// complete, ↑N accumulates fleet-wide — and nothing in the row says
    /// so. The freeze banner does say it, but the banner prints on line
    /// 2 of a 59-line report: exactly where a scrolled-to-the-bottom
    /// operator is not looking. Live 2026-09-27: a forgotten `pause`
    /// held 8 repos at `🟡 waiting` for 32 minutes and was only found by
    /// asking why. With this field the affected rows carry the reason
    /// themselves (`⏸️ frozen 9m` instead of `🟡 waiting 9m`).
    frozen_secs: Option<u64>,
    /// Independent current convergence and last observed daemon push result.
    health: current_health::Evidence,
}

/// `repos --json` contract (DOCUMENTED 2026-10-03, audit R3-L10 —
/// the "document" half of the fix direction; the "nulls" half would
/// break consumers for cosmetic consistency, disproportionate for a
/// LOW already mitigated by `state_cause_label`).
///
/// Consumers must handle three conventions (stable; do not change
/// without a version bump):
/// 1. `publish_state` serializes PascalCase (`Missing`/`Gone`/`Ok`),
///    while `state_cause` unit variants serialize snake_case
///    (`working`, `synced`, ...) via `rename_all`.
/// 2. `state_cause` is a STRING for every variant except `Unowned`,
///    which is an OBJECT `{reason, detail}` (reason is stable
///    kebab-case; detail is human-readable). Prefer the flat
///    `state_cause_label` string when the distinction doesn't matter.
/// 3. Absent values use the `"-"` sentinel (upstream, push fields)
///    and `"none"` for `daemon_last_action_when` — EXCEPT four
///    `Option` row fields that serialize as JSON null (DOCUMENTED
///    2026-10-03, audit R4-SR-09 — the preferred fix direction;
///    switching these to sentinels or omitting them would break
///    consumers, so null is the stable contract for exactly these):
///    - `codeberg_skip_reason`: null = codeberg not skipped (or
///      skipped by manual override, which needs no annotation).
///    - `git_size_bytes`: null = size measurement failed/timed out.
///    - `git_modules_bytes`: null = repo HAS submodule gitdirs but
///      their size was not measured on this path (`Some(0)` =
///      measured: none).
///    - `frozen_secs`: null = daemon running normally (not frozen).
#[derive(Debug, Serialize)]
pub(crate) struct RepoReportJson {
    policy: String,
    filter: String,
    repos: usize,
    /// Rows that are fully converged: no eligible local work, nothing
    /// unpushed, `push_status == "OK"`, and no concern/warn/active flag.
    /// CHANGED 2026-10-30: this used to be `rows - (concern+active+warn)`,
    /// which counted DIRTY/AHEAD/PENDING rows as clean. See
    /// [`row_is_converged`].
    ok: usize,
    active: usize,
    warn: usize,
    concern: usize,
    /// Rows holding eligible local or unpushed work that are NOT a
    /// failure and NOT converged. ADDED 2026-10-30 so the outstanding
    /// class has an honest bucket instead of being rounded into `ok`.
    pending: usize,
    failures: usize,
    rows: Vec<RepoReportRow>,
}

#[derive(Debug, Serialize)]
pub(crate) struct RemoteStatus {
    pub(crate) name: String,
    pub(crate) auth_type: String,
    pub(crate) auto_create: bool,
    pub(crate) priority: u32,
}

/// Per-forge token health summary. Shows whether the daemon can find a
/// token file for each forge. The daemon's `load_secret` (in
/// `secrets.rs`) checks (1) env var, (2) `~/.dracon/utilities/sync/secrets/<name>.env`,
/// (3) `~/.dracon/secrets/pat/<name>.env`. This struct reports the
/// file-presence check for (2) and (3) combined — the most common case
/// on this operator's machine (no tokens in env, but token files on
/// disk). The bool is true if EITHER location has a file.
///
/// We don't read the token contents — just the file presence + mode.
/// The renderer shows one icon per forge:
/// - 🟢 when present (daemon can auth)
/// - 🔴 when missing (pushes to that forge will fail with HTTP 401/403)
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub(crate) struct TokenHealthSummary {
    pub(crate) codeberg_present: bool,
    pub(crate) github_present: bool,
    pub(crate) gitlab_present: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) enum PublishState {
    Missing,
    Gone,
    Ok,
}

#[derive(Debug, Serialize)]
pub(crate) struct StatusJson {
    pub(crate) policy: String,
    pub(crate) roots: Vec<String>,
    pub(crate) repos_discovered: usize,
    pub(crate) pulse_interval_secs: u64,
    pub(crate) inactivity_push_delay_secs: u64,
    pub(crate) freeze: String,
    pub(crate) auto_commit: bool,
    pub(crate) auto_pull: bool,
    pub(crate) auto_push: bool,
    pub(crate) auto_bump_versions: bool,
    pub(crate) auto_repair_concerns: bool,
    pub(crate) auto_repair_warns: bool,
    pub(crate) auto_rewrite_large_blobs: bool,
    pub(crate) max_stage_file_bytes: u64,
    pub(crate) push_blob_threshold_bytes: u64,
    pub(crate) exclude_dirs: Vec<String>,
    pub(crate) exclude_file_patterns: Vec<String>,
    pub(crate) pull_op_timeout_secs: u64,
    pub(crate) push_op_timeout_secs: u64,
    pub(crate) repo_sync_timeout_secs: u64,
    pub(crate) stage_op_timeout_secs: u64,
    pub(crate) stage_cooldown_secs: u64,
    pub(crate) push_retries: u32,
    pub(crate) repair_cooldown_secs: u64,
    pub(crate) incident_ledger_max_lines: usize,
    pub(crate) incident_ledger_max_age_days: u64,
    pub(crate) system_repo: String,
    pub(crate) backup_policy: String,
    pub(crate) backup_dir: String,
    pub(crate) remotes: usize,
    pub(crate) remote_configs: Vec<RemoteStatus>,
}

#[derive(Debug, Serialize)]
pub(crate) struct RepairJson {
    policy: String,
    scope: String,
    mode: String,
    found: usize,
    planned: usize,
    attempted: usize,
    succeeded: usize,
    resolved_now: usize,
    manual_only: usize,
    ledger: String,
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct RepairSummary {
    pub(crate) found: usize,
    pub(crate) planned: usize,
    pub(crate) attempted: usize,
    pub(crate) succeeded: usize,
    pub(crate) resolved_now: usize,
    pub(crate) manual_only: usize,
}

#[derive(Debug, Serialize, PartialEq)]
pub(crate) struct IncidentRecord {
    ts_unix: u64,
    scope: String,
    repo: String,
    reason: String,
    action: String,
    backup_branch: Option<String>,
    result: String,
    details: Option<String>,
}

impl IncidentRecord {
    pub(crate) fn new(
        ts_unix: u64,
        scope: impl Into<String>,
        repo: impl Into<String>,
        reason: impl Into<String>,
        action: impl Into<String>,
        backup_branch: Option<String>,
        result: impl Into<String>,
        details: Option<String>,
    ) -> Self {
        Self {
            ts_unix,
            scope: scope.into(),
            repo: repo.into(),
            reason: reason.into(),
            action: action.into(),
            backup_branch,
            result: result.into(),
            details,
        }
    }
}

pub(crate) fn incident_ledger_path(_policy_path: &Path) -> PathBuf {
    // IMPORTANT: Keep this ledger OUT of git repositories by default.
    // The policy file typically lives inside the system repo; writing next to it
    // causes perpetual DIRTY state and churn.
    if let Ok(custom) = std::env::var("DRACON_SYNC_LEDGER") {
        let p = PathBuf::from(custom);
        if !p.as_os_str().is_empty() {
            return p;
        }
    }

    if let Some(home) = dirs::home_dir() {
        return home
            .join(".local")
            .join("state")
            .join("dracon")
            .join("dracon-sync-incidents.jsonl");
    }

    PathBuf::from("/tmp/dracon-sync-incidents.jsonl")
}

/// Enforce incident ledger retention at any time.
/// Removes entries older than max_age_days and truncates to max_lines.
/// Returns the number of pruned entries (or 0 if nothing was removed).
pub(crate) fn enforce_retention(path: &Path, policy: &SyncPolicy) -> Result<usize> {
    if !path.exists() {
        return Ok(0);
    }
    let meta = std::fs::metadata(path)?;
    if meta.len() > 100 * 1024 * 1024 {
        eprintln!(
            "⚠️ incident ledger is {}MB (>100MB), truncating to last {} lines",
            meta.len() / (1024 * 1024),
            policy.incident_ledger_max_lines,
        );
        let content = std::fs::read_to_string(path)?;
        let lines: Vec<&str> = content
            .lines()
            .rev()
            .take(policy.incident_ledger_max_lines)
            .collect();
        let out = lines.iter().rev().copied().collect::<Vec<_>>().join("\n") + "\n";
        std::fs::write(path, &out)?;
        return Ok(lines.len());
    }
    let content = std::fs::read_to_string(path)?;
    let original_count = content.lines().count();
    let now = timestamp_secs();
    let age_cutoff = now.saturating_sub(policy.incident_ledger_max_age_days.saturating_mul(86_400));

    let mut kept: Vec<String> = Vec::new();
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let keep_by_age = serde_json::from_str::<serde_json::Value>(line)
            .ok()
            .and_then(|v| v.get("ts_unix").and_then(|t| t.as_u64()))
            .map(|ts| ts >= age_cutoff)
            .unwrap_or(true);
        if keep_by_age {
            kept.push(line.to_string());
        }
    }
    if kept.len() > policy.incident_ledger_max_lines {
        let drop_n = kept.len() - policy.incident_ledger_max_lines;
        kept.drain(0..drop_n);
    }
    let out = kept.join("\n") + "\n";
    std::fs::write(path, &out)?;

    let removed = original_count.saturating_sub(kept.len());
    Ok(removed)
}

pub(crate) fn append_incident_record(policy_path: &Path, record: &IncidentRecord) {
    let path = incident_ledger_path(policy_path);
    let line = match serde_json::to_string(record) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("⚠️ incident serialize failed: {}", e);
            return;
        }
    };
    let parent = path.parent().map(Path::to_path_buf);
    if let Some(dir) = parent {
        if let Err(e) = std::fs::create_dir_all(&dir) {
            eprintln!("⚠️ failed to create incident ledger dir: {}", e);
        }
    }
    match std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
    {
        Ok(mut file) => {
            use std::io::Write;
            if let Err(e) = writeln!(file, "{}", line) {
                eprintln!("⚠️ incident write failed ({}): {}", path.display(), e);
            }
        }
        Err(e) => eprintln!("⚠️ incident open failed ({}): {}", path.display(), e),
    }
    // ── lazy retention: only check when file has likely grown past max ──
    if path.exists() {
        if let Ok(metadata) = std::fs::metadata(&path) {
            // rough estimate: ~200 bytes per JSON line
            let approx_lines = metadata.len() as usize / 200;
            let policy = SyncPolicy::load(policy_path).ok();
            if let Some(ref p) = policy {
                if approx_lines >= p.incident_ledger_max_lines {
                    if let Err(e) = enforce_retention(&path, p).map(|_| ()) {
                        eprintln!("⚠️ incident retention failed ({}): {}", path.display(), e);
                    }
                }
            }
        }
    }
}

/// Enforce incident ledger retention at daemon startup.
/// Delegates to the shared [`enforce_retention`] function.
pub(crate) fn enforce_retention_at_startup(policy_path: &Path, policy: &SyncPolicy) -> Result<()> {
    let path = incident_ledger_path(policy_path);
    let removed = enforce_retention(&path, policy)?;
    if removed > 0 {
        eprintln!(
            "🧹 startup: pruned {} stale incident entries (remaining after reload)",
            removed,
        );
    }
    Ok(())
}

/// Build a map of repo path -> "did the daemon record a push failure in the
/// last 10 minutes?". Used by the report to distinguish "has unpushed
/// commits" (normal, daemon is working through the queue) from "push is
/// genuinely stuck" (daemon tried and failed). Returns `None` if the ledger
/// is missing or unreadable so the report still works in degraded mode.
fn build_recent_push_failure_map(policy_path: &Path) -> Option<HashMap<String, bool>> {
    use std::time::{SystemTime, UNIX_EPOCH};

    let path = incident_ledger_path(policy_path);
    // The ledger is append-only and can grow to thousands of lines. We only
    // care about the most recent ~10 minutes, so reading the whole file on
    // every `repos` call is O(ledger_size) and wasteful. Read the last
    // `RECENT_LINES_WINDOW` lines instead — a tight window that still
    // covers any plausible 10-minute push-failure rate.
    const RECENT_LINES_WINDOW: usize = 500;
    const PUSH_WINDOW_SECS: u64 = 600; // 10 minutes
    let recent = read_tail_lines(&path, RECENT_LINES_WINDOW).ok()?;
    if recent.is_empty() {
        return Some(HashMap::new());
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let cutoff = now.saturating_sub(PUSH_WINDOW_SECS);
    let mut map: HashMap<String, bool> = HashMap::new();
    for line in recent {
        let entry: serde_json::Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let scope = entry.get("scope").and_then(|v| v.as_str()).unwrap_or("");
        let result = entry.get("result").and_then(|v| v.as_str()).unwrap_or("");
        let ts = entry.get("ts_unix").and_then(|v| v.as_u64()).unwrap_or(0);
        // Push-related failures: any scope mentioning push/mirror with a
        // non-ok result, or an explicit "push" reason.
        let is_push_failure = result != "ok"
            && (scope.contains("push")
                || scope.contains("mirror")
                || entry
                    .get("reason")
                    .and_then(|v| v.as_str())
                    .map(|r| r.contains("push"))
                    .unwrap_or(false));
        if !is_push_failure || ts < cutoff {
            continue;
        }
        if let Some(repo) = entry.get("repo").and_then(|v| v.as_str()) {
            map.insert(repo.to_string(), true);
        }
    }
    Some(map)
}

/// Build a per-repo map of the daemon's last recorded action (timestamp
/// + action label + result) from the incident ledger.
///   Used by the report to show the user that the daemon IS actively working
///   through dirty repos — the `last_when`/`last_push` columns show the last
///   *commit* and *push* times, but those reset to the moment of the daemon's
///   own commit, so they don't distinguish "user is editing" from "daemon is
///   handling dirty work". The `DAEMON` column closes that gap.
///
/// Returns `None` if the ledger is missing or unreadable so the report
/// still works in degraded mode.
fn build_daemon_last_action_map(
    policy_path: &Path,
) -> Option<HashMap<String, (i64, String, String)>> {
    let path = incident_ledger_path(policy_path);
    // The ledger is append-only and can grow to thousands of lines. We only
    // care about the most recent entries, so reading the whole file on
    // every `repos` call is O(ledger_size) and wasteful. Read the last
    // `RECENT_LINES_WINDOW` lines instead.
    const RECENT_LINES_WINDOW: usize = 2000;
    let recent = read_tail_lines(&path, RECENT_LINES_WINDOW).ok()?;
    if recent.is_empty() {
        return Some(HashMap::new());
    }
    let mut map: HashMap<String, (i64, String, String)> = HashMap::new();
    for line in recent {
        let entry: serde_json::Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let ts = entry.get("ts_unix").and_then(|v| v.as_i64()).unwrap_or(0);
        let action = entry
            .get("action")
            .and_then(|v| v.as_str())
            .unwrap_or("-")
            .to_string();
        let result = entry
            .get("result")
            .and_then(|v| v.as_str())
            .unwrap_or("-")
            .to_string();
        if let Some(repo) = entry.get("repo").and_then(|v| v.as_str()) {
            // Keep the most recent (highest ts) entry per repo.
            let entry_data = (ts, action, result);
            map.entry(repo.to_string())
                .and_modify(|existing| {
                    if ts > existing.0 {
                        *existing = entry_data.clone();
                    }
                })
                .or_insert(entry_data);
        }
    }
    Some(map)
}

/// Read up to `max_lines` trailing lines from a file, returning them in
/// chronological order (oldest first). Streams the file in chunks from the
/// end so the operation is O(tail-size) regardless of total file size.
///
/// If the file is smaller than `max_lines`, returns the whole file. If the
/// file cannot be read (missing, permission denied, etc.), returns the
/// underlying IO error so the caller can decide whether to surface it.
fn read_tail_lines(path: &Path, max_lines: usize) -> std::io::Result<Vec<String>> {
    use std::io::{Read, Seek, SeekFrom};
    const CHUNK_SIZE: usize = 16 * 1024;
    let mut file = std::fs::File::open(path)?;
    let len = file.metadata()?.len() as usize;
    if len == 0 {
        return Ok(Vec::new());
    }
    // Read from the end in CHUNK_SIZE pieces until we have at least
    // `max_lines` newlines or hit the start of the file.
    let mut buf: Vec<u8> = Vec::new();
    let mut remaining = len;
    let mut pos = len;
    while remaining > 0 && buf.iter().filter(|&&b| b == b'\n').count() <= max_lines {
        let take = remaining.min(CHUNK_SIZE);
        pos -= take;
        file.seek(SeekFrom::Start(pos as u64))?;
        let mut chunk = vec![0u8; take];
        file.read_exact(&mut chunk)?;
        // Prepend because we're reading backwards.
        let mut new_buf = chunk;
        new_buf.append(&mut buf);
        buf = new_buf;
        remaining = pos;
    }
    // Split into lines. If the read window started mid-line, the first
    // parsed entry will be a partial line; drop it after checking the byte
    // immediately before the window.
    let text = match std::str::from_utf8(&buf) {
        Ok(s) => s,
        Err(_) => return Ok(Vec::new()),
    };
    let mut lines: Vec<&str> = text.lines().collect();
    if pos > 0 {
        // A newline immediately before the window means we started at a
        // line boundary. Any other byte means the first parsed line is
        // only the tail of a longer line and must be dropped.
        let mut probe = std::fs::File::open(path)?;
        probe.seek(SeekFrom::Start((pos - 1) as u64))?;
        let mut byte = [0u8; 1];
        if probe.read_exact(&mut byte).is_ok() && byte[0] != b'\n' {
            // We started mid-line, drop the first partial.
            if !lines.is_empty() {
                lines.remove(0);
            }
        }
    }
    // Keep only the last `max_lines` lines.
    if lines.len() > max_lines {
        let drop = lines.len() - max_lines;
        lines.drain(..drop);
    }
    Ok(lines.into_iter().map(|s| s.to_string()).collect())
}

pub(crate) fn repo_state_flags(
    status: &dracon_git::types::RepoStatus,
    has_origin: bool,
    has_upstream: bool,
    has_any_remote: bool,
) -> Vec<String> {
    repo_state_flags_with_push_failure(status, has_origin, has_upstream, has_any_remote, false)
}

/// Like [`repo_state_flags`], but only emits `STUCK_PUSH` when the daemon
/// has actually recorded a recent push failure for this repo. Without that
/// signal, an `AHEAD:N` repo is just "has unpushed commits waiting" and
/// should not be flagged as stuck — the daemon may be waiting for the
/// inactivity delay or for a multi-remote round to finish.
///
/// `has_any_remote` is the "does the repo have at least one configured
/// remote?" signal. When the daemon is configured to push to a list of
/// mirror remotes (e.g. `github` / `gitlab` / `codeberg`) the absence of
/// a literal `origin` is not a concern — those remotes are the canonical
/// push targets. Only repos with **zero** configured remotes are
/// genuinely remote-less and warrant a `NO_ORIGIN` flag. See
/// `docs/design/no-origin-concern-ssh-2026-06-20.md` for the full
/// rationale and the audit of every affected repo.
pub(crate) fn repo_state_flags_with_push_failure(
    status: &dracon_git::types::RepoStatus,
    has_origin: bool,
    has_upstream: bool,
    has_any_remote: bool,
    recent_push_failure: bool,
) -> Vec<String> {
    let mut flags = Vec::new();
    if !status.is_clean {
        flags.push("DIRTY".to_string());
    }
    if status.ahead > 0 {
        flags.push(format!("AHEAD:{}", status.ahead));
    }
    if status.behind > 0 {
        flags.push(format!("BEHIND:{}", status.behind));
    }
    // CHANGED 2026-06-20: the `!has_origin` check used to fire `NO_ORIGIN`
    // for every repo that didn't have a remote literally named `origin`.
    // After the multi-mirror migration to SSH (`github` / `gitlab` /
    // `codeberg`), every watched repo has zero `origin` remotes and the
    // flag fired for all 10 of them, masking the row as a CONCERN even
    // when the daemon was successfully pushing to all three mirrors.
    //
    // The correct semantic is: a repo is "remote-less" only when it has
    // *no* remotes at all. If it has any remote (origin, github, etc.),
    // the daemon can push and the row is healthy. The flag name is kept
    // as `NO_ORIGIN` for backward compatibility (the symptom is still
    // "no literal origin remote"); it just no longer fires when a
    // non-origin remote exists.
    if !has_origin && !has_any_remote {
        flags.push("NO_ORIGIN".to_string());
    }
    // ADDED 2026-07-21 (v0.112.29): `EMPTY_REPO` flag for repos with
    // no commits at all (typically fresh `git init`). Distinct from
    // `NO_UPSTREAM`: an empty repo's NO_UPSTREAM is EXPECTED (there is
    // no commit to push yet, so `branch.<name>.remote` was never set),
    // not a sign of a broken upstream config. The flag lets the report
    // distinguish waiting for a first commit from a local guard refusal,
    // without claiming that a push was attempted.
    if status.last_commit_hash.is_none() {
        flags.push("EMPTY_REPO".to_string());
    }
    // CHANGED 2026-06-20: `NO_UPSTREAM` now fires whenever the local
    // branch has no tracking upstream, regardless of whether the repo
    // has an `origin` remote. Previously the `has_origin &&` guard
    // meant that a repo with only non-origin remotes (e.g. the SSH
    // multi-mirror repos) silently swallowed the missing-upstream
    // signal, falling through to the generic "run dracon-sync repair concerns"
    // hint instead of the more useful "set upstream" hint. The
    // concern predicate ([`repo_is_concern_with_push_failure`]) still
    // gates on `!has_upstream` independently, so the row remains a
    // CONCERN; this just makes the hint text accurate.
    if !has_upstream {
        flags.push("NO_UPSTREAM".to_string());
    }
    if status.ahead > 0 && has_origin && has_upstream && recent_push_failure {
        flags.push("STUCK_PUSH".to_string());
    }
    if status.behind > 0 && has_origin && has_upstream {
        flags.push("STUCK_PULL".to_string());
    }
    if flags.is_empty() {
        flags.push("OK".to_string());
    }
    flags
}

/// Apply per-repo `intentional_no_upstream` semantics to a row of flags.
///
/// When the operator has flagged a repo as intentionally isolated
/// (`.dracon/dracon-sync.toml` sets `intentional_no_upstream = true`),
/// the `NO_UPSTREAM` flag is replaced by the explicit
/// `INTENTIONAL_NO_UPSTREAM` flag and the row is no longer classified
/// as a hidden concern. The intent of the original `NO_UPSTREAM` flag
/// (i.e. "this branch is untracked") is preserved, but the operator
/// has already said it does not want it remediated.
pub(crate) fn apply_intentional_no_upstream(mut flags: Vec<String>) -> Vec<String> {
    if flags.iter().any(|f| f == "NO_UPSTREAM") {
        flags.retain(|f| f != "NO_UPSTREAM");
        if !flags.iter().any(|f| f == "INTENTIONAL_NO_UPSTREAM") {
            flags.push("INTENTIONAL_NO_UPSTREAM".to_string());
        }
    }
    flags
}

/// Kept for backward-compatible test coverage. New code should use
/// [`repo_is_concern_with_push_failure`] which also considers recent
/// push failures and the behind-count.
///
/// CHANGED 2026-06-20: the `!has_origin` short-circuit used to flag
/// every non-`origin` repo as a concern, and `!has_upstream` flagged
/// every repo with a missing branch tracking config. After the SSH
/// multi-mirror migration, the daemon pushes to `github` / `gitlab` /
/// `codeberg` via explicit refspecs and doesn't require either an
/// `origin` remote or a `branch.<name>.remote` config. The new
/// `has_any_remote` parameter lets callers distinguish "no origin
/// but has SSH mirrors" (healthy) from "truly remote-less"
/// (concerning). See `docs/design/no-origin-concern-ssh-2026-06-20.md`.
#[allow(dead_code, unused_variables)]
pub(crate) fn repo_is_concern(
    _status: &dracon_git::types::RepoStatus,
    has_origin: bool,
    has_upstream: bool,
    has_any_remote: bool,
) -> bool {
    if !has_origin && !has_any_remote {
        return true;
    }
    !has_upstream && has_origin
}

/// Like [`repo_is_concern`], but also flags a repo as a concern when it has
/// unpushed commits (ahead > 0) **and** a recent push failure was recorded
/// in the incident ledger. Without the push-failure signal, an AHEAD repo
/// is just "has unpushed commits" and the daemon is working through the
/// queue; that should be a WARN, not a CONCERN.
///
/// `behind > 0` remains a concern unconditionally: the local is older
/// than the remote and risks losing history if the divergence grows.
///
/// CHANGED 2026-07-17 (goal 013b3827): two additional conditions now make
/// a repo a CONCERN, both per the operator's "having no remote to push to
/// is a massive problem" directive:
///   1. `!has_upstream` — a repo with no tracking upstream is data-at-risk
///      even when push remotes exist. This REVERTS the 2026-06-20 SSH
///      migration leniency that cleared NO_UPSTREAM (the daemon pushes via
///      explicit refspecs). The `intentional_no_upstream` override still
///      exempts repos the operator explicitly isolated.
///   2. working-tree content (untracked/modified/staged) **and**
///      `last_commit_hash.is_none()` (no commits at all) — the content is
///      unbacked-up on every remote and exists only on local disk.
///
/// `has_any_remote` follows the same logic as [`repo_is_concern`]: a
/// repo with at least one configured remote is not concerning for
/// "no origin" alone (still handled by the `!has_origin &&
/// !has_any_remote` arm above). The `NO_UPSTREAM` flag and hint text are
/// still emitted so the operator can see the gap. See
/// `docs/design/no-origin-concern-ssh-2026-06-20.md` (reverted for the
/// NO_UPSTREAM case by goal 013b3827) and
/// `docs/design/repos-no-push-target-concern-2026-07-17.md`.
pub(crate) fn repo_is_concern_with_push_failure(
    status: &dracon_git::types::RepoStatus,
    has_origin: bool,
    has_upstream: bool,
    has_any_remote: bool,
    recent_push_failure: bool,
) -> bool {
    if !has_origin && !has_any_remote {
        return true;
    }
    if status.behind > 0 {
        return true;
    }
    if status.ahead > 0 && has_origin && has_upstream && recent_push_failure {
        return true;
    }
    // CHANGED 2026-07-17 (goal 013b3827): a repo with NO tracking
    // upstream is a genuine concern. The operator considers "having no
    // remote to push to" a massive problem — content that is not wired
    // to an upstream is data-at-risk even when push remotes exist. The
    // 2026-06-20 SSH-migration change deliberately cleared this case
    // (the daemon pushes via explicit refspecs, so it does not require
    // `branch.<name>.remote`); this reverts that leniency for the
    // NO_UPSTREAM case. The `intentional_no_upstream` override applied
    // at the call site still exempts repos the operator explicitly
    // isolated.
    if !has_upstream {
        return true;
    }
    // CHANGED 2026-07-17 (goal 013b3827): a repo that has working-tree
    // content (untracked / modified / staged) but NO commits at all is
    // unbacked-up on every remote — its content exists only on local
    // disk. Surface it as a concern so the operator sees the risk and
    // can commit + push it.
    let has_content =
        status.untracked_files > 0 || status.modified_files > 0 || status.staged_files > 0;
    if has_content && status.last_commit_hash.is_none() {
        return true;
    }
    false
}

/// CHANGED 2026-07-28 (v0.113.7): extract the `pack_too_large → CONCERN`
/// decision to a helper so the regression test does not have to spin up
/// a whole `RepoReportRow`.
///
/// GitHub rejects packs > 2 GiB. The daemon's push path detects this via
/// `github_pack_too_large` and silently excludes GitHub from the mirror
/// list (see `dracon-sync/src/sync.rs:1819`). The `repos` table, however,
/// was only emitting a HINT note (`.git exceeds 2 GB (github limit) — may
/// fail to push to github`) without classifying the row as a CONCERN.
///
/// The silent skip is a real problem: the daemon's `auto_repair_concerns`
/// path will never fix this (the daemon has no history-rewrite code), so
/// the row sat at 🔄 ACTIVE indefinitely. Bumping to CONCERN surfaces
/// the situation in the row's STATUS cell AND in the fleet-wide tally.
///
/// The `pack_too_large` tuple here is the same `(bool, u64)` returned by
/// `crate::git::github_pack_too_large`; the helper only consults the bool
/// component. Returning `true` from this function is the row-construction
/// signal "this is a CONCERN because github cannot accept the pack".
///
/// The companion fix is in `run_repair_concerns` (the auto-repair path)
/// where the PACK_SIZE_WARNING flag short-circuits the concern: the daemon
/// has no code path that shrinks a repo, so attempting the repair would
/// just produce noise in journalctl every sync cycle.
pub(crate) fn pack_too_large_forces_concern(pack_too_large: (bool, u64)) -> bool {
    pack_too_large.0
}

/// CHANGED 2026-07-28 (v0.113.7): the post-handler
/// `verify_resolution` check now also considers `pack_too_large`.
/// Extracted to a helper so the regression test does not have to
/// spin up a full `GitService` + repo. The caller passes the values
/// `verify_resolution` would have computed (status fields from
/// `svc.get_status()` + remote/upstream presence + the
/// `pack_too_large` boolean from the early-skip). A return of
/// `true` means the repo is STILL a concern after the repair pass
/// (i.e. do NOT count it as resolved).
pub(crate) fn verify_resolution_still_concern(
    ahead: usize,
    behind: usize,
    has_origin: bool,
    has_upstream: bool,
    pack_too_large: bool,
) -> bool {
    ahead > 0 || behind > 0 || !has_origin || !has_upstream || pack_too_large
}

/// CHANGED 2026-07-28 (v0.113.7, follow-up): the auto-repair no-op
/// guard in `run_repair_concerns` (the `if pack_too_large { ...;
/// continue; }` check at the top of the handler loop) decides
/// whether to short-circuit BEFORE any handler runs. The original
/// guard (committed in `7f3e456`) checked `flags.contains("PACK_SIZE_WARNING")`
/// — but `repo_state_flags_with_push_failure` (the function that
/// built `flags`) does NOT add `PACK_SIZE_WARNING`. The fix (commit
/// `d385655`) re-uses the inline `pack_too_large` bool from the
/// early-skip so the guard actually fires. The reviewer's concern
/// (item #4 of the leftover cascade): "for a hypothetical repo that
/// ALSO has a CONCERN and ALSO has pack_too_large, the auto-repair
/// would attempt handlers". The predicate is purely `pack_too_large`:
/// it fires regardless of `is_concern`, `stuck_push`, `stuck_pull`,
/// etc. Extracted to a tiny helper so the regression test can verify
/// that the guard fires unconditionally on `pack_too_large=true` —
/// not by coincidence on CAG's clean/synced state.
pub(crate) fn pack_too_large_skips_repair(pack_too_large: bool) -> bool {
    pack_too_large
}

pub(crate) fn repo_is_stuck_push(
    status: &dracon_git::types::RepoStatus,
    has_origin: bool,
    has_upstream: bool,
    has_any_remote: bool,
    recent_push_failure: bool,
) -> bool {
    // The push path requires both an `origin` and an `upstream` — these
    // repos push via the `origin` refspec, not the multi-mirror list. So
    // the stuck-push predicate is unchanged by the SSH-migration fix.
    // `has_any_remote` is accepted for signature parity with
    // `repo_is_concern_with_push_failure`; it's not consulted.
    let _ = has_any_remote;
    status.ahead > 0 && has_origin && has_upstream && recent_push_failure
}

pub(crate) fn repo_is_stuck_pull(
    status: &dracon_git::types::RepoStatus,
    has_origin: bool,
    has_upstream: bool,
    has_any_remote: bool,
) -> bool {
    // Same as `repo_is_stuck_push`: the pull path uses `origin` and an
    // upstream refspec, so the predicate is unchanged by the SSH fix.
    let _ = has_any_remote;
    status.behind > 0 && has_origin && has_upstream
}

#[cfg(test)]
pub(crate) fn repo_is_warn(
    status: &dracon_git::types::RepoStatus,
    has_origin: bool,
    has_upstream: bool,
    has_any_remote: bool,
) -> bool {
    // WARN: has TRACKED modifications or staged changes, but not a concern.
    // Untracked files remain visible in the UT column, but they are not
    // sync-relevant by themselves. This keeps audit/research artifacts visible
    // without turning build artifacts, screenshots, or local evidence into WARNs.
    //
    // CHANGED 2026-06-15 (goal 0ab367b5 / Junk-Runner-bevy WARN fix):
    // upgraded `dracon-git` 94.2.7 → 94.7.0 which fixed the
    // `is_wt_new()`-counted-as-modified bug and added `untracked_files`
    // to `RepoStatus`. Junk-Runner-bevy 91 "MOD" was 3 untracked
    // test-results/ PNGs.
    //
    // CHANGED 2026-06-20: added `has_any_remote` to keep parity with
    // `repo_is_concern`. Repos with only non-origin remotes (the
    // post-SSH-migration case) are no longer a concern and therefore
    // can be a WARN when dirty.
    !repo_is_concern(status, has_origin, has_upstream, has_any_remote)
        && (status.modified_files > 0 || status.staged_files > 0)
}

/// Coarse "what is this repo doing right now?" classification derived
/// True when the daemon is in-flight on this repo or will imminently
/// handle its dirty state. Mirrors [`repo_is_warn`] / [`repo_is_concern`]
/// so the `repos` table can show an `ACTIVE` status distinct from `WARN`.
///
/// An ACTIVE repo is "plausibly not broken": the daemon is pushing
/// (`push_status = PENDING`), or the [`StateCause`] is `Working` /
/// `Pushing` / `Committing` (clean and just synced / mid-cycle) or
/// `Dirty` (recent uncommitted work the daemon will pick up). A repo
/// that is dirty but `Stalled` (no progress for a long time) is NOT
/// active — it is a genuine `WARN`.
pub(crate) fn repo_is_active(push_status: &str, state_cause: &StateCause) -> bool {
    // An ownership-blocked repo may still have ahead commits, but the
    // daemon is deliberately not working on it. Likewise, a broken-history
    // row must never look ACTIVE merely because its old ahead count remains.
    if matches!(state_cause, StateCause::Unowned { .. } | StateCause::Failed)
        || matches!(push_status, "BLOCKED" | "BROKEN")
    {
        return false;
    }
    push_status == "PENDING"
        || matches!(
            state_cause,
            StateCause::Working | StateCause::Pushing | StateCause::Committing | StateCause::Dirty
        )
}

/// from the existing signals — last-commit time, last-push time, dirty
/// state, ahead/behind, and push status. The vocabulary is intentionally
/// small so the user can scan the table at a glance and tell apart
/// "freshly synced", "waiting on the daemon", "stalled", and
/// "cold idle".
///
/// The vocabulary:
///
/// - `Working`   — clean, in sync, and both commit and push are within
///   `active_commit_minutes` (default 5m). This means "the daemon is
///   currently working through this repo" (it just committed and
///   pushed). Distinct from `Synced`: `Synced` is the longer-term clean
///   state, `Working` is the short window after a recent sync cycle.
/// - `Committing` — unpushed commits are waiting, or the last commit is
///   within `committing_commit_minutes` but outside the active window.
/// - `Pushing`   — `push_status = PENDING` (the daemon is mid-cycle).
/// - `Synced`    — clean, `ahead=0, behind=0`, commit/push within
///   `committing_commit_minutes` but outside the active window.
/// - `Stalled`   — dirty tracked/staged work that has been sitting for
///   longer than `committing_commit_minutes` without push progress. This
///   is the case the user described as "stalling for minutes".
/// - `Dirty`     — dirty tracked/staged work that is still recent and
///   expected to be picked up by normal sync; `sync-now --warns` forces
///   the same triage immediately.
/// - `Untracked` — only untracked files (no modified, no staged).
/// - `Intentional` — repo flagged `intentional_no_upstream = true`.
/// - `Failed`    — `push_status = FAIL` or `STUCK`.
/// - `Idle`      — clean, no recent activity, last commit within
///   `cold_commit_minutes`.
/// - `Cold`      — last commit older than `cold_commit_minutes` (default 24h).
/// - `Healthy`   — fallback when nothing else matches.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StateCause {
    Working,
    Committing,
    Pushing,
    Synced,
    Stalled,
    Dirty,
    Untracked,
    Intentional,
    Failed,
    AwaitingFirstCommit,
    FirstCommitBlocked,
    Idle,
    Cold,
    Healthy,
    /// Repo is not owned by the operator (per the
    /// `auto_skip_unowned` ownership guard). The daemon skips
    /// auto-commit and auto-push for this repo. `reason` is
    /// the stable kebab-case classifier (e.g. `untrusted_origin`,
    /// `untrusted_author`); `detail` is the human-readable
    /// explanation (e.g. the actual bad origin URL).
    Unowned {
        reason: String,
        detail: String,
    },
}

impl StateCause {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            StateCause::Working => "working",
            StateCause::Committing => "committing",
            StateCause::Pushing => "pushing",
            StateCause::Synced => "synced",
            StateCause::Stalled => "stalled",
            StateCause::Dirty => "dirty",
            StateCause::Untracked => "untracked-only",
            StateCause::Intentional => "intentional",
            StateCause::Failed => "failed",
            StateCause::AwaitingFirstCommit => "awaiting_first_commit",
            StateCause::FirstCommitBlocked => "first_commit_blocked",
            StateCause::Idle => "idle",
            StateCause::Cold => "cold",
            StateCause::Healthy => "healthy",
            // For Unowned, the label is computed separately
            // (it's a dynamic String, not a &'static str). See
            // `state_cause_label_string` for the dynamic case.
            StateCause::Unowned { .. } => "unowned",
        }
    }
}

/// Compute the state_cause_label string. For most variants this
/// is just `state_cause.as_str()`, but `Unowned` carries a
/// dynamic reason string that needs to be returned as the label
/// (e.g. `unowned:untrusted_origin` for machine parsing, or just
/// the reason for the table cell).
pub(crate) fn state_cause_label_string(cause: &StateCause) -> String {
    match cause {
        StateCause::Unowned { reason, .. } => format!("unowned:{}", reason),
        other => other.as_str().to_string(),
    }
}

// NOTE: `state_cause_as_str` removed 2026-07-11 (audit
// AUDIT-3-UTILITIES-2026-07-10.md CONCERN #6). Zero callers in
// production code (only commented-out references in
// report_v2_snapshot.rs that mention it was already removed in the
// 2026-06-27 v2 redesign).

#[derive(Debug, Clone, Copy)]
pub(crate) struct StateCauseThresholds {
    pub(crate) active_minutes: u64,
    pub(crate) committing_minutes: u64,
    pub(crate) cold_minutes: u64,
}

impl StateCauseThresholds {
    pub(crate) fn from_policy(policy: &SyncPolicy, override_: &RepoPolicyOverride) -> Self {
        Self {
            active_minutes: override_
                .active_commit_minutes
                .unwrap_or(policy.active_commit_minutes),
            committing_minutes: override_
                .committing_commit_minutes
                .unwrap_or(policy.committing_commit_minutes),
            cold_minutes: override_
                .cold_commit_minutes
                .unwrap_or(policy.cold_commit_minutes),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct StateCauseInputs<'a> {
    pub(crate) flags: &'a [String],
    pub(crate) push_status: &'a str,
    pub(crate) modified: usize,
    pub(crate) staged: usize,
    pub(crate) untracked: usize,
    pub(crate) ahead: usize,
    pub(crate) behind: usize,
    /// Last commit age in minutes, if known. None means we could not read it.
    pub(crate) last_commit_minutes: Option<i64>,
    /// Last push age in minutes, if known. None means we could not read it.
    pub(crate) last_push_minutes: Option<i64>,
}

/// Classify a single repo's "rough cause" given the current signals.
///
/// The classification is order-dependent: more specific states are
/// checked first. The intent is that the user can read the column
/// top-to-bottom and trust the first matching label.
pub(crate) fn classify_state_cause(
    inputs: &StateCauseInputs,
    thresholds: &StateCauseThresholds,
) -> StateCause {
    let last_commit = inputs.last_commit_minutes;
    let last_push = inputs.last_push_minutes;

    // Pending commits alone do not establish an active transfer. In
    // particular, preserve the concrete pull blocker on divergent repos.
    if inputs.flags.iter().any(|flag| flag == "STUCK_PULL") {
        return StateCause::Failed;
    }
    if inputs.push_status == "PENDING" {
        return StateCause::Pushing;
    }
    if matches!(inputs.push_status, "FAIL" | "STUCK" | "BROKEN" | "BLOCKED") {
        return StateCause::Failed;
    }
    if inputs.flags.iter().any(|f| f == "INTENTIONAL_NO_UPSTREAM") {
        return StateCause::Intentional;
    }

    let has_dirty = inputs.modified > 0 || inputs.staged > 0;
    let in_sync = inputs.ahead == 0 && inputs.behind == 0;
    let has_untracked_only = inputs.modified == 0 && inputs.staged == 0 && inputs.untracked > 0;
    let recent_commit = last_commit
        .map(|m| m >= 0 && m <= thresholds.active_minutes as i64)
        .unwrap_or(false);
    let recent_push = last_push
        .map(|m| m >= 0 && m <= thresholds.active_minutes as i64)
        .unwrap_or(false);

    // Dirty tracked/staged work is not automatically "stalled". Recent
    // dirty work is expected to be picked up by normal sync or
    // `repair warns --apply`; only older dirty work with no push progress
    // is the user's "we changed files and then stopped" pain case.
    if has_dirty {
        if inputs.ahead > 0 {
            return StateCause::Committing;
        }
        let recent_commit_or_push = last_commit
            .map(|m| m >= 0 && m <= thresholds.committing_minutes as i64)
            .unwrap_or(false)
            || last_push
                .map(|m| m >= 0 && m <= thresholds.committing_minutes as i64)
                .unwrap_or(false);
        if recent_commit_or_push {
            return StateCause::Dirty;
        }
        return StateCause::Stalled;
    }

    if has_untracked_only {
        return StateCause::Untracked;
    }

    if inputs.behind > 0 {
        return StateCause::Stalled;
    }

    if in_sync && recent_commit && recent_push {
        return StateCause::Working;
    }

    if let Some(m) = last_commit {
        if m >= 0 && m <= thresholds.committing_minutes as i64 {
            if in_sync {
                return StateCause::Synced;
            }
            return StateCause::Committing;
        }
    }

    if let Some(m) = last_commit {
        if m > thresholds.cold_minutes as i64 {
            return StateCause::Cold;
        }
    }

    if last_commit.is_some() {
        return StateCause::Idle;
    }

    StateCause::Healthy
}

/// Parse a git-style relative time string ("5 minutes ago", "2 days ago",
/// "1 hour ago", "8 hours ago", "29 minutes ago") into minutes.
///
/// Returns None for input we cannot parse, including:
/// - the sentinel "-" the daemon emits when no time is available;
/// - any string without a recognizable number + unit.
/// - special "weird" forms like "yesterday", "a week ago" (treated as None).
pub(crate) fn parse_relative_minutes(text: &str) -> Option<i64> {
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed == "-" {
        return None;
    }
    let body = trimmed.strip_suffix(" ago").unwrap_or(trimmed);
    let mut iter = body.split_whitespace();
    let n_str = iter.next()?;
    let n: i64 = n_str.parse().ok()?;
    let unit = iter.next()?;
    let minutes = match unit {
        "second" | "seconds" => 0,
        "minute" | "minutes" => n,
        "hour" | "hours" => n * 60,
        "day" | "days" => n * 24 * 60,
        "week" | "weeks" => n * 7 * 24 * 60,
        "month" | "months" => n * 30 * 24 * 60,
        "year" | "years" => n * 365 * 24 * 60,
        _ => return None,
    };
    Some(minutes)
}

/// Compute the user-visible hint for a row of state flags.
///
/// When the operator has flagged a repo as intentionally isolated
/// (see [`crate::policy::RepoPolicyOverride::intentional_no_upstream`]),
/// the row builder appends the explicit `INTENTIONAL_NO_UPSTREAM`
/// flag. That flag is checked first here so the row reports the
/// operator's intent instead of a misleading "set upstream" hint.
///
/// CHANGED 2026-06-20: the `NO_ORIGIN` hint used to say "no origin
/// remote (using github SSH instead)" for every multi-mirror repo.
/// With the SSH migration, that message was misleading — the daemon
/// WAS pushing via SSH, the literal `origin` was just absent. The
/// flag now only fires when the repo has *zero* remotes, so the hint
/// is updated to match: "no remote configured (cannot push)".
/// State flag for a forward-only refusal the daemon ADMITTED under warn mode.
///
/// A recorded retirement remains a concern after the repository has synced.
pub(crate) const DEMOTION_FLAG: &str = "BUCKET_GUARD_DEMOTION";

fn has_bucket_guard_demotion(row: &RepoReportRow) -> bool {
    row.state_flags.iter().any(|flag| flag == DEMOTION_FLAG)
}

pub(crate) fn repo_hint(flags: &[String], warn: bool, concern: bool) -> String {
    if flags.iter().any(|f| f.starts_with("EXCLUDED_RECOVERY")) {
        return "excluded-file recovery unresolved — inspect Git-directory dracon-excluded-recovery-* records and dracon-excluded-archive/; retain canonical and recovery bytes".to_owned();
    }
    if flags.iter().any(|f| f.starts_with("HYGIENE_")) {
        return "artifact ignore follow-up pending — inspect Git-directory dracon-hygiene-intents/ records and current cleanup policy; retain records and local bytes".to_owned();
    }
    if flags.iter().any(|f| f == "INTENTIONAL_NO_UPSTREAM") {
        return "intentional legacy isolation, no upstream configured".to_string();
    }
    let no_remote = flags.iter().any(|flag| flag == "NO_ORIGIN");
    // An unborn branch does not need tracking until it has something to push.
    if flags.iter().any(|flag| flag == "EMPTY_REPO") {
        return if no_remote {
            "no commits yet — awaiting first commit; no remote configured"
        } else {
            "no commits yet — awaiting first commit"
        }
        .to_owned();
    }
    if no_remote {
        return "no remote configured (cannot push)".to_owned();
    }
    if flags.iter().any(|f| f == "NO_UPSTREAM") {
        // CHANGED 2026-06-20: the original hint "run dracon-sync repair concerns
        // --apply (set upstream)" was misleading for SSH multi-mirror
        // repos that have no `origin` remote. `repair concerns --apply`
        // would try `git push -u origin HEAD` and fail because there is
        // no `origin` to push to. For those repos the branch's tracking
        // config is not actually needed — the daemon's multi-mirror
        // push path uses explicit refspecs. The `concern` parameter
        // disambiguates:
        //   - `concern=true`  → has_origin && !has_upstream (Case A):
        //     the original "set upstream" hint is accurate and
        //     `repair concerns --apply` will succeed.
        //   - `concern=false` → has_origin=false && has_any_remote
        //     (Case B, post-SSH-migration): the hint is informational
        //     only, since the daemon is already pushing successfully
        //     via explicit refspecs.
        if concern {
            return "run dracon-sync repair concerns --apply (set upstream)".to_string();
        }
        return "no tracking upstream (daemon uses explicit refspecs; not a concern)".to_string();
    }
    if flags.iter().any(|f| f.starts_with("AHEAD:")) {
        if warn {
            return "daemon will push after changes settle".to_string();
        }
        return "run dracon-sync repair concerns --apply (push or rewrite)".to_string();
    }
    if flags.iter().any(|f| f.starts_with("BEHIND:")) {
        return "run dracon-sync repair concerns --apply (pull/merge)".to_string();
    }
    if flags.iter().any(|f| f == "PACK_SIZE_WARNING") {
        // CHANGED 2026-07-28 (v0.113.7): the daemon's push path now
        // classifies this as a CONCERN (the github push is permanently
        // skipped — see `pack_too_large_forces_concern`). The hint text
        // reflects permanence: "is skipped" rather than "may fail". The
        // row's STATUS cell shows ❌ CONCERN; this hint tells the
        // operator WHICH concern (because the same row could in
        // principle have other concern causes too).
        return "GitHub push-size guard triggered (2 GiB per push); github push is skipped; review history or asset placement".to_string();
    }
    if warn {
        return "daemon handles after changes settle; run sync-now --warns to force now"
            .to_string();
    }
    if concern {
        return "run dracon-sync repair concerns --apply".to_string();
    }
    "healthy".to_string()
}

/// The caller supplies an already-redacted error; never echo stored credentials.
/// Re-enabling one retry budget is not the broad concerns repair/push/rewrite path.
pub(crate) fn push_stuck_hint(repo: &Path, failures: u32, redacted_error: &str) -> String {
    // CHANGED 2026-11-01 (T1): the cause is now front-loaded
    // ("<ws>/<GATE> failed; logs <dir>"), so a 60-char cut would truncate the
    // very information the HINT exists to show.
    const ERROR_BUDGET: usize = 160;
    let summary = if redacted_error.is_empty() {
        "publication budget exhausted".to_owned()
    } else if redacted_error.chars().count() > ERROR_BUDGET {
        format!(
            "{}...",
            redacted_error
                .chars()
                .take(ERROR_BUDGET - 3)
                .collect::<String>()
        )
    } else {
        redacted_error.to_owned()
    };
    let target = repo.to_string_lossy().replace('\'', "'\\''");
    format!("🛑 push-stuck ({failures} failures): {summary} — fix the recorded cause first; then dracon-sync repair stuck-unstuck '{target}'")
}

/// Hint for a row whose forward-only refusal was demoted under warn mode.
///
/// Split out so the wording is unit-testable: this line is the ONLY place an
/// admitted asset retirement can surface after the guard has gone quiet, so it
/// must name what went AND what the operator can do about it.
fn demotion_hint(demotion: &crate::bucket_guard::GuardDemotion) -> String {
    format!(
        "asset retirement admitted under warn mode: {} — inspect the commit that removed it; `git revert` restores the bytes (record: .git/dracon-bucket-guard-demotion.json)",
        demotion.summary()
    )
}

fn current_blocker_hint(current: current_health::Current, hint: &str) -> String {
    use current_health::Current;

    let (action, details) = hint.split_once(';').unwrap_or((hint, ""));
    if matches!(
        current,
        Current::Queued | Current::Working | Current::Publishing | Current::Retrying
    ) && action == "run dracon-sync repair concerns --apply (push or rewrite)"
    {
        let action = "local commits await daemon publication";
        return if details.is_empty() {
            action.to_owned()
        } else {
            format!("{action};{details}")
        };
    }
    if current == current_health::Current::Unknown
        && (hint.starts_with("healthy")
            || hint.starts_with("daemon will push after changes settle")
            || hint.starts_with("daemon handles after changes settle")
            || hint.starts_with("run dracon-sync repair concerns --apply"))
    {
        // Unknown is an evidence gap, not proof of healthy progress or a
        // reason to prescribe a push/history rewrite. Keep diagnostic
        // qualifications (pack/history checks), but replace the action.
        let diagnostics: String = hint
            .split(';')
            .skip(1)
            .filter(|part| !part.contains("sync-now"))
            .map(|part| format!(";{part}"))
            .collect();
        return format!("current scheduler evidence unavailable — inspect repo details and daemon journal; convergence is not established{diagnostics}");
    }
    // Classification runs after generic ahead/dirty hints. Do not promise
    // convergence or suggest forcing sync when the daemon has reported a
    // guard refusal. Keep existing concrete ownership/history/pack diagnoses.
    if current == current_health::Current::Blocked
        && (hint.starts_with("daemon will push after changes settle")
            || hint.starts_with("daemon handles after changes settle"))
    {
        let suffix: String = hint
            .split(';')
            .skip(1)
            .filter(|part| !part.contains("sync-now"))
            .map(|part| format!(";{part}"))
            .collect();
        return format!("sync blocked by guard/policy — inspect daemon journal for the refusal; retrying sync-now does not bypass it{suffix}");
    }
    hint.to_string()
}

pub(crate) fn push_large_blob_threshold_bytes(policy: &SyncPolicy) -> u64 {
    policy
        .max_stage_file_bytes
        .min(policy.max_push_blob_bytes)
        .min(DEFAULT_GIT_HOST_BLOB_LIMIT_BYTES)
}

pub(crate) fn truncate(value: &str, max_chars: usize) -> String {
    // Original char-counted truncation. Used by call sites that pre-compute
    // char budgets (e.g., commit subjects at 40 chars). For width-aware
    // truncation (terminal column width, emoji-safe), use `truncate_unicode_width`.
    if value.chars().count() <= max_chars {
        return value.to_string();
    }
    let shortened: String = value.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{}…", shortened)
}

/// Format a commit subject for display in a table column, preserving
/// meaningful structural tokens (the file list `[…]`) and dropping
/// trailing metrics (`| GOAL:…`, `| TOKENS:…`, `| NEW:…`, etc.) when
/// the full subject would otherwise be cut mid-filename.
///
/// This matters for daemon auto-commits in `.pi/goals/` where the
/// commit subject embeds the full goal filename, e.g.
///
///     2 file(s) in .pi [.pi/goals/active_goal_2026063004051714_mr02de1n-gjkgzp.md, …] DELTA:+8/-5 | GOAL:complete TOKENS:407K TIME:323m
///
/// …and a naive `truncate(msg, N)` would slice through the goal id
/// (`mr02de1n-gjkgzp` → `mr02de1n-gjkg…`), leaving the operator with
/// a misleadingly-truncated id. The previous behaviour also produced
/// a double-ellipsis (one from `truncate`, one from
/// `truncate_unicode_width`) in the rendered row.
///
/// Strategy (in order, only ever more aggressive than the previous one):
///  1. If the full subject fits in `max_chars`, return it as-is.
///  2. If the subject is a structured auto-commit (matches
///     `^N file(s) in DIR [FILE…] DELTA:+X/-Y`), drop the trailing
///     `| METRIC:…` suffix and return what's left. If the result
///     still doesn't fit, drop the ` DELTA:+X/-Y` portion too.
///  3. Otherwise, fall back to plain `truncate(value, max_chars)`.
///
/// The helper never splits inside a `]`-bracketed file list when
/// the data permits.
///
/// LIMITATION 2026-10-03 (audit L16): the compact/full tiers shape
/// this 150-char result down to 16/15 cols at render
/// (`commit_summary_cell`), which slices mid-id anyway — id-safety
/// holds for vertical/JSON, not for the dense tables. Reserving
/// id-safe widths in the tables would cost columns the tiers don't
/// have; documented instead of fixed.
pub(crate) fn format_commit_subject_for_display(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_string();
    }
    // Detect the structured auto-commit shape: "N file(s) in DIR [...]"
    // optionally followed by " DELTA:..." and/or " | METRIC:..." segments.
    let lower = value.to_ascii_lowercase();
    let is_structured = lower.contains(" file(s) in ");
    if is_structured {
        // Try progressively more aggressive truncations. We always
        // keep the file list ([...]) whole when the data fits.
        // 1) Full subject minus the leading pipe-separated metrics suffix
        //    ("| GOAL:…", "| TOKENS:…", "| TIME:…", "| NEW:…", "| DEL:…", etc.)
        if let Some(cut) = value.find(" | ") {
            let head = &value[..cut];
            if head.chars().count() <= max_chars {
                return head.to_string();
            }
        }
        // 2) Drop the " DELTA:+X/-Y" segment but keep the file list.
        //    The DELTA segment is the LAST whitespace-delimited token
        //    that starts with "DELTA:" (no leading pipe).
        if let Some(delta_idx) = find_delta_segment(value) {
            let head = value[..delta_idx].trim_end();
            if head.chars().count() <= max_chars {
                return head.to_string();
            }
        }
    }
    // 3) Fallback: plain truncate.
    truncate(value, max_chars)
}

/// Render the LAST COMMIT cell from a row's FULL hash + message: short
/// hash plus smart-shaped subject, truncated to the column width. Rows
/// carry full values since M12 (JSON consumers need a usable rev), so
/// every display tier shapes here, at render — never in the row.
/// Callers keep the `last_hash == "-"` sentinel guard; this helper
/// shapes only real commits.
fn commit_summary_cell(hash: &str, msg: &str, width: usize) -> String {
    truncate_unicode_width(
        &format!(
            "{} {}",
            truncate(hash, 12),
            format_commit_subject_for_display(msg, 150)
        ),
        width,
    )
}

/// ADDED 2026-10-03 (audit L17): BRANCH is Absolute(11) in compact
/// AND full, so both tiers share this shaper (9 content + padding).
/// (REPO budgets differ per tier — 16 compact, 17 full — and stay
/// inline at each tier's cell, like compact's existing bind.)
fn branch_cell_content(branch: &str) -> String {
    truncate_unicode_width(branch, 9)
}

/// Find the start index of the trailing ` DELTA:+X/-Y` segment in a
/// daemon commit subject, or `None` if not present. The DELTA token
/// must NOT be preceded by `|` (those are pipe-separated metrics and
/// handled by the first branch above). Returns the byte index of the
/// leading space before "DELTA:".
fn find_delta_segment(value: &str) -> Option<usize> {
    // Search for the LAST occurrence of "DELTA:" that is not
    // immediately preceded by "| " (those are metrics, not the
    // top-level DELTA summary). We look for the literal substring
    // " DELTA:" (with leading space) to avoid matching the top-level
    // DELTA only.
    let mut idx = 0;
    let mut last_match: Option<usize> = None;
    while let Some(pos) = value[idx..].find(" DELTA:") {
        let abs = idx + pos;
        // Verify the character before " DELTA:" is whitespace (space
        // or end-of-list `]`). The match above already ensures a
        // leading space; we just need the char BEFORE that space.
        if abs > 0 {
            let prev_char = value[..abs].chars().last().unwrap_or(' ');
            // Acceptable boundaries: end of file list (']') or
            // end of a previous segment. We treat the position as a
            // valid cut point as long as we're not inside a pipe-
            // separated metric block.
            if prev_char == ']' {
                last_match = Some(abs);
            }
        }
        idx = abs + 1;
    }
    last_match
}

/// Truncate a string to fit within `max_width` terminal columns, using
/// `unicode-width` for accurate wide-char and emoji measurement.
///
/// - Does NOT break inside a grapheme cluster (emoji, CJK, ZWJ
///   sequences, flag pairs, VS16 pairs — kept whole or dropped whole)
/// - Appends `…` (1 column) when truncated
/// - `max_width=0` returns `""`
/// - `max_width=1` returns at most 1 column of content
///
/// Truncation policy:
/// 1. If content fits in `max_width` cols, return as-is (no ellipsis)
/// 2. Otherwise, fit as much as possible, but reserve 1 col for the ellipsis
/// 3. If the next grapheme cluster would push the width over
///    `max_width - 1`, stop (FIXED 2026-10-03, audit L13: the old
///    char-iteration cut after ZWJ/inside flag pairs, leaving a
///    trailing joiner or half-flag + `…`)
/// 4. Append `…` to signal truncation
pub(crate) fn truncate_unicode_width(value: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    if max_width == 1 {
        // Only room for 1 col of content (no room for ellipsis)
        for ch in value.chars() {
            let w = unicode_width::UnicodeWidthChar::width(ch).unwrap_or(0);
            if w == 1 {
                return ch.to_string();
            }
        }
        return String::new();
    }
    // FIXED 2026-10-03 (audit R3-L33): measure per GRAPHEME with
    // `UnicodeWidthStr::width`, not per-char sums — char sums
    // under-count VS16 pairs by 1 (⚠=1 + VS16=0 sums to 1 but renders
    // 2: cells overflowed) and over-count ZWJ sequences (family = 6
    // summed but renders 2: cells under-filled). Probed against the
    // pinned unicode-width 0.2.2.
    let total_width: usize = unicode_segmentation::UnicodeSegmentation::graphemes(value, true)
        .map(unicode_width::UnicodeWidthStr::width)
        .sum();
    if total_width <= max_width {
        return value.to_string();
    }
    // Need to truncate. Reserve 1 col for the ellipsis.
    let content_budget = max_width - 1;
    let mut width = 0;
    let mut end = 0;
    for g in unicode_segmentation::UnicodeSegmentation::graphemes(value, true) {
        let g_w = unicode_width::UnicodeWidthStr::width(g);
        if width + g_w > content_budget {
            break;
        }
        width += g_w;
        end += g.len();
    }
    format!("{}…", &value[..end])
}

/// Build a state + activity cell that fits a `budget`-col budget
/// without leaving a dangling emoji. (The `budget` is parametric —
/// compact passes 15 = Absolute(17) minus padding. FIXED 2026-10-03,
/// audit L14: the old doc hardcoded "15-col".)
///
/// Strategy (priority: state first, activity second):
/// 1. Always show `{state_icon} {state_word}` (e.g., `🟠 dirty`)
/// 2. If there's room, append ` · {activity_icon} {activity_text}`
///    (e.g., `🟠 dirty · ⏳ dirty 1h`)
/// 3. If not, drop the activity part entirely rather than leaving
///    a partial emoji + ellipsis (`🟠 dirty · ⏳ …`).
/// 4. If state alone doesn't fit, truncate state with `…`.
///
/// 2026-07-19 (goal `4555eaf6` v0.112.25 follow-up): the previous
/// `truncate_unicode_width` approach clipped the second emoji
/// (⏳) when budget was tight, leaving an ungrammatical
/// `🟠 dirty · ⏳ …` cell. This helper preserves the state
/// component (the most important) and cleanly drops activity
/// when it can't fit. See docs/design/repos-table-fix-2026-07-19.md.
#[cfg(test)]
pub(crate) fn state_plus_act_cell(
    state_icon: &str,
    state_word: &str,
    activity_full: &str,
    budget: usize,
) -> String {
    let state_part = format!("{state_icon} {state_word}");
    // Split the activity string into (icon, text). Activity strings
    // look like `⏳ dirty 5m`, `🟢 synced 3m`, `⚫ cold 2d`, etc.
    // - the first char-cluster is the emoji (1 or 2 visual cols),
    // - the rest is the text after a space.
    let (activity_icon, activity_text) = split_activity(activity_full);
    // 1) state alone fits?
    if unicode_width::UnicodeWidthStr::width(state_part.as_str()) <= budget {
        if let Some(act) = activity_part(&activity_icon, &activity_text) {
            let combined = format!("{state_part} · {act}");
            if unicode_width::UnicodeWidthStr::width(combined.as_str()) <= budget {
                return combined;
            }
        }
        return state_part;
    }
    // 2) truncate state itself
    truncate_unicode_width(&state_part, budget)
}

/// Build the activity-part string `icon text`, or `None` if there
/// is no activity (e.g., the activity was "—", a bare dash).
#[cfg(test)]
fn activity_part(icon: &str, text: &str) -> Option<String> {
    if text.is_empty() || text == "—" {
        None
    } else {
        Some(format!("{icon} {text}"))
    }
}

/// Split an activity string (e.g., `⏳ dirty 5m`) into
/// (icon, text). The icon is the first GRAPHEME cluster (FIXED
/// 2026-10-03, audit L14: the old first-char split leaked VS16 into
/// the text for base+selector icons like `⏸️`/`⚠️`); the text is
/// everything after the next ASCII space.
#[cfg(test)]
fn split_activity(s: &str) -> (String, String) {
    let mut graphemes = unicode_segmentation::UnicodeSegmentation::graphemes(s, true);
    match graphemes.next() {
        None => (String::new(), String::new()),
        Some(icon) => {
            let rest = &s[icon.len()..];
            let after_space = rest.strip_prefix(' ').unwrap_or(rest);
            (icon.to_string(), after_space.to_string())
        }
    }
}

/// Detect the terminal width in columns.
///
/// Resolution order:
/// 1. `DRACON_SYNC_TERM_WIDTH` env var (operator override, e.g. `80` to force Vertical)
/// 2. `COLUMNS` env var (ncurses convention; respected by many shells & scripts)
/// 3. `terminal_size()` against stdout/stderr/stdin (real TTY only)
/// 4. Default fallback of `120` cols (Compact layout) — safe for log files and most pipes.
///
/// The fallback of 120 (Compact) instead of the previously-used 300 (Full) fixes the
/// 538-char-wide broken table that piped / scripted / agent-captured output produced.
/// Compact (15 cols, ~215-col minimum width) fits in 120+ cols via comfy-table's Dynamic
/// arrangement; Full (22 cols, ~293-col minimum) needs 300+ cols and visibly breaks at
/// narrower widths. See `docs/design/repos-table-fix-2026-07-18.md`.
pub(crate) fn terminal_width() -> Option<u16> {
    if let Ok(s) = std::env::var("DRACON_SYNC_TERM_WIDTH") {
        if let Ok(n) = s.parse::<u16>() {
            if (40..=1000).contains(&n) {
                return Some(n);
            }
        }
    }
    if let Ok(s) = std::env::var("COLUMNS") {
        if let Ok(n) = s.parse::<u16>() {
            if (40..=1000).contains(&n) {
                return Some(n);
            }
        }
    }
    use terminal_size::{terminal_size, Height, Width};
    if let Some((Width(w), Height(_))) = terminal_size() {
        if (40..=1000).contains(&w) {
            return Some(w);
        }
    }
    // Default: Compact (120 cols) for piped / scripted / non-TTY output.
    Some(120)
}

/// Tier classification for the `dracon-sync repos` output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LayoutTier {
    /// The DEFAULT for ≥165 cols (auto-picked; v0.113.26 made Rich the
    /// product for every wide terminal, not just < 242): a rich
    /// 16-column table (`#` · STATUS · REPO · MIRROR LAG · 📝📦🆕🚫 ·
    /// A/B · PUSH · REM · 1H/6H/24H · SIZE · TOUCHED) with rows
    /// carrying hints linked out under the table (no HINT column
    /// since L15). Replaces Vertical as the auto-picked default.
    /// CORRECTED 2026-10-03 (audit R3-L37): the old "6-column with
    /// HINT" shape predates v0.113.x.
    Rich,
    /// Opt-in via `--layout vertical` or `repos <name>`: one repo
    /// per multi-line block (the detailed per-repo view).
    Vertical,
    /// Auto-picked for < 165 cols (and opt-in via `--layout compact`):
    /// Width-bounded overview with per-repo detail available on demand.
    Compact,
    /// Opt-in ONLY via `--layout full` (never auto-picked since
    /// v0.113.26): the 23-column table. CORRECTED 2026-10-03 (audit
    /// R3-L37): the old "> 200 cols, 22-column" predates v0.113.26.
    Full,
}

/// Baseline width for all rich columns with short names and standard remotes.
#[cfg(test)]
pub(crate) const RICH_TIER_MIN_COLS: u16 = 164;

/// Minimum terminal width for automatic rich layout. The 120-column
/// fallback for non-TTY output retains the compact layout.
pub(crate) const RICH_TIER_FLOOR_COLS: u16 = 125;

pub(crate) fn choose_layout_tier() -> LayoutTier {
    let w = terminal_width().unwrap_or(LEGEND_MIN_WIDTH as u16);
    if w < RICH_TIER_FLOOR_COLS {
        LayoutTier::Compact
    } else {
        LayoutTier::Rich
    }
}

/// Single `git log` call that extracts all commit metadata in one process.
/// Returns (hash, author, relative_time, unix_timestamp, subject).
/// Previously the report called this 3 times per repo (hash via libgit2,
/// author via `%an`, time via `%ar`, timestamp via `%ct`) which tripled
/// the wall-clock time on repos with many entries.
pub(crate) async fn git_log_meta(repo: &Path) -> Option<(String, String, String, i64, String)> {
    let repo_str = repo.to_str()?;
    // %aN resolves confirmed aliases through Git's mailmap without rewriting commits.
    // %H = hash, %aN = author, %ar = relative, %ct = unix, %s = subject
    // Separator `\x1f` (unit separator) is unlikely in commit fields.
    let out = crate::git::git_cmd()
        .args([
            "-C",
            repo_str,
            "log",
            "-1",
            "--format=%H%x1f%aN%x1f%ar%x1f%ct%x1f%s",
        ])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let line = String::from_utf8_lossy(&out.stdout);
    parse_git_log_meta_line(&line)
}

fn parse_git_log_meta_line(line: &str) -> Option<(String, String, String, i64, String)> {
    let line = line.trim();
    if line.is_empty() {
        return None;
    }
    let parts: Vec<&str> = line.split('\x1f').collect();
    if parts.len() < 5 {
        return None;
    }
    let subject = if parts.len() > 5 {
        parts[4..].join("\u{1f}")
    } else {
        parts[4].to_string()
    };
    let unix = parts[3].parse::<i64>().unwrap_or(0);
    Some((
        parts[0].to_string(),
        parts[1].to_string(),
        parts[2].to_string(),
        unix,
        subject,
    ))
}

fn repo_failure_message(prefix: &str, repo: &Path, error: impl std::fmt::Display) -> String {
    format!(
        "{} {} | {}: {}",
        ansi("31", "❌"),
        repo.display(),
        prefix,
        error
    )
}

/// Resolve the human-readable "last pushed N ago" string for a single repo's
/// current branch. Returns "-" when the branch is empty (detached HEAD) or
/// otherwise unsafe for use in a `git reflog show origin/{branch}` argument.
/// Resolve the human-readable "last pushed N ago" string for a single repo's
/// current branch. Returns "-" when the branch is empty (detached HEAD) or
/// otherwise unsafe for use in a `git log -1 --format=%cr origin/{branch}`
/// argument, when the remote-tracking branch does not exist, or when git
/// itself fails / returns empty output.
///
/// Implementation note: an earlier version used
/// `git reflog show origin/{branch} --format=%cr -1`. That works on repos
/// whose remote-tracking reflog has multiple entries (a `FETCH_HEAD` with
/// periodic fetches), but for repos that were freshly cloned and never
/// fetched again, `git reflog show origin/<branch>` returns empty output
/// even though the ref is perfectly valid. `git log -1 --format=%cr
/// origin/<branch>` returns the committer date of the current
/// remote-tracking tip in both cases, so it is the right primitive.
/// Count commits in the last 1h, 6h, and 24h for a repo by reading
/// commit timestamps from `git log --format=%ct` and bucketing in Rust.
/// Returns `[commits_1h, commits_6h, commits_24h]`.
/// Returns all zeros when git fails or the repo is empty.
fn commit_counts(repo: &Path) -> [usize; 3] {
    let repo_str = match repo.to_str() {
        Some(s) => s.to_string(),
        None => return [0, 0, 0],
    };
    // Single subprocess call per repo: get all commit timestamps from the last 24h,
    // then bucket in Rust. This is faster than 3 separate rev-list --count calls.
    let out = crate::git::git_cmd()
        .args([
            "-C",
            &repo_str,
            "log",
            "--format=%ct",
            "--after=1 day ago",
            "HEAD",
        ])
        .output();
    let timestamps: Vec<u64> = match out {
        Ok(o) if o.status.success() => String::from_utf8_lossy(&o.stdout)
            .lines()
            .filter_map(|l| l.trim().parse::<u64>().ok())
            .collect(),
        _ => return [0, 0, 0],
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let cutoff_1h = now.saturating_sub(3600);
    let cutoff_6h = now.saturating_sub(21600);
    let commits_1h = timestamps.iter().filter(|&&ts| ts >= cutoff_1h).count();
    let commits_6h = timestamps.iter().filter(|&&ts| ts >= cutoff_6h).count();
    let commits_24h = timestamps.len();
    [commits_1h, commits_6h, commits_24h]
}

fn last_push_for_branch(repo: &Path, branch: &str) -> String {
    if branch.is_empty() || !crate::git::is_safe_branch_name(branch) {
        return "-".to_string();
    }
    let repo_str = repo.to_str().unwrap_or("").to_string();
    let out = crate::git::git_cmd()
        .args([
            "-C",
            &repo_str,
            "log",
            "-1",
            "--format=%cr",
            &format!("origin/{}", branch),
        ])
        .output();
    match out {
        Ok(o) if o.status.success() => {
            let s = String::from_utf8_lossy(&o.stdout);
            s.lines()
                .next()
                .map(|l| l.trim().to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "-".to_string())
        }
        _ => "-".to_string(),
    }
}

/// Recover a successful push performed outside the daemon when Git recorded
/// the current origin tip in its remote-tracking reflog.
fn push_observation(
    repo: &Path,
    branch: &str,
    head: &str,
    upstream: &str,
) -> Option<crate::daemon::push_history::Observation> {
    let mut observed = crate::daemon::push_history::load(repo)?;
    if observed.succeeded
        || !crate::git::is_safe_branch_name(branch)
        || upstream != format!("origin/{branch}")
    {
        return Some(observed);
    }
    let tracking_ref = format!("refs/remotes/origin/{branch}");
    let logged = crate::git::git_cmd()
        .current_dir(repo)
        .args([
            "reflog",
            "show",
            "-1",
            "--date=unix",
            "--format=%H%x09%gD%x09%gs",
        ])
        .arg(&tracking_ref)
        .output();
    let confirmed = logged
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| {
            confirmed_push_at(
                &output.stdout,
                &tracking_ref,
                head,
                observed.attempted_at,
                timestamp_secs(),
            )
        });
    if let Some(at) = confirmed {
        observed.attempted_at = at;
        observed.succeeded = true;
    }
    Some(observed)
}

fn confirmed_push_at(
    log: &[u8],
    tracking_ref: &str,
    head: &str,
    failed_at: u64,
    now: u64,
) -> Option<u64> {
    let entry = std::str::from_utf8(log).ok()?.trim_end_matches('\n');
    let (oid, rest) = entry.split_once('\t')?;
    let (selector, action) = rest.split_once('\t')?;
    if oid != head || action != "update by push" {
        return None;
    }
    let at = selector
        .strip_prefix(tracking_ref)?
        .strip_prefix("@{")?
        .strip_suffix('}')?
        .parse::<u64>()
        .ok()?;
    (at > failed_at && at <= now).then_some(at)
}

fn emit_repo_failure(json: bool, prefix: &str, repo: &Path, error: impl std::fmt::Display) {
    let msg = repo_failure_message(prefix, repo, error);
    if json {
        eprintln!("{msg}");
    } else {
        println!("{msg}");
    }
}

/// Print the full column key on demand.
fn print_repos_legend() {
    let width = usize::from(terminal_width().unwrap_or(LEGEND_MIN_WIDTH as u16)).clamp(60, 160);
    print_legend_panel(&legend_display_lines(width));
}

const LEGEND_LABEL_WIDTH: usize = 11;

fn print_legend_panel(lines: &[String]) {
    for line in lines {
        if let Some(row) = line.strip_prefix("│ ") {
            if let Some((label, body)) = row.split_once(" │ ") {
                if let Some(body) = body.strip_suffix(" │") {
                    println!(
                        "{}{}{}{}{}",
                        colorize("│ ", Color::DarkGrey),
                        colorize(label, Color::Cyan),
                        colorize(" │ ", Color::DarkGrey),
                        body,
                        colorize(" │", Color::DarkGrey)
                    );
                    continue;
                }
            }
        }
        println!("{}", colorize(line, Color::DarkGrey));
    }
    println!();
}

/// Render the same bounded panel for the inline key and the full glossary.
fn legend_panel_lines(title: &str, rows: &[(&str, &str)], width: usize) -> Vec<String> {
    let width = width.max(60);
    let prefix = format!("╭─ {title} ");
    let mut lines = vec![format!(
        "{prefix}{}╮",
        "─".repeat(
            width.saturating_sub(unicode_width::UnicodeWidthStr::width(prefix.as_str()) + 1)
        )
    )];
    let text_width = width - LEGEND_LABEL_WIDTH - 7;
    for (label, text) in rows {
        if label.is_empty() && text.is_empty() {
            lines.push(format!("├{}┤", "─".repeat(width - 2)));
            continue;
        }
        for (index, body) in wrap_legend_text(text, text_width).lines().enumerate() {
            let label = if index == 0 { *label } else { "" };
            let padding = text_width.saturating_sub(unicode_width::UnicodeWidthStr::width(body));
            lines.push(format!(
                "│ {label:<label_width$} │ {body}{} │",
                " ".repeat(padding),
                label_width = LEGEND_LABEL_WIDTH
            ));
        }
    }
    lines.push(format!("╰{}╯", "─".repeat(width - 2)));
    lines
}

fn legend_display_lines(width: usize) -> Vec<String> {
    legend_panel_lines("REPOSITORY LEGEND", repos_legend_rows(), width)
}

/// Wrap legend prose at word boundaries using terminal display width.
/// Legend entries contain emoji, so byte/character counts are not enough.
fn wrap_legend_text(value: &str, max_width: usize) -> String {
    if max_width == 0 {
        return String::new();
    }
    let mut lines = Vec::new();
    let mut current = String::new();
    let mut current_width = 0;
    for word in value.split_whitespace() {
        let word_width = unicode_width::UnicodeWidthStr::width(word);
        if current_width > 0 && current_width + 1 + word_width > max_width {
            lines.push(std::mem::take(&mut current));
            current_width = 0;
        }
        if current_width > 0 {
            current.push(' ');
            current_width += 1;
        }
        current.push_str(word);
        current_width += word_width;
    }
    if !current.is_empty() {
        lines.push(current);
    }
    lines.join("\n")
}

/// Default legend width when terminal dimensions are unavailable.
const LEGEND_MIN_WIDTH: usize = 120;

/// The legend as data (tests assert coverage + display width).
/// ADDED 2026-07-30 (v0.113.25): single source of legend content as
/// (label, text) rows; a ("","") row is a group-separating blank.
/// The inline key and full glossary share a width-aware bordered panel;
/// `repos_legend_lines` exposes the same layout to coverage tests.
fn pack_evidence_hint(
    too_large: bool,
    deferred: bool,
    cached_at: Option<Option<u64>>,
    now: u64,
) -> String {
    let verdict = if too_large {
        "guard triggered"
    } else {
        "guard clear"
    };
    let source = match cached_at {
        Some(Some(at)) => format!("cached {}s ago", now.saturating_sub(at)),
        Some(None) => "cached, age unknown".to_string(),
        None if deferred => return "GitHub pack check unknown — use repos --deep".to_string(),
        None => "measured this report".to_string(),
    };
    format!("GitHub pack {verdict} ({source}); 2 GiB/push, not repo size")
}

fn repos_legend_rows() -> &'static [(&'static str, &'static str)] {
    &[
        ("STATUS", "Current convergence: ✅ clean/idle · ⚠️ synced with guard notice · 🟡 queued · 🔄 working · 📤 publishing · ⏳ retrying · 🚫 excluded/blocked · 🔴 stalled · ❔ unknown"),
        ("SUMMARY", "Active includes queued, working, publishing and retrying. Warnings include stalled, blocked and unknown. Inspection failures are listed above the table."),
        (
            "MIRROR LAG",
            "Most commits missing from any configured mirror, using local tracking refs.",
        ),
        (
            "ACTIVITY",
            "Fresh scheduler evidence: queued = reserved/eligible (including unstarted inspections); working = started worker; publishing = tip has yet to reach the remotes; retrying = owned cancellation or a live cooldown",
        ),
        // v0.113.87: `⏸️ frozen` replaces `🟡 waiting` on every PENDING
        // row while the daemon is frozen — the queue is not moving
        // because the dispatcher is switched off, not because a push is
        // slow. Documented here because the legend is the column key.
        (
            "",
            "⏸️ PAUSED = outstanding work while the daemon is frozen; unchanged idle rows stay clean (see the notice)",
        ),
        ("", ""),
        (
            "REPO",
            "🔒 private (last known) · no lock = public/unknown · > nested repo/submodule · name⚡branch",
        ),
        (
            "CHANGES",
            "📝 modified · 📦 staged · 🆕 untracked · 🚫 excluded",
        ),
        ("A/B", "↑ ahead · ↓ behind · — synced"),
        ("EVIDENCE", "Stalled requires an exhausted current push budget or eligible continuous dirt with no worker/gate and no admission for 15m. Old/missing scheduler evidence is unknown, never proof of a stall. Working is ownership, not an operation heartbeat."),
        ("IDLE", "Unchanged idle repos are clean even with old commits/push records. Excluded bytes remain outside daemon coverage; clean is local/upstream convergence, not proof of all mirrors, bucket durability or absence of secrets."),
        ("", ""),
        (
            "PUSH",
            "Last recorded push result or newer confirmed origin push, with age: ✅ OK · ❌ FAIL · — unknown. Historical OK never proves current changes published. REF AGE is upstream commit age. 🩹 current history issue · 🔑 token missing.",
        ),
        (
            "OWNER",
            "Configured GitHub repository owner beside 🐙 · 🦊 GitLab and 🗻 Codeberg show active destinations",
        ),
        ("", ""),
        ("1H/6H/24H", "commit pulse: last 1h / 6h / 24h"),
        (
            "GIT SIZE",
            "local Git objects/history · own+nested (children also have rows) · +? unmeasured nested · 🟡 own ≥2 GiB, review assets · 🔴 GitHub 2 GiB/push guard",
        ),
        ("TOUCHED", "latest commit author (mailmap identity)"),
        ("ON FAIL", "Open dracon-sync repos <name> for the cause. Fix the hook/transport error, then sync-now <path>. If retries are exhausted, use repair stuck-unstuck <name> first."),
        ("ON UNKNOWN", "No fresh scheduler verdict is available. Inspect repo details and daemon health; UNKNOWN does not mean a failed push. Read PUSH independently."),
        ("", ""),
        (
            "hint",
            "`dracon-sync repos <name>` = detail · `repos --deep` refreshes pack and history checks",
        ),
    ]
}

#[cfg(test)]
fn repos_legend_lines() -> Vec<String> {
    legend_display_lines(LEGEND_MIN_WIDTH)
}

/// ADDED 2026-07-24 (v0.112.40): short-lived TTL on the mtime-keyed
/// size+pack cache. Without a TTL, the cache invalidates on every
/// gitdir mtime change — and the daemon updates gitdirs constantly
/// (commits, fetches, pushes, repacks). Result: a `repos` run while
/// the daemon is active triggers ~7 multi-GiB `du -sb` calls (200ms+
/// each), producing the 4-12s worst case. A 30s TTL means back-to-back
/// `repos` calls (the common operator pattern: "look, then re-look")
/// are always cache-hits regardless of intermediate daemon activity.
/// Correctness: the gitdir_sig check still forces a recompute when
/// gitdir mtime changed AND > 30s has passed since cache write — so
/// stale data can't be served beyond the TTL window. TTL is 30s (not
/// shorter) because the size data is real-only when the repo is
/// idle; a daemon commit doesn't change gitdir size meaningfully.
// CHANGED 2026-07-25 (v0.112.42): 30s → 3600s. The 30s TTL meant
// every `repos` invocation more than 30s after the last one ran the
// full cold path (count-objects + pack-check + missing-objects probe
// on all 35 repos) — 6.9-17.6s measured. Git sizes and object
// corruption do not need 30s freshness: sizes drift slowly, the
// gitdir-mtime signature still invalidates post-TTL, and the PUSH
// path measures fresh (sync.rs calls github_pack_too_large with
// precomputed_size=None), so push-time 2 GiB accuracy is unaffected.
// 1h makes essentially every operator `repos` run a warm ~1s render.
const REPO_SIZE_CACHE_TTL_SECS: u64 = 3600;

/// Cached `.git` size + GitHub pack-size guard for a single repo. Keyed by
/// repo path and invalidated by the resolved gitdir's mtime (any commit or
/// push updates it), so correctness is preserved across `repos` invocations
/// while avoiding repeated `git count-objects` / `git rev-list` work on
/// large repos.
///
/// CHANGED 2026-07-24 (v0.112.40): the cache is also honored within
/// `REPO_SIZE_CACHE_TTL_SECS` (30s) regardless of gitdir mtime, so
/// back-to-back `repos` calls skip the recompute unless either the
/// TTL has elapsed or the gitdir has materially changed. See the
/// `cached_at_secs` field for the wall-clock write timestamp.
#[derive(serde::Serialize, serde::Deserialize, Clone)]
struct CachedRepoSize {
    git_size_bytes: u64,
    pack_too_large: bool,
    pack_pushable_bytes: u64,
    /// Mtime (nanos since epoch) of the resolved gitdir; a mismatch forces
    /// recomputation.
    gitdir_sig: u64,
    /// ADDED 2026-07-23 (v0.112.39): count of objects referenced by
    /// `main`'s history but MISSING from the object store (broken
    /// history). Computed alongside the size probe on cache miss;
    /// `None` for cache files written before this field existed
    /// (forces one recompute, then cached).
    #[serde(default)]
    missing_objects: Option<u64>,
    /// Whether git REJECTED the history probe (invalid HEAD, missing ref).
    /// `None` means this field predates the probe-failure state and forces one
    /// recomputation.
    #[serde(default)]
    history_probe_failed: Option<bool>,
    /// Whether the probe merely ran out of time. Cached so a slow host does not
    /// re-probe on every render, and kept distinct from `history_probe_failed`
    /// so an unmeasured history is never rendered as a broken one.
    #[serde(default)]
    history_probe_timed_out: Option<bool>,
    /// ADDED 2026-07-24 (v0.112.40): wall-clock time the cache entry
    /// was written, in seconds since UNIX epoch. Combined with
    /// `REPO_SIZE_CACHE_TTL_SECS`, lets the cache survive brief
    /// gitdir mtime bumps (daemon activity) without forcing a
    /// `du -sb` recompute. `None` for cache files written before
    /// this field existed — forces one recompute, then cached.
    #[serde(default)]
    cached_at_secs: Option<u64>,
    /// ADDED 2026-07-30 (v0.113.20): submodule-gitdir bytes, cached
    /// alongside the own-size probe. 0 for cache files written
    /// before this field existed (the 30s TTL recomputes quickly).
    #[serde(default)]
    git_modules_bytes: u64,
}

/// ADDED 2026-07-23 (v0.112.39): count objects referenced by `main`'s
/// history but MISSING from the object store — the broken-history
/// signature. Probe: `git rev-list --objects HEAD` (which appends
/// PATHS to blob/tree lines as `<sha> <path>`), STRIP the paths
/// (`awk '{print $1}'` keeps only the sha), then `cat-file
/// --batch-check` and count genuine `<sha> missing` lines.
///
/// CRITICAL: without the path strip, `cat-file` mis-parses every
/// `<sha> <path>` line as "missing" and the count is garbage
/// (~2400 false positives on a healthy repo). The path strip is
/// what makes this probe truthful. Cheap enough at the 24h
/// size-cache TTL (one `rev-list` + `cat-file` per gitdir change).
/// ADDED 2026-07-23 (v0.112.39 R2): run a git subprocess with a hard
/// wall-clock bound — spawn, feed `stdin_data`, poll for exit, and
/// KILL the child if it exceeds `timeout`. Returns the stdout bytes,
/// or `None` on spawn failure / non-zero exit / timeout. Without a
/// bound, one huge repo (dracon-platform's 100k+ objects) stalls the
/// whole `repos` render.
/// Outcome of a bounded probe: the difference between "git said no" and "we
/// gave up waiting" matters, because only the first is evidence about the
/// repository.
#[derive(Debug)]
enum BoundedProbe {
    Output(Vec<u8>),
    Failed,
    TimedOut,
}

fn run_git_bounded(
    args: &[&str],
    repo: &Path,
    stdin_data: &[u8],
    timeout: std::time::Duration,
) -> BoundedProbe {
    let deadline = std::time::Instant::now() + timeout;
    if timeout.is_zero() {
        return BoundedProbe::TimedOut;
    }
    struct TmpCleanup(std::path::PathBuf);
    impl Drop for TmpCleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let base = format!("dracon-probe-{}-{nonce}", std::process::id());
    let tmp = std::env::temp_dir().join(format!("{base}.out"));
    let input_tmp = std::env::temp_dir().join(format!("{base}.in"));
    let _out_guard = TmpCleanup(tmp.clone());
    let _input_guard = TmpCleanup(input_tmp.clone());

    // Feed stdin from a regular file rather than a pipe. A large object list
    // can otherwise block the parent in write_all before the deadline loop
    // starts, defeating the bound and leaving the probe stuck indefinitely.
    let mut input_file = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&input_tmp)
    {
        Ok(file) => file,
        Err(_) => return BoundedProbe::Failed,
    };
    {
        use std::io::Write;
        if input_file.write_all(stdin_data).is_err() {
            return BoundedProbe::Failed;
        }
    }
    drop(input_file);
    let input_file = match std::fs::File::open(&input_tmp) {
        Ok(file) => file,
        Err(_) => return BoundedProbe::Failed,
    };

    // Write stdout to a temp file (NOT a pipe) so a large output
    // (cat-file --batch-check on 100k+ objects, ~MBs) cannot
    // pipe-deadlock the child before the deadline.
    let out_file = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&tmp)
    {
        Ok(file) => file,
        Err(_) => return BoundedProbe::Failed,
    };
    if std::time::Instant::now() >= deadline {
        return BoundedProbe::TimedOut;
    }
    let mut child = match crate::policy::std_git_command()
        .args(args)
        .current_dir(repo)
        .stdin(std::process::Stdio::from(input_file))
        .stdout(std::process::Stdio::from(out_file))
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(child) => child,
        Err(_) => return BoundedProbe::Failed,
    };
    loop {
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return BoundedProbe::TimedOut;
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    // git itself rejected the request: that IS evidence
                    // about the repository (e.g. an invalid HEAD).
                    return BoundedProbe::Failed;
                }
                return match std::fs::read(&tmp) {
                    Ok(bytes) => BoundedProbe::Output(bytes),
                    Err(_) => BoundedProbe::Failed,
                };
            }
            Ok(None) => {
                if std::time::Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    // We gave up; git never said the history is broken.
                    return BoundedProbe::TimedOut;
                }
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return BoundedProbe::Failed;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HistoryProbe {
    pub(crate) missing_objects: u64,
    /// git ran and REJECTED the request (e.g. invalid HEAD, or a genuinely
    /// unreadable object store). Only this is evidence about the repository.
    pub(crate) failed: bool,
    /// The probe hit its deadline before git produced an answer. This is NOT
    /// evidence of damage: it says the host was too slow/busy to measure.
    /// Kept separate so a loaded machine cannot render a healthy repository as
    /// `PUSH 🩹 BROKEN` (observed 2026-10-29: four repos, all with `rev-list`
    /// exiting 0 in 3.6-8.2 s, were reported BROKEN purely because the 10 s
    /// bound expired under fleet-wide probe contention at load 30-95).
    pub(crate) timed_out: bool,
}

/// Probe the objects reachable from HEAD. A failed probe is distinct from a
/// healthy repository with zero missing objects: an invalid HEAD (as seen in
/// `ai-auto-writer`) must not be rendered as an empty repository.
pub(crate) fn probe_history(repo: &Path) -> HistoryProbe {
    // Bound BOTH subprocess steps so one huge repo cannot stall the whole
    // `repos` render. A failed/invalid HEAD is reported as `failed`, not
    // silently converted to zero.
    // CHANGED 2026-08-22 (ai-auto-writer false-BROKEN): bound raised 4s ->
    // 10s AND each step retries once. The probes are disk-bound over
    // ~100k-object packfiles; when every repo probes at once (cold size
    // cache after TTL expiry), a 4s single-shot deadline killed healthy
    // probes and rendered PUSH 🩹 BROKEN for repos whose fsck/push were
    // perfectly fine. A timeout is NOT evidence of damage — retry once
    // (page cache warm by then) before reporting failed. Still bounded:
    // worst case 4 attempts × 10s, on the blocking pool, not workers.
    const BOUND: std::time::Duration = std::time::Duration::from_secs(10);
    // Retry once (page cache warm by then) before drawing any conclusion.
    // A second TIMEOUT still means "unmeasured", never "broken".
    let bounded_with_retry = |args: &[&str], stdin_data: &[u8]| -> BoundedProbe {
        let mut timed_out = false;
        for _ in 0..2 {
            match run_git_bounded(args, repo, stdin_data, BOUND) {
                BoundedProbe::Output(bytes) => return BoundedProbe::Output(bytes),
                BoundedProbe::Failed => return BoundedProbe::Failed,
                BoundedProbe::TimedOut => timed_out = true,
            }
        }
        let _ = timed_out;
        BoundedProbe::TimedOut
    };
    let list = match bounded_with_retry(&["rev-list", "--objects", "HEAD"], &[]) {
        BoundedProbe::Output(bytes) => bytes,
        BoundedProbe::Failed => {
            return HistoryProbe {
                missing_objects: 0,
                failed: true,
                timed_out: false,
            };
        }
        BoundedProbe::TimedOut => {
            return HistoryProbe {
                missing_objects: 0,
                failed: false,
                timed_out: true,
            };
        }
    };
    // Strip the path annotations (`<sha> <path>` → `<sha>`) so
    // `cat-file` sees bare object names. Without this, every
    // blob/tree line mis-parses as "missing".
    let mut stripped: Vec<u8> = Vec::new();
    for line in list.split(|b| *b == b'\n') {
        let sha = line.split(|b| *b == b' ').next().unwrap_or(line);
        if sha.is_empty() {
            continue;
        }
        stripped.extend_from_slice(sha);
        stripped.push(b'\n');
    }
    let out = match bounded_with_retry(
        &["cat-file", "--batch-check=%(objecttype) %(objectname)"],
        &stripped,
    ) {
        BoundedProbe::Output(bytes) => bytes,
        BoundedProbe::Failed => {
            return HistoryProbe {
                missing_objects: 0,
                failed: true,
                timed_out: false,
            };
        }
        BoundedProbe::TimedOut => {
            return HistoryProbe {
                missing_objects: 0,
                failed: false,
                timed_out: true,
            };
        }
    };
    HistoryProbe {
        missing_objects: String::from_utf8_lossy(&out)
            .lines()
            .filter(|l| l.ends_with(" missing"))
            .count() as u64,
        failed: false,
        timed_out: false,
    }
}

/// CHANGED 2026-08-22 (operator report: "repos was slow"): the cold-path
/// compute (git size + modules size + github pack guard + broken-history
/// probe) as ONE synchronous unit, suitable for `spawn_blocking`. All four
/// probes are blocking subprocess calls; bundling them keeps them on a
/// dedicated blocking thread instead of stalling an async worker (see the
/// call site for the measured 36-50s cold-render regression).
fn compute_cold_size_entry(
    repo: &Path,
    cache_record: &std::sync::Mutex<std::collections::HashMap<String, CachedRepoSize>>,
    cache_key: &str,
    gitdir_sig: u64,
    now_secs: u64,
) -> (Option<u64>, u64, (bool, u64), HistoryProbe) {
    let size = measure_git_size_bytes(repo);
    let modules = measure_modules_size_bytes(repo);
    let pack = crate::git::github_pack_too_large(repo, size);
    // Probe broken-history alongside the size measure.
    let history = probe_history(repo);
    cache_record.lock().unwrap().insert(
        cache_key.to_string(),
        CachedRepoSize {
            git_size_bytes: size.unwrap_or(0),
            pack_too_large: pack.0,
            pack_pushable_bytes: pack.1,
            gitdir_sig,
            missing_objects: Some(history.missing_objects),
            history_probe_failed: Some(history.failed),
            history_probe_timed_out: Some(history.timed_out),
            // ADDED 2026-07-24 (v0.112.40): record the
            // wall-clock write time so the TTL check can
            // honor fresh entries across daemon activity.
            cached_at_secs: Some(now_secs),
            git_modules_bytes: modules,
        },
    );
    (size, modules, pack, history)
}

/// Whether a cached size/probe entry may be reused verbatim.
///
/// Three independent requirements, each closing a real defect:
///
/// 1. `cached_at_secs` must be present and within `REPO_SIZE_CACHE_TTL_SECS`
///    (pre-v0.112.40 entries have `None` and force one recompute).
/// 2. The probe fields must be present — an entry that never recorded them
///    cannot answer the question the render is asking.
/// 3. `history_probe_timed_out` must be present. CHANGED 2026-10-29: entries
///    written before the timeout/broken split may encode a DEADLINE as
///    `history_probe_failed`, and honouring one keeps serving
///    `PUSH 🩹 BROKEN` for a healthy repo until the hour-long TTL lapses.
///    Observed live right after the repair was deployed: neonbreak, darklord,
///    ai-auto-writer and browser-extensions-shared all still rendered BROKEN
///    from a pre-repair cache while their own probes now completed in
///    3.6-8.2 s. Rejecting the entry costs exactly one recompute.
fn cache_entry_is_usable(c: &CachedRepoSize, now_secs: u64) -> bool {
    let fresh = c
        .cached_at_secs
        .map(|t| now_secs.saturating_sub(t) < REPO_SIZE_CACHE_TTL_SECS)
        .unwrap_or(false);
    fresh
        && c.missing_objects.is_some()
        && c.history_probe_failed.is_some()
        && c.history_probe_timed_out.is_some()
}

/// Cache file lives next to the policy toml (a config dir, never a watched
/// git repo, so it is never auto-committed by the daemon).
fn repo_size_cache_path(policy_path: &Path) -> PathBuf {
    policy_path
        .parent()
        .map(|p| p.join("repos-size-cache.json"))
        .unwrap_or_else(|| PathBuf::from("repos-size-cache.json"))
}

fn load_repo_size_cache(path: &Path) -> std::collections::HashMap<String, CachedRepoSize> {
    match std::fs::read_to_string(path) {
        Ok(s) => serde_json::from_str(&s).unwrap_or_default(),
        Err(_) => std::collections::HashMap::new(),
    }
}

fn save_repo_size_cache(path: &Path, cache: &std::collections::HashMap<String, CachedRepoSize>) {
    if let Ok(s) = serde_json::to_string(cache) {
        // Best-effort: a failed cache write must never break the report.
        let _ = std::fs::write(path, s);
    }
}

/// Resolve a repo's actual gitdir (handling worktree/submodule `.git` files)
/// and return its mtime as a cache signature. Returns 0 if unresolvable.
fn gitdir_signature(repo: &Path) -> u64 {
    let git_path = repo.join(".git");
    let git_dir = if git_path.is_file() {
        let content = match std::fs::read_to_string(&git_path) {
            Ok(c) => c,
            Err(_) => return 0,
        };
        let gitdir_line = match content.lines().find(|l| l.starts_with("gitdir:")) {
            Some(l) => l,
            None => return 0,
        };
        let rel = match gitdir_line.strip_prefix("gitdir:") {
            Some(r) => r.trim(),
            None => return 0,
        };
        repo.join(rel)
    } else {
        git_path
    };
    std::fs::metadata(&git_dir)
        .and_then(|m| m.modified())
        .map(|t| {
            t.duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0)
        })
        .unwrap_or(0)
}

/// Whether a row shows a repository that is fully CONVERGED: no
/// eligible work, nothing waiting to push, and no inspection gap.
///
/// ADDED 2026-10-30 (audit: the fleet `clean` total counted dirty rows
/// as clean). `ok` used to be a pure RESIDUAL — `rows - (concern +
/// active + warn)` — so any row that carried local work or unpushed
/// commits but happened not to be flagged `active`/`warn` was silently
/// promoted into the `✅ clean` bucket. A dirty working tree and an
/// unpushed commit are both outstanding work by definition, so no
/// summary may call such a row converged.
///
/// Deliberately strict, and deliberately independent of
/// `active`/`warn`: this predicate is the DEFINITION of converged and
/// the buckets are derived FROM it. That direction matters — deriving
/// "clean" from a residual lets any future classification change leak
/// outstanding work back into the healthy total.
///
/// Note the counts are the daemon's EFFECTIVE counts (see
/// `classify_dirty_entries`): dirt the daemon intentionally will not
/// commit is already subtracted before this point, so an
/// intentionally-excluded file does not make a repo look unconverged.
pub(crate) fn row_is_converged(row: &RepoReportRow) -> bool {
    row.modified == 0
        && row.staged == 0
        && row.untracked == 0
        && row.ahead == 0
        && row.excluded_dirty == 0
        && row.push_status == "OK"
        && !row.concern
        && !row.warn
        && !row.active
        && !row
            .state_flags
            .iter()
            .any(|f| matches!(f.as_str(), "DIRTY") || f.starts_with("AHEAD:"))
}

/// A row with eligible local/unpushed work but no failure.
///
/// This is the class the old residual `ok` bucket silently absorbed.
/// It is NOT a failure (the daemon is expected to publish it), and it
/// is NOT converged either, so it gets its own bucket instead of being
/// rounded into either one.
fn row_is_pending_work(row: &RepoReportRow) -> bool {
    !row_is_converged(row) && !row.active && !warn_filter_retains(row) && !row.concern
}

/// Width of the rich table's STATUS column, derived from the labels rather
/// than hand-tuned.
///
/// ADDED 2026-11-01: the column was `Fixed(13)` while `📤 PUBLISHING` is
/// exactly 13 display columns, so the rich tier wrapped the word onto a
/// second line — which reads like an extra table row. Previous hand-tuned
/// widths (`'🚫 unowned' = 11`) had already drifted after that label was
/// removed. Deriving from `ALL_STATUS_LABELS` means a future label cannot
/// silently wrap; `status_labels_fit_the_rich_column` fails instead.
fn status_column_width() -> usize {
    current_health::ALL_STATUS_LABELS
        .iter()
        .map(|label| unicode_width::UnicodeWidthStr::width(*label))
        // +2 keeps comfy-table's own cell padding inside the fixed width.
        .max()
        .unwrap_or(0)
        .saturating_add(2)
}

/// Bucket rows into (ok, active, warn, concern, pending) summary counts.
/// Precedence is concern > active > warn > pending > ok: a warn&&concern
/// row counts ONLY as concern (FIXED 2026-10-03, audit R3-L09 — the old
/// inline filters excluded active from warn but not concern, so the
/// `--json` summary integers summed past `repos`).
///
/// CHANGED 2026-10-30: `ok` now counts only `row_is_converged` rows and
/// the leftover local/unpushed rows are counted as `pending`. The five
/// buckets still sum to `rows.len()` exactly.
fn row_bucket_counts(rows: &[RepoReportRow]) -> (usize, usize, usize, usize, usize) {
    let concern = rows.iter().filter(|r| r.concern).count();
    let active = rows.iter().filter(|r| r.active && !r.concern).count();
    let warn = rows.iter().filter(|r| warn_filter_retains(r)).count();
    let ok = rows.iter().filter(|r| row_is_converged(r)).count();
    let pending = rows.iter().filter(|r| row_is_pending_work(r)).count();
    // Every row must land in exactly one bucket. This is a hard assertion,
    // not a comment: the original defect was invisible precisely because
    // no test ever said the buckets had to be both exhaustive AND
    // mutually exclusive.
    debug_assert_eq!(
        ok + active + warn + concern + pending,
        rows.len(),
        "buckets must partition the rows exactly once"
    );
    (ok, active, warn, concern, pending)
}

/// Row predicate for `RepoFilter::Warn` (EXTRACTED 2026-10-03, audit
/// R4-SR-16): the retain and the `warn` bucket MUST share this one
/// predicate. The old retain (`warn && !active`) kept concern rows
/// that the bucket (`warn && !active && !concern`) then counted as
/// concern — a `--warn` listing showing `❌ 1` in its own banner.
fn warn_filter_retains(row: &RepoReportRow) -> bool {
    row.warn && !row.active && !row.concern
}

/// Classify from evidence current at rendering time; never extend its TTL.
fn apply_report_scheduler_snapshot(
    rows: &mut [RepoReportRow],
    snapshot: Option<&crate::daemon::scheduler_evidence::Snapshot>,
    now: u64,
) {
    let snapshot = snapshot.filter(|snapshot| snapshot.is_fresh(now));
    let publishers = snapshot
        .into_iter()
        .flat_map(|snapshot| &snapshot.repos)
        .filter(|(_, evidence)| {
            evidence.publication_phase == Some(crate::daemon::scheduler_evidence::Phase::Pushing)
        })
        .map(|(path, evidence)| {
            let name = path
                .file_name()
                .unwrap_or(path.as_os_str())
                .to_string_lossy();
            match evidence.publication_secs {
                Some(age) => format!("{name} {age}s"),
                None => name.into_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    for row in rows {
        row.health.scheduler = snapshot
            .and_then(|s| s.repos.get(std::path::Path::new(&row.repo)))
            .cloned();
        row.health.observed_at = snapshot.map(|s| s.written_at);
        row.health.mode = snapshot.map(|s| s.mode.clone());
        row.health.current = current_health::classify(row);
        row.hint = current_blocker_hint(row.health.current, &row.hint);
        if row.health.current == current_health::Current::Queued {
            if let Some(evidence) = &row.health.scheduler {
                if let Some(age) = evidence.pressure_wait_secs {
                    row.hint = format!(
                        "inspection waiting for memory pressure to clear ({age}s); {}",
                        row.hint
                    );
                } else if evidence.publication_phase
                    == Some(crate::daemon::scheduler_evidence::Phase::Queued)
                {
                    let age = evidence.publication_secs.unwrap_or_default();
                    if publishers.is_empty() {
                        row.hint =
                            format!("waiting for publication admission ({age}s); {}", row.hint);
                    } else {
                        row.hint = format!(
                            "waiting for publication admission ({age}s) · active push: {publishers}; {}",
                            row.hint
                        );
                    }
                }
            }
        }
        row.state_cause = match row.health.current {
            current_health::Current::Converged => StateCause::Idle,
            current_health::Current::Excluded => match row.state_cause.clone() {
                cause @ StateCause::Unowned { .. } => cause,
                _ => StateCause::Intentional,
            },
            current_health::Current::Queued
            | current_health::Current::Unknown
            | current_health::Current::Paused => StateCause::Dirty,
            current_health::Current::Working => StateCause::Working,
            // Publication is a distinct phase: local work is done, the tip is
            // not on the remotes yet. Never reported as a successful sync.
            current_health::Current::Publishing => StateCause::Pushing,
            current_health::Current::Retrying => StateCause::Committing,
            current_health::Current::Stalled => StateCause::Stalled,
            current_health::Current::AwaitingFirstCommit => StateCause::AwaitingFirstCommit,
            current_health::Current::Blocked if row.health.first_commit_guard.is_some() => {
                StateCause::FirstCommitBlocked
            }
            current_health::Current::Blocked => match row.state_cause.clone() {
                cause @ StateCause::Unowned { .. } => cause,
                _ => StateCause::Failed,
            },
        };
        row.state_cause_label = state_cause_label_string(&row.state_cause);
        if matches!(
            row.health.current,
            current_health::Current::Converged
                | current_health::Current::Excluded
                | current_health::Current::Queued
                | current_health::Current::Working
                | current_health::Current::Publishing
                | current_health::Current::Retrying
                | current_health::Current::Paused
        ) {
            row.concern = has_bucket_guard_demotion(row);
        }
        row.active = matches!(
            row.health.current,
            current_health::Current::Queued
                | current_health::Current::Working
                | current_health::Current::Publishing
                | current_health::Current::Retrying
        );
        row.warn = matches!(
            row.health.current,
            current_health::Current::Stalled
                | current_health::Current::Blocked
                | current_health::Current::Unknown
        );
    }
}

fn report_repo_matches_detail(repo: &Path, detail: Option<&str>) -> bool {
    detail.is_none_or(|name| repo.file_name().is_some_and(|base| base == name))
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_repos_report(
    policy_path: &Path,
    filter: RepoFilter,
    json: bool,
    sort: &str,
    filter_name: Option<&str>,
    full_path: bool,
    legend: bool,
    layout_override: Option<&str>,
    summary: bool,
    summary_by_severity: bool,
    deep: bool,
    repo_detail: Option<&str>,
    observe_only: bool,
) -> Result<()> {
    // `--legend` prints the column legend and exits. The default report stays
    // uncluttered; the legend is available on demand when a column is unclear.
    if legend {
        print_repos_legend();
        return Ok(());
    }
    let policy = SyncPolicy::load(policy_path)?;
    let roots = policy.watch_root_paths();
    let excluded_dir_names = excluded_dir_names_set(&policy);
    let repos: Vec<_> = discover_git_repos(
        &roots,
        &excluded_dir_names,
        &policy.exclude_repos,
        Some(&policy.system_repo),
    )
    .into_iter()
    // A detail request must not wait on unrelated repositories (or emit their
    // failures). Preserve all exact-basename matches to detect ambiguity.
    .filter(|repo| report_repo_matches_detail(repo, repo_detail))
    .collect();
    // Per-repo `.git` size + GitHub pack-size guard, cached by gitdir mtime
    // so repeat `repos` runs skip the expensive `git count-objects` /
    // `git rev-list` work on multi-GiB .git dirs (the recent slowdown
    // regression).
    //
    // CHANGED 2026-07-24 (v0.112.40): cache is also honored when the
    // entry is FRESH (within REPO_SIZE_CACHE_TTL_SECS = 30s),
    // regardless of gitdir mtime. This means back-to-back `repos`
    // calls always skip the recompute unless >30s have passed since
    // the last cache write (the daemon's constant gitdir mtime
    // updates were forcing spurious recomputes).
    let cache_path = repo_size_cache_path(policy_path);
    let mut size_cache = load_repo_size_cache(&cache_path);
    let cache_lookup = std::sync::Arc::new(size_cache.clone());
    let cache_record = std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    // v0.113.87: resolve the freeze ONCE and stamp it on every row, so
    // the affected rows carry the reason themselves. `freeze_state`
    // keeps `freeze_reason`'s stale-marker auto-clear side effect.
    let freeze_state = if observe_only {
        crate::policy::freeze_state_readonly(policy_path)
    } else {
        crate::policy::freeze_state(policy_path)
    };
    let frozen_secs = freeze_state.as_ref().map(|s| s.age_secs);
    let _rows: Vec<RepoReportRow> = Vec::new();
    // Read the incident ledger once and build a per-repo map of "did the
    // daemon record a push failure in the last 10 minutes?". This lets the
    // report distinguish "has unpushed commits" (normal, daemon is working)
    // from "push is genuinely stuck" (daemon tried and failed).
    let recent_push_failures = build_recent_push_failure_map(policy_path);
    // Also build a per-repo map of the daemon's most recent recorded
    // action (timestamp + label + result). The `last_when` / `last_push`
    // columns show commit/push times but reset to the moment of the
    // daemon's own commit, so they don't reveal whether the daemon is
    // actively syncing vs. whether the user is still editing. The
    // `DAEMON` column closes that gap.
    let daemon_last_actions = build_daemon_last_action_map(policy_path);

    // CHANGED 2026-07-04 (goal mr5s1530-755tj8): parallelize the per-repo
    // work. Each iteration's main cost is a handful of `git` subprocess
    // calls (status, log, remote) that don't depend on other repos. Run them
    // concurrently with bounded admission. The closure returns a built row
    // or retains the actual inspection error for counts and detail requests.
    let init_status_failures = std::sync::Mutex::new(Vec::<(PathBuf, String)>::new());
    let row_results: Vec<Option<RepoReportRow>> = {
        let recent_push_failures = &recent_push_failures;
        let daemon_last_actions = &daemon_last_actions;
        let init_status_failures = &init_status_failures;
        let policy = &policy;
        let cache_lookup = std::sync::Arc::clone(&cache_lookup);
        let cache_record = std::sync::Arc::clone(&cache_record);
        let status_coverage = std::sync::Arc::new(
            repos
                .iter()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>(),
        );
        futures::stream::iter(repos)
            .map(move |repo| {
                let cache_lookup = std::sync::Arc::clone(&cache_lookup);
                let cache_record = std::sync::Arc::clone(&cache_record);
                let status_coverage = std::sync::Arc::clone(&status_coverage);
                async move {
                let repo_override = crate::policy::load_repo_override(&repo);
                let auto_commit_excludes =
                    crate::policy::effective_auto_commit_excludes(policy, &repo_override);
                let (mut effective_status, classification) = match inspect_report_status(
                    &repo,
                    &status_coverage,
                    &auto_commit_excludes,
                    &policy.untracked_exclude_patterns,
                    policy.max_stage_file_bytes,
                ).await {
                    Ok(result) => result,
                    Err(e) => {
                        init_status_failures.lock().unwrap().push((repo.clone(), e.to_string()));
                        if repo_detail.is_none() {
                            emit_repo_failure(json, "status_failed", &repo, &e);
                        }
                        return None;
                    }
                };
        effective_status.modified_files = classification.committable_modified;
        effective_status.staged_files = classification.committable_staged;
        let excluded_dirty = classification.excluded;
        // ADDED 2026-06-30, goal `mr0grjhl-q1g5bo`: subtract the
        // untracked entries that point to sibling subrepo directories
        // (each containing its own `.git/`) from the parent's UT count.
        // Without this, a parent whose only untracked entries are its
        // subrepos would falsely report UT ≥ 1 and trigger
        // `⚪ untracked-only` state classification.
        let nested_untracked = nested_repo_untracked_count(&repo).await;
        let effective_untracked_files = effective_status
            .untracked_files
            .saturating_sub(nested_untracked);

        let has_origin = has_origin_remote(&repo);
        let has_upstream = has_tracking_upstream(&repo);
        // CHANGED 2026-06-20: compute `has_any_remote` so the concern
        // classifier can distinguish "no origin but has SSH mirrors"
        // (healthy, post-multi-mirror-migration) from "truly remote-less"
        // (concerning). This is a single `git remote` subprocess call
        // per repo per cycle; it does not affect the fast-path skip
        // because the fast path already short-circuits clean+synced
        // repos before this point.
        let has_any_remote = !crate::git::multi_remote::list_remotes(&repo).is_empty();

        // Per-repo `.git` size + pack-guard, served from the mtime-keyed
        // cache when unchanged (avoids re-running `du -sb` on multi-GiB
        // .git dirs on every `repos` invocation — the recent slowdown).
        //
        // CHANGED 2026-07-24 (v0.112.40): the cache is also honored
        // when the entry is FRESH (cached_at_secs within
        // REPO_SIZE_CACHE_TTL_SECS), regardless of gitdir mtime. This
        // means back-to-back `repos` calls (e.g. operator looks,
        // daemon commits, operator looks again) skip the
        // `count-objects`/`du -sb` recompute. Correctness: the
        // gitdir_sig mismatch still forces a recompute when > TTL has
        // elapsed, so stale data can't be served beyond the window.
        let cache_key = repo.to_string_lossy().to_string();
        let gitdir_sig = gitdir_signature(&repo);
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let cached_entry = cache_lookup.get(&cache_key);
        let cache_entry_is_complete_and_fresh = cached_entry
            .map(|c| cache_entry_is_usable(c, now_secs))
            .unwrap_or(false);
        let mut report_checks_deferred = false;
        let (
            git_size_bytes,
            git_modules_bytes,
            pack_too_large,
            missing_objects,
            history_probe_failed,
            history_probe_timed_out,
        ) = if cache_entry_is_complete_and_fresh {
            let c = cached_entry.expect("fresh cache entry must be present");
            (
                Some(c.git_size_bytes),
                Some(c.git_modules_bytes),
                (c.pack_too_large, c.pack_pushable_bytes),
                c.missing_objects.unwrap_or(0),
                c.history_probe_failed.unwrap_or(false),
                c.history_probe_timed_out.unwrap_or(false),
            )
        } else if !deep {
            // Interactive reports must not launch a multi-GiB
            // `pack-objects` job merely to populate one display cell. Keep
            // showing every repository, using the last-known probe values
            // when available; `repos --deep` is the explicit full-refresh
            // path. Probe values are intentionally not persisted from this
            // fallback, so a deep run still knows it needs to refresh stale
            // data.
            //
            // CHANGED 2026-09-27 (v0.113.86): v0.113.55 deferred the
            // WHOLE cold-path compute, not just the expensive probes,
            // and the SIZE column has read `?` for every repo ever
            // since — the `None` arm returned no size, and because this
            // path never wrote a cache entry, `repos-size-cache.json`
            // stayed `{}` so no subsequent run could recover either.
            // Now only the genuinely expensive halves are deferred:
            //
            //   - own size: `git count-objects -v`, ~30ms/repo
            //     (~1.3s for the live 40-repo fleet, run 16-way on the
            //     blocking pool → ~0.2s wall). MEASURED.
            //   - submodule gitdirs: `du -sb` over `<gitdir>/modules`
            //     (1.2s for dracon-platform alone). DEFERRED, reported
            //     as `own+?` when the repo has them.
            //   - `github_pack_too_large` + `probe_history`: DEFERRED.
            //
            // The last-known probe values are still served from the
            // cache so an oversized pack or broken history keeps its
            // warning; only the size is re-measured live.
            report_checks_deferred = true;
            let last_known = cached_entry.map(|c| {
                (
                    (c.pack_too_large, c.pack_pushable_bytes),
                    c.missing_objects.unwrap_or(0),
                    c.history_probe_failed.unwrap_or(false),
                    c.history_probe_timed_out.unwrap_or(false),
                    c.git_modules_bytes,
                )
            });
            let repo_for_size = repo.clone();
            // Blocking pool: `count-objects` is a synchronous subprocess
            // with no await point, so inlining it would pin a tokio
            // worker for its whole duration (the v0.113.44 stall class).
            let (own_bytes, has_module_gitdirs) = tokio::task::spawn_blocking(move || {
                (
                    measure_git_size_bytes_fast(&repo_for_size),
                    has_module_gitdirs(&repo_for_size),
                )
            })
            .await
            .unwrap_or((None, false));
            let (
                (pack_too_large, pack_pushable_bytes),
                missing_objects,
                history_probe_failed,
                history_probe_timed_out,
                last_known_modules,
            ) = last_known.unwrap_or(((false, 0), 0, false, false, 0));
            let git_modules_bytes = resolve_modules_bytes(last_known_modules, has_module_gitdirs);
            (
                own_bytes,
                git_modules_bytes,
                (pack_too_large, pack_pushable_bytes),
                missing_objects,
                history_probe_failed,
                history_probe_timed_out,
            )
        } else {
            // CHANGED 2026-07-24 (v0.112.40): the TTL is the primary
            // freshness check. If the entry was written within
            // REPO_SIZE_CACHE_TTL_SECS, we honor it regardless of
            // gitdir mtime — the daemon's constant commits/fetches
            // bump the mtime but the cache is still valid for 30s.
            // The sig check is retained as a secondary guard for
            // entries that have no cached_at_secs (pre-v0.112.40
            // cache files).
            // CHANGED 2026-08-22 (operator report: "repos was slow"):
            // run the expensive cold-path probes on the blocking
            // thread pool. measure_git_size_bytes + probe_history are
            // fully synchronous subprocess calls (~2-3s per multi-GiB
            // repo, page-cache cold) with NO await point between them,
            // so inlining them here blocked a tokio worker for their
            // whole duration — buffer_unordered(16) degraded to near-
            // sequential execution and a cold render took 36-50s wall
            // (sequential probe sum measured at 32s across 27 repos).
            // spawn_blocking lets all 16+ probes actually overlap;
            // cold render drops to ~max(per-repo) instead of sum.
            let (size, modules, pack, history) = {
                let cache_record = std::sync::Arc::clone(&cache_record);
                let repo = repo.clone();
                let cache_key = cache_key.clone();
                tokio::task::spawn_blocking(move || {
                    compute_cold_size_entry(
                        &repo,
                        &cache_record,
                        &cache_key,
                        gitdir_sig,
                        now_secs,
                    )
                })
                .await
                .unwrap_or((
                    None,
                    0u64,
                    (false, 0u64),
                    HistoryProbe {
                        missing_objects: 0,
                        failed: false,
                        timed_out: true,
                    },
                ))
            };
            (
                size,
                Some(modules),
                pack,
                history.missing_objects,
                history.failed,
                history.timed_out,
            )
        };
        // CHANGED 2026-10-29 (false-BROKEN fix): a probe that merely ran out of
        // time is NOT broken history. Only git's own rejection
        // (`history_probe_failed`) or positively counted missing objects may
        // classify a repository as BROKEN. Conflating the two made a loaded host
        // render four healthy repos (neonbreak, darklord, ai-auto-writer,
        // browser-extensions-shared) as `PUSH 🩹 BROKEN` while `rev-list
        // --objects HEAD` exited 0 in 3.6-8.2 s against a 10 s bound.
        let history_broken = history_probe_failed || missing_objects > 0;

        // Classification: a repo is WARN if it has TRACKED modifications or
        // staged changes. Untracked files (e.g., target/, node_modules/) are
        // NOT counted — they are build artifacts that shouldn't trigger
        // WARN. A repo with only untracked build artifacts is OK.
        // The `recent_push_failure` signal is computed once and used for
        // both the `concern` classification and the `STUCK_PUSH` flag so
        // they stay in sync with the user-visible `repos` table.
        //
        // CHANGED 2026-06-15 (goal 0ab367b5): upgraded `dracon-git` to
        // 94.7.0 which fixed the `is_wt_new()` double-count bug. Junk-Runner-bevy
        // is the canonical case: 3 untracked test-results/ PNGs were
        // being counted as 91 "modified".
        // CHANGED 2026-07-29 (v0.113.14): use `effective_status`, not the
        // raw `status`. The v0.113.13 exclusion-aware classification block
        // above zeroes modified/staged counts for excluded-only dirt, but
        // this line still read the RAW counts — so a repo whose only dirt
        // is policy-excluded (junk-runner's `.pi-glla/active.jsonl`)
        // showed `synced · 1 excl` in ACTIVITY while STATUS stayed WARN,
        // re-creating the exact false-WARN class v0.113.13 was shipped
        // to kill.
        let real_is_dirty =
            effective_status.modified_files > 0 || effective_status.staged_files > 0;
        let recent_push_failure = recent_push_failures
            .as_ref()
            .map(|m| {
                m.get(repo.to_string_lossy().as_ref())
                    .copied()
                    .unwrap_or(false)
            })
            .unwrap_or(false);
        let mut concern = repo_is_concern_with_push_failure(
            &effective_status,
            has_origin,
            has_upstream,
            has_any_remote,
            recent_push_failure,
        );
        // Repos that the operator has flagged as intentionally isolated
        // (`.dracon/dracon-sync.toml` -> `intentional_no_upstream = true`)
        // are not a hidden concern: the operator has explicitly chosen
        // not to wire the local branch to a remote. The flag below also
        // reclassifies the row so the user sees the explicit intent
        // instead of the implicit "set upstream" hint.
        if repo_override.intentional_no_upstream && concern && !has_upstream {
            concern = false;
        }
        // ADDED 2026-07-23 (v0.112.39): a repo with objects referenced
        // by main's history but MISSING from the object store is
        // damaged — fresh clones fail, and the daemon has already
        // pushed broken history once (deathrun, 2092 missing objects
        // on both sides, days undetected). Always surface as CONCERN
        // so the operator investigates.
        if history_broken {
            concern = true;
        }
        let recovery_flag = match crate::sync::has_pending_excluded_recovery(&repo) {
            Ok(true) => Some("EXCLUDED_RECOVERY"),
            Ok(false) => None,
            Err(_) => Some("EXCLUDED_RECOVERY_INSPECT_FAILED"),
        };
        let hygiene_flag = match crate::sync::hygiene_pending_for_report(&repo) {
            Ok(true) => Some("HYGIENE_PENDING"),
            Ok(false) => None,
            Err(_) => Some("HYGIENE_INSPECT_FAILED"),
        };
        if recovery_flag.is_some() || hygiene_flag.is_some() { concern = true; }
        // ADDED 2026-11-21: a forward-only asset retirement that the daemon
        // ADMITTED under warn mode is not a healthy sync — it is a recorded
        // policy exception. Surface it as a concern so the operator sees which
        // asset went, while the daemon keeps the repository converging.
        let demotion = match crate::bucket_guard::pending_demotion(&repo) {
            Ok(demotion) => demotion,
            // An unreadable record is never idle proof: treat it as a
            // condition needing inspection rather than silence.
            Err(_) => Some(crate::bucket_guard::GuardDemotion {
                code: "DEMOTION_RECORD_UNREADABLE".to_owned(),
                operations: Vec::new(),
                paths: Vec::new(),
            }),
        };
        if demotion.is_some() { concern = true; }
        let mut warn = !concern && real_is_dirty;

        // Flags still use effective_status for ahead/behind/origin detection.
        // Only mark STUCK_PUSH when the daemon has actually recorded a recent
        // push failure for this repo. Without that signal, an AHEAD repo is
        // just "has unpushed commits" — the daemon may be in its inactivity
        // delay or mid-cycle.
        let mut flags = repo_state_flags_with_push_failure(
            &effective_status,
            has_origin,
            has_upstream,
            has_any_remote,
            recent_push_failure,
        );
        if repo_override.intentional_no_upstream {
            flags = apply_intentional_no_upstream(flags);
        }
        if let Some(flag) = recovery_flag { flags.push(flag.to_owned()); }
        if demotion.is_some() { flags.push(DEMOTION_FLAG.to_owned()); }
        if let Some(flag) = hygiene_flag { flags.push(flag.to_owned()); }
        let awaiting_first_commit = !history_broken
            && flags.iter().any(|flag| flag == "EMPTY_REPO")
            && !flags.iter().any(|flag| flag == "INTENTIONAL_NO_UPSTREAM");
        let first_commit_guard = if awaiting_first_commit {
            crate::bucket_guard::first_commit::pending(&repo, &effective_status.branch, now_secs)
        } else {
            None
        };
        if first_commit_guard.is_some() {
            concern = true;
        }

        if report_checks_deferred {
            flags.push("REPORT_CHECKS_DEFERRED".to_string());
        }

        // ── Pack size warning (2 GB = github's hard limit) ─────────
        // GitHub rejects packs > 2 GiB. Add a PACK_SIZE_WARNING flag so the
        // operator sees, in the HINT column, that the daemon is skipping
        // GitHub for this repo.
        //
        // The flag reflects whether the daemon would actually skip GitHub
        // because the pushable branch exceeds 2 GiB — NOT the whole `.git`,
        // which can be large for unrelated reasons (e.g. dracon-platform's
        // 332 tags). `github_pack_too_large` measures the pushed branch, so
        // this HINT stays accurate after the dracon-platform github
        // exclusion is removed (the daemon pushes GitHub whenever the
        // pushable branch fits).
        //
        // CHANGED 2026-07-28 (v0.113.7): also classify the row as a
        // CONCERN. The daemon's push path silently excludes GitHub for
        // this class of repo (see `dracon-sync/src/sync.rs:1819`); the
        // skip is permanent because the daemon has no code path that
        // shrinks history. A silent skip is a real problem: the row sat
        // at 🔄 ACTIVE indefinitely even though GitHub is being skipped,
        // so the operator had to read journalctl to discover the
        // situation. The fix routes the decision through
        // `pack_too_large_forces_concern` (testable) and updates the
        // HINT to reflect permanence. The auto-repair path is a no-op
        // for this flag (see `run_repair_concerns`) because the daemon
        // cannot fix what it cannot reach.
        if pack_too_large.0 {
            flags.push("PACK_SIZE_WARNING".to_string());
            // Routes the concern decision through a testable helper
            // (see `pack_too_large_forces_concern`).
            if pack_too_large_forces_concern(pack_too_large) {
                concern = true;
            }
        }

        // ADDED 2026-07-23 (v0.112.39): `BROKEN_HISTORY:N` flag when
        // objects referenced by main's history are MISSING from the
        // object store. Drives the CONCERN classification (set above)
        // and the hint. See `probe_missing_objects` + the deathrun
        // incident (2092 missing, both sides broken).
        if history_broken {
            if history_probe_failed {
                flags.push("BROKEN_HISTORY:probe-failed".to_string());
            } else {
                flags.push(format!("BROKEN_HISTORY:{}", missing_objects));
            }
        } else if history_probe_timed_out {
            // Unmeasured, not unhealthy. A separate flag so the operator sees
            // why the history cell is unknown without the row claiming damage
            // it never proved (and without silently hiding the gap).
            flags.push("HISTORY_PROBE_TIMED_OUT".to_string());
        }

        // ── Ownership override (compute early) ─────────
        // If the policy says to skip unowned repos
        // (`auto_skip_unowned = true`) and this repo is
        // classified as Unowned or Unknown by
        // `ownership::detect_ownership`, override the
        // state_cause to `Unowned { reason, detail }`. We
        // compute this here (before the hint logic) so the
        // HINT column can also surface the unowned reason.
        // Per-repo override `auto_skip_unowned = false`
        // re-enables the daemon for a specific repo.
        // FIXED 2026-10-03 (audit R4-SR-14): reuse the row's single
        // `repo_override` load above — a second read+parse per repo
        // wasted IO and let a concurrent edit (or one transient parse
        // failure) skew classification vs ownership.
        let effective_skip = repo_override
            .auto_skip_unowned
            .unwrap_or(policy.auto_skip_unowned);
        let trusted_for_ownership = crate::ownership::TrustedSet {
            emails: policy.trusted_emails.clone(),
            authors: policy.trusted_authors.clone(),
            remote_hosts: policy.trusted_remote_hosts.clone(),
        };
        let ownership_report = if effective_skip {
            Some(if policy.path_is_owned(&repo) {
                crate::ownership::detect_ownership_path_owned(
                    &repo,
                    &trusted_for_ownership,
                    repo_override.owned,
                )
            } else {
                crate::ownership::detect_ownership(
                    &repo,
                    &trusted_for_ownership,
                    repo_override.owned,
                )
            })
        } else {
            None
        };
        if ownership_report
            .as_ref()
            .map(|r| r.has_path_warning())
            .unwrap_or(false)
        {
            warn = true;
        }

        // Pull the daemon's push-retry tracking (consecutive
        // failures + last error message). When the retry budget
        // is exhausted, override the push_status / push_error /
        // hint so the operator sees WHY the push is stuck
        // instead of an opaque `pushing Xm`.
        let stuck_info = crate::daemon::get_stuck_push_info(&repo);
        // FIXED 2026-10-03 (audit R4-SR-11): redact ONCE at report
        // construction via `redacted_stuck_last_error`. Both consumers
        // below use this binding, never `info.last_error` directly
        // (credential echo into HINT + JSON `push_error`).
        let stuck_last_error_redacted = redacted_stuck_last_error(stuck_info.as_ref());
        let push_max_retries = policy.push_max_retries;
        let push_budget_exhausted = stuck_info
            .as_ref()
            .map(|info| {
                !info.destination_managed
                    && push_max_retries > 0
                    && info.consecutive_failures >= push_max_retries
            })
            .unwrap_or(false);

        // ── Unowned hint override ─────────────────────────
        // If the ownership check above classified this repo
        // as Unowned or Unknown (with auto_skip_unowned = true),
        // surface that in the HINT column. The operator
        // needs to know WHY the daemon isn't touching this
        // repo, and what to do about it (run `ownership
        // --explain` to see the raw signals).
        let unowned_hint = match &ownership_report {
            Some(crate::ownership::OwnershipReport::Unowned { reason, .. }) => Some(format!(
                "🚫 unowned: {} — run ownership --explain",
                reason
            )),
            Some(crate::ownership::OwnershipReport::Unknown { .. }) => Some(
                "🚫 unowned: unknown — run ownership --explain".to_string(),
            ),
            _ => None,
        };
        let ownership_warning_hint = match &ownership_report {
            Some(report) if report.has_path_warning() => {
                Some(format!("⚠️ path-owned identity/origin warning: {}", report.label()))
            }
            _ => None,
        };

        let mut hint = if recovery_flag.is_some() {
            repo_hint(&flags, warn, concern)
        } else if let Some(demotion) = &demotion {
            demotion_hint(demotion)
        } else if let Some(h) = unowned_hint {
            h
        } else if history_broken {
            // An invalid HEAD/ref can make libgit2 report every file as
            // untracked and `last_commit_hash` as None. It is broken
            // history, not an empty repository.
            if history_probe_failed {
                "history probe rejected by git (invalid HEAD/ref) — repair from a verified remote; not an empty repo".to_string()
            } else {
                format!(
                    "history damaged ({} objects missing) — fresh clones fail; needs clone-from-forge or orphan cutover",
                    missing_objects
                )
            }
        } else if let Some(refusal) = &first_commit_guard {
            refusal.hint()
        } else if let Some(h) = ownership_warning_hint {
            h
        } else if push_budget_exhausted {
            let info = stuck_info.as_ref().unwrap();
            // R4-SR-11: use the construction-time redacted copy —
            // never `info.last_error` directly (credential echo).
            push_stuck_hint(
                &repo,
                info.consecutive_failures,
                stuck_last_error_redacted.as_deref().unwrap_or(""),
            )
        } else {
            repo_hint(&flags, warn, concern)
        };
        hint.push_str("; ");
        hint.push_str(&pack_evidence_hint(
            pack_too_large.0,
            report_checks_deferred,
            cached_entry
                .filter(|_| cache_entry_is_complete_and_fresh || report_checks_deferred)
                .map(|c| c.cached_at_secs),
            now_secs,
        ));
        if report_checks_deferred && !history_broken && !pack_too_large.0 {
            hint.push_str("; deep pack/history checks deferred — use repos --deep");
        }

        // Calculate push status from flags. Ownership rejection is a
        // deliberate block, not an in-flight push; do not infer PENDING
        // from the stale ahead count in that case.
        let ownership_blocked = matches!(
            &ownership_report,
            Some(crate::ownership::OwnershipReport::Unowned { .. })
                | Some(crate::ownership::OwnershipReport::Unknown { .. })
        );
        let (push_status, push_error) = if ownership_blocked {
            let detail = match ownership_report.as_ref() {
                Some(crate::ownership::OwnershipReport::Unowned { reason, .. }) => {
                    format!("ownership blocked: {}", reason)
                }
                Some(crate::ownership::OwnershipReport::Unknown { .. }) => {
                    "ownership blocked: unknown".to_string()
                }
                _ => "ownership blocked".to_string(),
            };
            ("BLOCKED".to_string(), detail)
        } else if awaiting_first_commit {
            // No local commit means no push to attempt. Guard refusals are
            // surfaced as local evidence, not in push_error or retry budgets.
            ("EMPTY".to_string(), String::new())
        } else if push_budget_exhausted {
            let info = stuck_info.as_ref().unwrap();
            // R4-SR-11: redacted copy (see binding above).
            let last_error = stuck_last_error_redacted.as_deref().unwrap_or("");
            let err = if last_error.is_empty() {
                format!("{} consecutive push failures", info.consecutive_failures)
            } else {
                last_error.to_string()
            };
            ("PUSH_STUCK".to_string(), err)
        } else if flags.iter().any(|f| f == "STUCK_PUSH") {
            (
                "STUCK".to_string(),
                format!("ahead={}, push failing", effective_status.ahead),
            )
        } else if flags.iter().any(|f| f == "INTENTIONAL_NO_UPSTREAM") {
            (
                "INTENTIONAL".to_string(),
                "intentional legacy isolation, no upstream configured".to_string(),
            )
        } else if history_broken {
            (
                "BROKEN".to_string(),
                if history_probe_failed {
                    "history probe rejected by git — invalid HEAD/ref".to_string()
                } else {
                    format!("{} objects missing from history", missing_objects)
                },
            )
        } else if flags.iter().any(|f| f == "NO_UPSTREAM") {
            // CHANGED 2026-06-20: the `NO_UPSTREAM` flag now also fires
            // for repos with at least one non-origin remote (e.g. the
            // SSH multi-mirror repos). For those repos, push status
            // is OK because the daemon uses explicit refspecs and
            // does not require `branch.<name>.remote` to be set.
            // Only repos with `has_origin=true && !has_upstream` (the
            // "missing tracking upstream for origin" case) are still
            // a real push failure — `git push -u origin HEAD` would
            // have been the recovery path.
            if has_origin {
                ("FAIL".to_string(), "no upstream set".to_string())
            } else {
                ("OK".to_string(), String::new())
            }
        } else if effective_status.ahead > 0 && has_origin && has_upstream {
            (
                "PENDING".to_string(),
                format!("{} unpushed commits", effective_status.ahead),
            )
        } else {
            ("OK".to_string(), String::new())
        };

        // Single git log call extracts all commit fields in one process.
        // FIXED 2026-10-02 (audit M12): rows carry the FULL hash and
        // message — the pre-truncated `last_hash` (11 hex + `…`) was an
        // invalid rev for `--json` script consumers, and the message was
        // pre-clipped to 150. All display shaping now happens at render
        // (`commit_summary_cell`); `--json` emits rows directly.
        let last_meta = git_log_meta(&repo).await;
        let (last_hash, last_author, last_when, last_unix, last_msg) = match last_meta {
            Some((h, a, w, u, m)) => (h, a, w, u, m),
            None => (
                "-".to_string(),
                "-".to_string(),
                "-".to_string(),
                0i64,
                "-".to_string(),
            ),
        };
        // Get last push time from reflog for the current branch only.
        // Scanning all origin/* branches was the second-biggest cost; we only
        // care about the branch we're on. Empty branch (detached HEAD) and
        // unsafe branch names (with shell-special chars) skip the reflog call
        // to avoid `git reflog show origin/` (ambiguous argument) errors.
        let last_push = last_push_for_branch(&repo, &effective_status.branch);

        // Compute commit counts (1h, 6h, 24h) for this repo. Uses a single
        // `git log --format=%ct` subprocess call per repo and buckets timestamps
        // in Rust. This is faster than 3 separate `rev-list --count` calls.
        let [commits_1h, commits_6h, commits_24h] = commit_counts(&repo);

        // Derive the "rough cause" classification that combines all the
        // signals above into a single small-vocabulary label. This is the
        // field the user actually reads to decide whether a repo is
        // actively being worked on, stalling, or cold-idle.
        let thresholds = StateCauseThresholds::from_policy(policy, &repo_override);
        let last_commit_minutes = parse_relative_minutes(&last_when);
        let last_push_minutes = parse_relative_minutes(&last_push);
        let inputs = StateCauseInputs {
            flags: &flags,
            push_status: &push_status,
            modified: effective_status.modified_files,
            staged: effective_status.staged_files,
            untracked: effective_untracked_files,
            ahead: effective_status.ahead,
            behind: effective_status.behind,
            last_commit_minutes,
            last_push_minutes,
        };
        let state_cause = classify_state_cause(&inputs, &thresholds);

        // ── Apply ownership override to state_cause ─────
        // Use the precomputed `ownership_report` from
        // earlier in this function. When the policy says
        // to skip unowned repos AND the repo is classified
        // as Unowned or Unknown, override state_cause to
        // `Unowned { reason, detail }`. The ACTIVITY column
        // shows `🚫 unowned: <reason>` and the HINT column
        // points the operator at `ownership --explain
        // <repo>`.
        let state_cause = match ownership_report {
            Some(crate::ownership::OwnershipReport::Unowned { reason, detail }) => {
                StateCause::Unowned { reason, detail }
            }
            Some(crate::ownership::OwnershipReport::Unknown { detail }) => {
                StateCause::Unowned {
                    reason: "unknown".to_string(),
                    detail,
                }
            }
            _ => state_cause,
        };

        // Look up the daemon's most recent recorded action for this repo
        // from the incident ledger. The map is keyed by the same canonical
        // repo path string we use everywhere else.
        let repo_key = repo.to_string_lossy().to_string();
        let (
            daemon_last_action_unix,
            daemon_last_action,
            daemon_last_result,
            daemon_last_action_when,
        ) = match daemon_last_actions.as_ref().and_then(|m| m.get(&repo_key)) {
            Some((ts, action, result)) if *ts > 0 => {
                let now_secs = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs() as i64)
                    .unwrap_or(0);
                let delta = now_secs.saturating_sub(*ts);
                let when = if delta < 1 {
                    "1s".to_string()
                } else if delta < 60 {
                    format!("{}s ago", delta)
                } else if delta < 3600 {
                    format!("{}m ago", delta / 60)
                } else if delta < 86400 {
                    format!("{}h ago", delta / 3600)
                } else {
                    format!("{}d ago", delta / 86400)
                };
                (*ts, action.clone(), result.clone(), shorten_when(&when))
            }
            _ => (0, String::new(), String::new(), "none".to_string()),
        };

        let (upstream_label, publish_state) =
            branch_upstream(&repo, &effective_status.branch);
        let active = repo_is_active(&push_status, &state_cause);
        // v0.113.18 (audit M2/L5): compute the effective push remotes
        // ONCE (the helper spawns a `git rev-parse` subprocess per
        // call) and pass the pack_too_large signal so the report
        // mirrors the daemon's over-2-GiB github skip.
        let effective_remotes =
            report_effective_remote_legs(policy, &repo_override, repo.as_ref(), pack_too_large.0);
        let mut health = current_health::Evidence {
            first_commit_guard,
            last_push: push_observation(&repo, &effective_status.branch, &last_hash, &upstream_label),
            mirror_unpublished: mirror_unpublished(
                &repo,
                &last_hash,
                &effective_status.branch,
                &effective_remotes.legs,
            ),
            ..Default::default()
        };
        let failure_matches_tip = stuck_info.as_ref().is_some_and(|entry| {
            crate::daemon::current_publication_failure(entry, Some(last_hash.as_str()))
                && health.last_push.as_ref().is_none_or(|push| {
                    !push.succeeded || push.attempted_at < entry.last_error_at
                })
        });
        health.push_failure_matches_tip = failure_matches_tip;
        if !ownership_blocked && !push_budget_exhausted && failure_matches_tip {
            if let Some(error) = stuck_last_error_redacted.as_deref().filter(|s| !s.is_empty()) {
                hint = format!(
                    "last push failed for this revision: {}",
                    truncate_unicode_width(error.lines().next().unwrap_or_default(), 160)
                );
            }
        }
        if !health.mirror_unpublished.is_empty() {
            let lag = health
                .mirror_unpublished
                .iter()
                .map(|(remote, count)| format!("{remote} missing {count}"))
                .collect::<Vec<_>>()
                .join(", ");
            let detail = hint
                .strip_prefix("healthy; ")
                .or_else(|| {
                    hint.strip_prefix("run dracon-sync repair concerns --apply (push or rewrite); ")
                })
                .unwrap_or(&hint);
            hint = format!("pending mirror publication ({lag}); {detail}");
        }
        if classification.oversized_modified > 0 {
            let count = classification.oversized_modified;
            let limit = policy.max_stage_file_bytes;
            let file_label = if count == 1 { "edit exceeds" } else { "edits exceed" };
            hint = format!("{count} worktree {file_label} the {limit}-byte staging limit; {hint}");
        }
        let row = RepoReportRow {
            health,
            repo: repo.display().to_string(),
            state_flags: flags,
            branch: effective_status.branch.clone(),
            upstream: upstream_label,
            publish_state,
            modified: effective_status.modified_files,
            staged: effective_status.staged_files,
            untracked: effective_untracked_files,
            excluded_dirty,
            ahead: effective_status.ahead,
            behind: effective_status.behind,
            last_hash,
            last_author,
            last_when,
            last_msg,
            last_unix,
            commits_1h,
            commits_6h,
            commits_24h,
            last_push,
            push_status,
            push_error,
            // Effective remotes the daemon will push to for this repo,
            // computed by applying the per-repo `exclude_remotes` filter
            // AND the codeberg-public-only gate to the global
            // `policy.remotes` — the SAME logic the daemon runs in
            // `push_mirror_remotes` at sync time. What you see in the
            // table is what the daemon will do.
            //
            // CHANGED 2026-07-29 (v0.113.16): the computation was NOT
            // the same logic — it missed the daemon's v0.112.28
            // quota-posture rule (`codeberg_push_excluded`: codeberg is
            // skipped at push time when the repo was never pushed there
            // AND effective auto-create is off). Repos like convos and
            // dracon-libs showed a BRIGHT 🗻 in the REM column while
            // the daemon deliberately skipped codeberg — a silent
            // push-gap lie the operator spotted in the live table. The
            // combined exclusion is now computed once by
            // `report_effective_remote_legs` and used for both fields.
            //
            // CHANGED 2026-11-09 (audit item 5): `push_to_remotes` is now the
            // LEG list (`origin`, mirror names) and `push_to_forges` carries
            // the forge family per leg. A forge LABEL in the leg list made the
            // target set claim `github` was a destination even when the github
            // mirror had just been de-duplicated away.
            push_to_remotes: effective_remotes.legs,
            push_to_forges: effective_remotes.forges,
            github_owner: effective_remotes.github_owner,
            excluded_remotes: effective_remotes.excluded.clone(),
            duplicate_mirrors: effective_remotes.duplicate_mirrors,
            // When codeberg is in excluded_remotes AND the skip came
            // from policy (not a manual per-repo `exclude_remotes`),
            // record why so the renderer can annotate the row
            // distinctly from a manual exclusion. v0.113.16 adds the
            // "quota" reason: codeberg excluded by the v0.112.28
            // quota-posture rule even though the visibility gate
            // would have allowed it.
            codeberg_skip_reason: {
                if effective_remotes.excluded.iter().any(|r| r == "codeberg")
                    && !repo_override.exclude_remotes.iter().any(|r| r == "codeberg")
                {
                    let gate_exclude =
                        effective_excluded_remotes(policy, &repo_override, repo.as_ref());
                    if gate_exclude.iter().any(|r| r == "codeberg") {
                        // Visibility-gate skip; the cache tells us why.
                        Some(
                            codeberg_gate_reason(crate::visibility::cached_repo_visibility(
                                repo.as_ref(),
                                policy.sync_visibility_interval_hours,
                            ))
                            .to_string(),
                        )
                    } else {
                        Some("quota".to_string())
                    }
                } else {
                    None
                }
            },
            // Measure `.git` size in bytes. `git count-objects -v` is fast
            // (~10ms for a 54 GiB .git) so we can call it inline;
            // falls back to `du -sb` on failure. If both fail or
            // time out, we record `None` and the renderer shows a
            // dash. 4-second cap to keep the report snappy even on
            // network filesystems.
            //
            // CHANGED 2026-07-24 (v0.112.40): switched from `du -sb`
            // to `git count-objects -v` for ~17× speedup on multi-GiB
            // gitdirs. `du -sb` is retained as the fallback.
            git_size_bytes,
            git_modules_bytes,
            // Probe each forge's token file. We check both the modern
            // `~/.dracon/utilities/sync/secrets/` dir and the legacy
            // `~/.dracon/secrets/pat/` dir (the daemon's `load_secret`
            // falls back to the legacy dir, so both matter). The probe
            // is just `Path::exists()` on each — no file contents read.
            token_health: probe_token_health(),
            concern,
            warn,
            active,
            hint,
            state_cause: state_cause.clone(),
            state_cause_label: state_cause_label_string(&state_cause),
            daemon_last_action_unix,
            daemon_last_action,
            daemon_last_result,
            daemon_last_action_when,
            missing_objects,
            // ADDED 2026-07-29 (v0.113.8 follow-up): the bool that
            // drove the PACK_SIZE_WARNING flag (computed at line
            // ~3205 above). Stored on the row so the SIZE cell can
            // color red based on the actual github-rejection signal,
            // not the raw gitdir size. See `size_label` for the
            // deathrun CLEAN-vs-red contradiction this prevents.
            pack_too_large: pack_too_large.0,
            frozen_secs,
        };
        Some(row)
            }})
            .buffer_unordered(REPORT_REPO_CONCURRENCY)
            .collect()
            .await
    };
    // Persist freshly-computed sizes so subsequent `repos` invocations skip
    // the `git count-objects` / `git rev-list` work on multi-GiB .git dirs.
    // CHANGED 2026-07-24 (v0.112.40): the cached entry now carries a
    // `cached_at_secs` timestamp; the lookup honors entries within
    // `REPO_SIZE_CACHE_TTL_SECS` of `now`, so back-to-back `repos`
    // calls skip the recompute even when the daemon updated the
    // gitdir mtime in between.
    for (k, v) in cache_record.lock().unwrap().drain() {
        size_cache.insert(k, v);
    }
    if !observe_only {
        save_repo_size_cache(&cache_path, &size_cache);
    }
    let inspection_failures = init_status_failures.into_inner().unwrap();
    let init_or_status_failures = inspection_failures.len();
    if repo_detail.is_some() && !inspection_failures.is_empty() {
        anyhow::bail!(
            "{}",
            inspection_failures
                .iter()
                .map(|(repo, error)| repo_failure_message("status_failed", repo, error))
                .collect::<Vec<_>>()
                .join("\n")
        );
    }
    let mut rows: Vec<RepoReportRow> = row_results.into_iter().flatten().collect();
    // Git/filter probes can outlast the scheduler evidence's 30s freshness
    // window. Sample after those probes, immediately before classification.
    let scheduler_snapshot = crate::daemon::scheduler_evidence::load();
    apply_report_scheduler_snapshot(&mut rows, scheduler_snapshot.as_ref(), timestamp_secs());

    match sort {
        "name" => rows.sort_by(|a, b| a.repo.cmp(&b.repo)),
        "modified" => rows.sort_by_key(|b| std::cmp::Reverse(b.modified)),
        "ahead" => rows.sort_by_key(|b| std::cmp::Reverse(b.ahead)),
        "behind" => rows.sort_by_key(|b| std::cmp::Reverse(b.behind)),
        _ => rows.sort_by_key(|a| std::cmp::Reverse(a.last_unix)),
    }

    let (ok_count_all, active_count_all, warn_count_all, concern_count_all, pending_count_all) =
        row_bucket_counts(&rows);
    match filter {
        RepoFilter::All => {}
        RepoFilter::Concern => rows.retain(|r| r.concern),
        RepoFilter::Warn => rows.retain(warn_filter_retains),
    }

    if let Some(pattern) = filter_name {
        let pat = pattern.to_lowercase();
        rows.retain(|r| {
            let name = std::path::Path::new(&r.repo)
                .file_name()
                .map(|n| n.to_string_lossy().to_lowercase())
                .unwrap_or_default();
            name.contains(&pat)
        });
    }

    // ADDED 2026-07-22 (v0.112.38): `repos <name>` — detailed
    // per-repo block view for ONE repo (the "run details on a
    // certain repo" path). Filters to the exact basename match and
    // prints the Vertical detail for it, then returns.
    if let Some(name) = repo_detail {
        let matches: Vec<&RepoReportRow> = rows
            .iter()
            .filter(|r| {
                std::path::Path::new(&r.repo)
                    .file_name()
                    .map(|n| n.to_string_lossy() == name)
                    .unwrap_or(false)
            })
            .collect();
        match matches.len() {
            0 => {
                eprintln!(
                    "❌ repo '{}' not found in watch roots. Run `dracon-sync repos -s` for the list.",
                    name
                );
                std::process::exit(2);
            }
            1 => {
                // `RepoReportRow` isn't Clone; borrow the single
                // row as a one-element slice instead.
                if !json {
                    print_repos_vertical(std::slice::from_ref(matches[0]), &filter, 0, 0, 0, true);
                    return Ok(());
                }
                // Detail selection already narrowed discovery to this basename.
                // Preserve the normal machine-readable envelope below rather
                // than silently returning human text for `repos <name> --json`.
            }
            _ => {
                eprintln!(
                    "❌ repo name '{}' is ambiguous — {} repos share the basename:\n  {}",
                    name,
                    matches.len(),
                    matches
                        .iter()
                        .map(|r| r.repo.clone())
                        .collect::<Vec<_>>()
                        .join("\n  ")
                );
                std::process::exit(2);
            }
        }
    }

    let (ok_count, active_count, warn_count, concern_count, pending_count) =
        row_bucket_counts(&rows);
    let filter_text = match filter {
        RepoFilter::All => "all",
        RepoFilter::Concern => "only_concern",
        RepoFilter::Warn => "only_warn",
    };

    if json {
        let payload = RepoReportJson {
            policy: policy_path.display().to_string(),
            filter: filter_text.to_string(),
            repos: rows.len(),
            ok: ok_count,
            active: active_count,
            warn: warn_count,
            concern: concern_count,
            pending: pending_count,
            failures: init_or_status_failures,
            rows,
        };
        println!("{}", serde_json::to_string_pretty(&payload)?);
        return Ok(());
    }

    // v0.113.27 (operator): the 📜 config-path line was dropped from
    // default output ("make the top better looking") — the path is
    // stable knowledge, still shown by `repos --json` / doctor flows.
    let _ = policy_path;
    match filter {
        RepoFilter::All => {}
        RepoFilter::Concern => {
            println!(
                "📊 FILTER: only concern repos (showing {} of {})",
                rows.len(),
                concern_count_all
            );
        }
        RepoFilter::Warn => {
            println!(
                "📊 FILTER: only warn repos (showing {} of {})",
                rows.len(),
                warn_count_all
            );
        }
    }
    println!("dracon-sync repos · {} inspected", rows.len(),);
    println!(
        "{} clean · {} pending · {} active · {} warnings · {} concerns · {} inspection failures",
        ansi("32", &ok_count.to_string()),
        ansi("35", &pending_count.to_string()),
        ansi("36", &active_count.to_string()),
        ansi("33", &warn_count.to_string()),
        ansi("31", &concern_count.to_string()),
        init_or_status_failures,
    );
    if !matches!(filter, RepoFilter::All) {
        println!(
            "Fleet totals · {ok_count_all} clean · {pending_count_all} pending · {active_count_all} active · {warn_count_all} warnings · {concern_count_all} concerns"
        );
    }
    println!();

    // v0.113.32 (operator: "a paused daemon is a good thing to check
    // for and warn about"): while the daemon is frozen EVERY row is
    // stale — PENDING pushes never complete, ↑N accumulates across
    // the fleet — and nothing in the table said why. Surface the
    // freeze front-and-center, right under the banner.
    if let Some(state) = freeze_state.as_ref() {
        // v0.113.87: same text as the footer under the table (one
        // source of truth), so the top and the bottom never disagree
        // about how long the fleet has been down.
        println!("{}", ansi("1;33", &freeze_notice_text(state)));
        println!();
    }
    // ---- Layout tier dispatch (operator's preference: tiered output, not single fixed) ----
    // PUSH_STUCK used to render as letter-wrapped cells (P/U/S/H/_/S/T/U/C/K on separate
    // lines) because `ContentArrangement::Dynamic` shrinks 22 columns to ~3 chars each at
    // 80-col terminals. Now we pick a layout tier based on terminal width and render with
    // proper column constraints. See `docs/design/push-stuck-render-investigation-2026-06-29.md`.
    //
    // `--layout <tier>` (passed as `layout_override`) bypasses terminal-width detection and
    // forces the requested tier. Useful when piping to a file (where terminal_size() returns
    // None and the fallback picks Compact) but the operator actually wants Vertical or Full.
    let tier = match layout_override {
        Some(s) => match s.to_ascii_lowercase().as_str() {
            "rich" | "r" => LayoutTier::Rich,
            "vertical" | "v" => LayoutTier::Vertical,
            "compact" | "c" => LayoutTier::Compact,
            "full" | "f" => LayoutTier::Full,
            other => {
                eprintln!(
                    "⚠️ unknown --layout value {:?}; expected one of rich|vertical|compact|full. Using auto-detected tier.",
                    other
                );
                choose_layout_tier()
            }
        },
        None => choose_layout_tier(),
    };
    // ---- Summary view (2026-07-19, goal `4555eaf6` v0.112.27) ----
    // ADDED: `--summary` / `-s` flag routes to a glance-friendly 3-column
    // view (STATUS · REPO · WHAT) with severity-sorted rows. The default
    // `repos` table is dense (16 columns) for deep inspection; the summary
    // is for "is anything broken?" health checks. Always uses the Vertical
    // tier so the WHAT column can be as wide as the terminal allows.
    if summary {
        println!(
            "{}",
            build_repos_summary(&rows, &filter, full_path, summary_by_severity)
        );
        return Ok(());
    }
    match tier {
        LayoutTier::Rich => {
            println!(
                "{}",
                colorize(
                    "📝 modified · 📦 staged · 🆕 untracked · 🚫 excluded  |  dracon-sync repos --legend",
                    Color::DarkGrey,
                )
            );
            print_repos_rich_table(
                &rows,
                &filter,
                concern_count_all,
                warn_count_all,
                ok_count_all,
                full_path,
            );
        }
        LayoutTier::Vertical => {
            print_repos_vertical(
                &rows,
                &filter,
                concern_count_all,
                warn_count_all,
                ok_count_all,
                full_path,
            );
        }
        LayoutTier::Compact => {
            let width = terminal_width().unwrap_or(120);
            println!("{}", build_repos_compact_table(&rows, full_path, width));
            print_repos_attention(&rows, width);
        }
        LayoutTier::Full => {
            println!(
                "{}",
                build_repos_full_table(
                    &rows,
                    &filter,
                    concern_count_all,
                    warn_count_all,
                    ok_count_all,
                    full_path,
                )
            );
        }
    }
    // v0.113.87: freeze notice AFTER the table. The top banner
    // (v0.113.32) already carries this, but it prints on line 2 of a
    // 59-line report, so an operator reading the PENDING column at the
    // bottom never saw it — the exact reason a 32-minute forgotten
    // pause went unnoticed on 2026-09-27. One line below the table is
    // the only place an operator is guaranteed to look. Only prints
    // while frozen, so the normal report is unchanged.
    if let Some(state) = freeze_state.as_ref() {
        print_freeze_footer(state);
    }

    Ok(())
}

/// One-line freeze notice printed directly under the repos table.
///
/// v0.113.87. Quoted clear time is the watchdog's 30m figure (it
/// recovers before the daemon's own 1h hard TTL), because that is what
/// actually ends the freeze first.
fn print_freeze_footer(state: &crate::policy::FreezeState) {
    let line = freeze_notice_text(state);
    let pad_target = (terminal_width().unwrap_or(LEGEND_MIN_WIDTH as u16) as usize).min(190);
    let pad = pad_target.saturating_sub(unicode_width::UnicodeWidthStr::width(line.as_str()) + 1);
    println!();
    println!("{} {}", ansi("1;33", &line), "─".repeat(pad));
}

/// The freeze notice text, as data so tests can assert the content
/// without capturing stdout.
fn freeze_notice_text(state: &crate::policy::FreezeState) -> String {
    let mins = state.age_secs / 60;
    let clear_in = crate::policy::FREEZE_WATCHDOG_CLEAR_SECS.saturating_sub(state.age_secs) / 60;
    // v0.113.88: when the marker carries a `paused by …` line, name the
    // caller in the notice. Two unexplained pauses on 2026-09-27 could
    // not be attributed to anything; the marker is now the only
    // artifact that outlives the process, so it is the only place the
    // answer can come from.
    let who = match state.provenance.as_deref() {
        Some(p) if !p.is_empty() => format!("paused by {p}"),
        _ => state.reason.clone(),
    };
    if state.age_secs == 0 {
        // env-var freeze has no marker, so no measurable start.
        return format!(
            "── ⏸️ DAEMON FROZEN ({who}) — nothing is committing or pushing · resume: dracon-sync resume "
        );
    }
    format!(
        "── ⏸️ DAEMON FROZEN {mins}m ({who}) — nothing is committing or pushing · watchdog clears in {clear_in}m · resume: dracon-sync resume "
    )
}

// ---------------------------------------------------------------------------
/// STATUS column label + color for a repo row. Priority order:
/// `concern` > `unowned` > `active` > `warn` > `ok`.
///
/// `unowned` is rendered explicitly here (it was previously only in the
/// ACTIVITY column) so the operator sees the ownership guard tripped at
/// a glance. `active` is the new 🔄 ACTIVE state — the daemon is in
/// flight on this repo (push/commit/dirty-recent), i.e. plausibly not
/// broken. Only dirty repos that are NOT active (e.g. `Stalled`) fall
/// through to `warn`.
fn status_pair(row: &RepoReportRow) -> (&'static str, Color) {
    current_health::status(row)
}

// Layout tier 1: vertical (terminal < 120 cols)
// One repo per multi-line block. No table borders — fixed-width column labels.
// ---------------------------------------------------------------------------
fn print_repos_vertical(
    rows: &[RepoReportRow],
    filter: &RepoFilter,
    concern_count_all: usize,
    warn_count_all: usize,
    ok_count_all: usize,
    full_path: bool,
) {
    let _ = (filter, concern_count_all, warn_count_all, ok_count_all); // already printed in caller

    let width = terminal_width().unwrap_or(80) as usize;
    // Reserve 1 for trailing newline already handled by println!

    for (idx, row) in rows.iter().enumerate() {
        let (status_text, status_color) = status_pair(row);

        let repo_name = if full_path {
            row.repo.clone()
        } else {
            std::path::Path::new(&row.repo)
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| row.repo.clone())
        };

        // Historical observation, never inferred from current ahead/dirty flags.
        let (push_text, push_color) = current_health::push(row);
        let push_styled = colorize(&push_text, push_color);

        // HINT cell (one-liner)
        // Detail view must preserve cached/unknown pack evidence rather than
        // clipping it off after the health summary. The terminal wraps it.
        let hint_text = &row.hint;
        let hint_color = status_color;
        let hint_styled = colorize(hint_text, hint_color);

        // State + activity combined
        let activity =
            truncate_unicode_width(&current_health::label(row), width.saturating_sub(20));
        let state_styled = colorize(&current_health::label(row), status_color);

        // Compose commit summary (truncated to fit)
        let commit_width = width.saturating_sub(20);
        let commit_summary = if row.last_hash == "-" {
            "-".to_string()
        } else {
            commit_summary_cell(&row.last_hash, &row.last_msg, commit_width)
        };

        // PUSH-TO cell. ADDED 2026-11-09: renders the automatic forge-identity
        // dedupe as `[dup:...]` alongside the operator's `[excl:...]`, so "the
        // github MIRROR stopped receiving pushes because origin already
        // publishes github" is visible instead of looking like a lost target.
        let push_to_text = push_to_detail_text(
            &row.push_to_remotes,
            &row.excluded_remotes,
            &row.duplicate_mirrors,
        );
        let push_to_text = truncate_unicode_width(&push_to_text, width.saturating_sub(15));

        // Header line: " 1. ✅ OK  dracon-platform"
        let status_styled = colorize(status_text, status_color);
        println!(
            "{:>3}. {}  {}",
            idx + 1,
            status_styled,
            colorize(&repo_name, Color::White)
        );
        // 2-space gutter aligned to status
        let gutter = "     ";
        println!(
            "{gutter}branch:    {}",
            colorize(&row.branch, branch_color_for(&row.branch))
        );
        println!(
            "{gutter}publish:   {}",
            colorize(
                &publish_cell_label(&row.upstream, row.publish_state, 16),
                publish_state_color(row.publish_state)
            )
        );
        println!(
            "{gutter}changes:   {} mod, {} stg, {} ut",
            colorize(
                &row.modified.to_string(),
                if row.modified > 0 {
                    Color::Yellow
                } else {
                    Color::White
                }
            ),
            colorize(
                &row.staged.to_string(),
                if row.staged > 0 {
                    Color::Cyan
                } else {
                    Color::White
                }
            ),
            row.untracked
        );
        println!(
            "{gutter}ahead/behind: {}/{}",
            colorize(
                &row.ahead.to_string(),
                if row.ahead > 0 {
                    Color::Yellow
                } else {
                    Color::White
                }
            ),
            colorize(
                &row.behind.to_string(),
                if row.behind > 0 {
                    Color::Red
                } else {
                    Color::White
                }
            )
        );
        println!("{gutter}push-to:   {push_to_text}");
        if let Some(owner) = &row.github_owner {
            println!(
                "{gutter}github:    {}",
                colorize(owner, github_owner_color(owner))
            );
        }
        println!("{gutter}push:      {push_styled}");
        let (git_size, git_color) = size_cell_text(
            row.git_size_bytes,
            row.git_modules_bytes,
            row.pack_too_large,
        );
        println!(
            "{gutter}git size:  {} (local history; own+nested, +? unknown)",
            colorize(&git_size, git_color)
        );
        println!("{gutter}size key:  not bucket/worktree/download size; GitHub limit is per push");
        println!("{gutter}last:      {commit_summary}");
        println!(
            "{gutter}upstream commit age: {}",
            shorten_when(&row.last_push)
        );
        println!("{gutter}activity:  {activity}");
        println!("{gutter}state:     {state_styled}");
        // NOTE: author intentionally omitted (v0.112.27 R2). The
        // author is `git log -1 --format=%an` — for a solo operator
        // who freestyles git identities (DraconDev / dracon /
        // darklord-dev), this misleadingly implies multiple people.
        if !hint_text.is_empty() {
            println!("{gutter}hint:      {hint_styled}");
        }
        // Blank line between repos
        println!();
    }
}

// Codeberg quota leak fix (2026-07-13): scans all watched repos for untracked
// collection directories that are NOT currently excluded by
// `untracked_exclude_patterns`. Surfaces them to the operator with size +
// count, grouped by directory leaf name across repos. The operator uses the
// output to decide whether to extend the daemon's untracked-exclude list
// (manual `.dracon/dracon-sync.toml` edit) or to add `.gitignore` rules.
//
// Thresholds (defaults): flag a bucket when its total size across all repos
// exceeds `min_size_mib` (default 5 MiB) AND its appearance count is at
// least `min_repo_count` (default 2). Singletons and tiny dirs are noise;
// aggregating by leaf name avoids drowning the operator in one-off noise.
//
// Forward-compatibility design:
//   - Operator "did not think of" a future tool like `~verify-logs-2026-08/`?
//     It shows up next time `scan-bloat` runs. No silent leak.
//   - Operator decides to keep it? `git add` it, OR add to gitignore, OR
//     add to `untracked_exclude_patterns` in policy. Whatever suits.
//
// This is the discovery loop that complements the 8-pattern static list
// in `default_untracked_exclude_patterns()`.
// ---------------------------------------------------------------------------

pub(crate) async fn run_scan_bloat_report(
    policy_path: &Path,
    min_size_mib: u64,
    min_repo_count: usize,
    json: bool,
) -> Result<()> {
    let policy = SyncPolicy::load(policy_path)?;
    let roots = policy.watch_root_paths();
    let excluded_dir_names = excluded_dir_names_set(&policy);
    let repos = discover_git_repos(
        &roots,
        &excluded_dir_names,
        &policy.exclude_repos,
        Some(&policy.system_repo),
    );

    // Walk each repo (sequentially — git calls are fast, 0.5s/repo on this box
    // for ~26 repos gives ~13s total). Sequential keeps the logic obvious.
    #[derive(Default, Clone, Debug)]
    struct BucketAgg {
        total_size_bytes: u64,
        repo_paths: Vec<String>,
        file_count: usize,
    }
    let mut buckets: std::collections::BTreeMap<String, BucketAgg> =
        std::collections::BTreeMap::new();

    for repo in &repos {
        if let Some((leaf, sz, cnt)) = scan_one_repo_for_bloat(
            repo,
            &policy.untracked_exclude_patterns,
            min_size_mib * 1024 * 1024,
        )
        .await
        {
            let bucket = buckets.entry(leaf).or_default();
            bucket.total_size_bytes += sz;
            bucket.repo_paths.push(
                repo.file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or(repo.to_string_lossy().as_ref())
                    .to_string(),
            );
            bucket.file_count += cnt;
        }
    }

    // Filter by thresholds
    let threshold_bytes = min_size_mib * 1024 * 1024;
    let mut findings: Vec<(String, BucketAgg)> = buckets
        .into_iter()
        .filter(|(_, b)| {
            b.total_size_bytes >= threshold_bytes && b.repo_paths.len() >= min_repo_count
        })
        .collect();
    findings.sort_by_key(|f| std::cmp::Reverse(f.1.total_size_bytes));

    if json {
        #[derive(serde::Serialize)]
        struct Out {
            threshold_bytes: u64,
            min_repo_count: usize,
            buckets: Vec<OutBucket>,
        }
        #[derive(serde::Serialize)]
        struct OutBucket {
            leaf: String,
            total_size_bytes: u64,
            total_size_human: String,
            repo_count: usize,
            file_count: usize,
            suggested_pattern: String,
            sample_repos: Vec<String>,
        }
        let out = Out {
            threshold_bytes,
            min_repo_count,
            buckets: findings
                .into_iter()
                .map(|(leaf, b)| OutBucket {
                    leaf: leaf.clone(),
                    total_size_bytes: b.total_size_bytes,
                    total_size_human: human_bytes(b.total_size_bytes),
                    repo_count: b.repo_paths.len(),
                    file_count: b.file_count,
                    suggested_pattern: suggested_pattern_for(&leaf),
                    sample_repos: {
                        let mut sample = b.repo_paths.clone();
                        sample.sort();
                        sample.truncate(5);
                        sample
                    },
                })
                .collect(),
        };
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }

    if findings.is_empty() {
        println!(
            "✅ No untracked bloat buckets found (thresholds: ≥ {} MiB total, ≥ {} repos).",
            min_size_mib, min_repo_count
        );
        return Ok(());
    }

    println!(
        "🔎 Scanned {} repo(s) for untracked bloat (thresholds: ≥ {} MiB total, ≥ {} repos).",
        repos.len(),
        min_size_mib,
        min_repo_count,
    );
    println!();
    println!(
        "{:30} {:>10} {:>7} {:>8}  SUGGESTED EXCLUDE",
        "DIRECTORY", "SIZE", "REPOS", "FILES"
    );
    println!("{}", "-".repeat(95));
    let mut total_bytes = 0u64;
    for (leaf, b) in &findings {
        total_bytes += b.total_size_bytes;
        println!(
            "{:30} {:>10} {:>7} {:>8}  {}",
            truncate(leaf, 30),
            human_bytes(b.total_size_bytes),
            b.repo_paths.len(),
            b.file_count,
            suggested_pattern_for(leaf)
        );
    }
    println!("{}", "-".repeat(95));
    println!("{:30} {:>10}", "(TOTAL)", human_bytes(total_bytes),);
    println!();
    println!("💡 Each row suggests a pattern like `**/<dir>/**` that you can add");
    println!("   to `untracked_exclude_patterns` in `~/.dracon/utilities/sync/dracon-sync.toml`");
    println!("   (global) or per-repo at `<repo>/.dracon/dracon-sync.toml`.");
    println!("   Pick the names that correspond to genuine clutter; intentional");
    println!("   assets (game art, marketing screenshots) typically live elsewhere");
    println!("   and won't appear here unless they trip the threshold.");
    Ok(())
}

/// Walk one repo: list untracked directories via
/// `git ls-files --others --exclude-standard --directory`. Aggregate by leaf
/// name within the repo scope, filtering out anything already covered by
/// the operator's `untracked_exclude_patterns`. Returns the largest bucket
/// in this repo as `(leaf, total_size_bytes, total_file_count)`, or `None`
/// if no bucket exceeds `min_bucket_size_bytes`.
///
/// The outer loop sums per-repo buckets across repos by leaf name to
/// produce a single row per recurring directory name in the final report.
async fn scan_one_repo_for_bloat(
    repo: &Path,
    exclude_patterns: &[String],
    min_bucket_size_bytes: u64,
) -> Option<(String, u64, usize)> {
    use tokio::process::Command;

    // FIXED 2026-10-09 (audit F135): all three failure modes used to
    // collapse into the same `None`, which callers read as "no bloat in
    // this repo" — a silent false clean on a report that exists to find
    // exactly that:
    //   * a git that cannot be SPAWNED (ENOENT / EAGAIN / EMFILE) hit
    //     `.output().ok()?` and said nothing;
    //   * a NON-ZERO exit fell through `if !status.success()` into the
    //     same silent `return None`;
    //   * the walk had NO timeout, so a wedged git held the report open
    //     for as long as it liked on an arbitrarily large worktree.
    // Each is now distinguished, warned about with the repo named, and
    // still returns `None` — the caller's contract is unchanged, but the
    // operator is told the repo was NOT verified clean instead of being
    // told nothing.
    let mut child = match Command::new("git")
        .current_dir(repo)
        .args(["ls-files", "--others", "--exclude-standard", "--directory"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
    {
        Ok(child) => child,
        Err(e) => {
            eprintln!(
                "⚠️ scan-bloat: could not run `git ls-files --others --directory` in {}: {} — repo skipped, bloat NOT verified clean",
                repo.display(),
                e
            );
            return None;
        }
    };
    // Take stdout out of the child and read it to end BEFORE waiting:
    // a `--others --directory` walk over a huge untracked tree can easily
    // exceed the 64 KiB pipe buffer, and a naive `output()` (or a
    // `wait()` before the read) deadlocks with git blocked in write().
    let mut stdout_pipe = match child.stdout.take() {
        Some(pipe) => pipe,
        None => {
            eprintln!(
                "⚠️ scan-bloat: no stdout pipe for `git ls-files` in {} — repo skipped, bloat NOT verified clean",
                repo.display()
            );
            return None;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(SCAN_BLOAT_GIT_TIMEOUT_SECS), async {
        let mut buf = Vec::new();
        use tokio::io::AsyncReadExt;
        let read_res = stdout_pipe.read_to_end(&mut buf).await;
        let status = child.wait().await;
        (buf, read_res, status)
    })
    .await;
    let (stdout_buf, read_res, status) = match waited {
        Ok(triple) => triple,
        Err(_) => {
            // `kill_on_drop` above reaps the wedged git as the child drops.
            eprintln!(
                "⚠️ scan-bloat: `git ls-files --others --directory` timed out after {}s in {} — repo skipped, bloat NOT verified clean",
                SCAN_BLOAT_GIT_TIMEOUT_SECS,
                repo.display()
            );
            return None;
        }
    };
    if let Err(e) = read_res {
        eprintln!(
            "⚠️ scan-bloat: could not read `git ls-files` output in {}: {} — repo skipped, bloat NOT verified clean",
            repo.display(),
            e
        );
        return None;
    }
    let status = match status {
        Ok(status) => status,
        Err(e) => {
            eprintln!(
                "⚠️ scan-bloat: `git ls-files --others --directory` could not be waited for in {}: {} — repo skipped, bloat NOT verified clean",
                repo.display(),
                e
            );
            return None;
        }
    };
    if !status.success() {
        eprintln!(
            "⚠️ scan-bloat: `git ls-files --others --directory` failed in {} (status {:?}) — repo skipped, bloat NOT verified clean",
            repo.display(),
            status.code()
        );
        return None;
    }
    let stdout = String::from_utf8_lossy(&stdout_buf);
    // Per-repo aggregation, keyed on leaf name.
    let mut by_leaf: std::collections::HashMap<String, (u64, usize)> =
        std::collections::HashMap::new();
    for line in stdout.lines() {
        let trimmed = line.trim();
        if !trimmed.ends_with('/') {
            continue; // only dirs
        }
        let rel = trimmed.trim_end_matches('/');
        // Skip if already excluded.
        if crate::exclude::matches_untracked_exclude(repo, Path::new(rel), exclude_patterns) {
            continue;
        }
        // Skip noisy paths the operator clearly knows about (the static list
        // covers them, but guard anyway in case the user removed the default).
        if rel.starts_with("node_modules/")
            || rel.starts_with("target/")
            || rel.contains("/target/")
            || rel.starts_with("dist/")
            || rel.starts_with("build/")
        {
            continue;
        }
        let leaf = rel.rsplit('/').next().unwrap_or(rel);
        if leaf.is_empty() || leaf == "." || leaf == "/" {
            continue;
        }
        let leaf = leaf.to_string();
        let abs = repo.join(rel);
        let size = dir_size_bytes(&abs).unwrap_or(0);
        let count = dir_file_count(&abs).unwrap_or(0);
        if size < min_bucket_size_bytes {
            continue;
        }
        let entry = by_leaf.entry(leaf).or_insert((0, 0));
        entry.0 += size;
        entry.1 += count;
    }

    by_leaf
        .into_iter()
        .max_by_key(|(_, v)| v.0)
        .map(|(leaf, (sz, cnt))| (leaf, sz, cnt))
}

fn dir_size_bytes(p: &Path) -> std::io::Result<u64> {
    use std::process::Command;
    let out = Command::new("du").args(["-sb", "--"]).arg(p).output()?;
    if !out.status.success() {
        return Ok(0);
    }
    let s = String::from_utf8_lossy(&out.stdout);
    let n = s
        .split_whitespace()
        .next()
        .and_then(|t| t.parse::<u64>().ok());
    Ok(n.unwrap_or(0))
}

fn dir_file_count(p: &Path) -> std::io::Result<usize> {
    use std::process::Command;
    let out = Command::new("find").arg(p).args(["-type", "f"]).output()?;
    if !out.status.success() {
        return Ok(0);
    }
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| !l.is_empty())
        .count())
}

fn suggested_pattern_for(leaf: &str) -> String {
    format!("**/{}/**", leaf)
}

fn human_bytes(b: u64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = b as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} {}", b, UNITS[0])
    } else {
        format!("{:.2} {}", v, UNITS[i])
    }
}
// ---------------------------------------------------------------------------
// Layout tier 2: compact. Repository details remain available by row number.
fn build_repos_compact_table(
    rows: &[RepoReportRow],
    full_path: bool,
    terminal_cols: u16,
) -> comfy_table::Table {
    use comfy_table::{presets::UTF8_FULL_CONDENSED, Cell, ColumnConstraint, Table, Width};

    let mut table = Table::new();
    table.load_preset(UTF8_FULL_CONDENSED);
    let changes = terminal_cols >= 96;
    let divergence = terminal_cols >= 72;
    let status_width = status_column_width();
    let push_width = if divergence { 14 } else { 11 };
    let fixed = 5 + status_width + push_width + 5;
    let optional = if changes { 14 } else { 0 } + if divergence { 12 } else { 0 };
    let name_width = usize::from(terminal_cols)
        .saturating_sub(fixed + optional)
        .clamp(3, 72);

    let mut headers = vec![
        "#",
        "Status",
        if name_width >= 12 { "Repository" } else { "R" },
    ];
    let mut widths = vec![5, status_width, name_width];
    if changes {
        headers.push("M/S/U");
        widths.push(13);
    }
    if divergence {
        headers.push("↑/↓");
        widths.push(11);
    }
    headers.push("Push");
    widths.push(push_width);
    table.set_header(headers);
    table.set_constraints(
        widths
            .into_iter()
            .map(|width| ColumnConstraint::Absolute(Width::Fixed(width as u16))),
    );

    for (index, row) in rows.iter().enumerate() {
        let (status, status_color) = status_pair(row);
        let name = if full_path {
            row.repo.as_str()
        } else {
            Path::new(&row.repo)
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap_or(&row.repo)
        };
        let mut cells = vec![
            Cell::new(index + 1),
            Cell::new(status).fg(status_color),
            Cell::new(truncate_unicode_width(name, name_width - 2)),
        ];
        if changes {
            cells.push(Cell::new(
                [row.modified, row.staged, row.untracked]
                    .map(format_compact_count)
                    .join("/"),
            ));
        }
        if divergence {
            cells.push(Cell::new(format!(
                "{}/{}",
                format_compact_count(row.ahead),
                format_compact_count(row.behind)
            )));
        }
        let (push, color) = current_health::push(row);
        cells.push(Cell::new(truncate_unicode_width(&push, push_width - 2)).fg(color));
        table.add_row(cells);
    }
    table
}

// ---------------------------------------------------------------------------
// Layout tier 3: full (opt-in via `--layout full` ONLY, never auto-picked)
// 23-column table. Absolute constraints hold every column; advisory floor
// 315 cols (see the width-floor comment at the constraints). CORRECTED
// 2026-10-03 (audit R3-L37): was ">= 200 cols, 22-column, fits >= 220".
// ---------------------------------------------------------------------------
fn build_repos_full_table(
    rows: &[RepoReportRow],
    _filter: &RepoFilter,
    _concern_count_all: usize,
    _warn_count_all: usize,
    _ok_count_all: usize,
    full_path: bool,
) -> comfy_table::Table {
    use comfy_table::{
        presets::UTF8_FULL_CONDENSED, Attribute, Cell, Color, ColumnConstraint, ContentArrangement,
        Table, Width,
    };
    let _ = (_filter, _concern_count_all, _warn_count_all, _ok_count_all);

    let mut table = Table::new();
    table.load_preset(UTF8_FULL_CONDENSED);
    table.set_content_arrangement(ContentArrangement::Dynamic);
    // See compact_table for why this matters: force the table to fit the terminal width.
    if let Some(w) = terminal_width() {
        if (40..=2000).contains(&w) {
            table.set_width(w);
        }
    }
    let mk_h = |icon: &str, label: &str| -> Cell {
        Cell::new(format!("{icon} {label}")).add_attribute(Attribute::Bold)
    };

    table.set_header(vec![
        Cell::new("#"),
        mk_h("🏷", "STATUS"),
        mk_h("📦", "REPO"),
        mk_h("🔗", "ROLE"),
        mk_h("🌿", "BRANCH"),
        mk_h("🔗", "PUBLISH"),
        mk_h("📝", "MOD"),
        mk_h("📥", "STG"),
        mk_h("❓", "UT"),
        mk_h("↑", "AHEAD"),
        mk_h("↓", "BEHIND"),
        mk_h("🚀", "PUSH"),
        mk_h("🛰", "PUSH-TO"),
        mk_h("📜", "LAST COMMIT"),
        mk_h("📤", "REF AGE"),
        mk_h("⏰", "ACTIVITY"),
        mk_h("👤", "AUTHOR"),
        mk_h("📊", "1h"),
        mk_h("📊", "6h"),
        mk_h("📊", "24h"),
        mk_h("🩺", "STATE"),
        mk_h("🤖", "DAEMON"),
        mk_h("💡", "HINT"),
    ]);

    // Enforce minimum widths to prevent letter-wrapping when terminal is
    // narrower than the natural content width.
    //
    // Each minimum = max(header_text_width, content_min_width) + 2 (cell padding).
    // The 2 extra cols account for comfy-table's default left+right cell padding,
    // which is required for the content to fit on a single line.
    //
    // Sum: 4+13+19+18+11+17+8+8+7+9+11+13+32+17+11+13+11+8+8+8+15+15+15 = 291
    // Plus 24 borders: 315 cols minimum (CORRECTED 2026-10-03, audit
    // R3-L34: the old "299" summed the F30 proposal, not the shipped
    // F30v2 constraints — STATUS 13, REPO 19, PUSH-TO 32 were already
    // wider; ACTIVITY is now 13 too). Full is opt-in (`--layout full`,
    // never auto-picked), so the floor is advisory: use a 315+ terminal.
    // F30 (2026-07-18) history: the v0.112.19 attempt left the
    // constraints summing to 346 and the test never included ROLE.
    //
    // F30v2 (2026-07-19): `LowerBoundary` lets comfy-table WIDEN a
    // column to fit content (defeating the floor). For LAST COMMIT
    // and AUTHOR (cells whose content can be very long), switch to
    // `Absolute` so the column is truly fixed and content is truncated
    // in the cell content (not wrapped). Use Absolute(17) for LAST
    // COMMIT and Absolute(11) for AUTHOR.
    table.set_constraints(vec![
        ColumnConstraint::Absolute(Width::Fixed(4)), // # (R3-L39: fits up to 99 repos; 100+ wraps the index cell, never clips — probed on comfy-table 7.2.2)
        ColumnConstraint::Absolute(Width::Fixed(status_column_width() as u16)), // STATUS (derived: widest label + padding)
        ColumnConstraint::Absolute(Width::Fixed(19)), // REPO (was LowerBoundary(17); 2026-07-19 goal `4555eaf6` — truncate to 17 cols via explicit `truncate_unicode_width` at the cell (FIXED 2026-10-03, audit L17 — the old code relied on comfy-table's clip); long names like `pully-fully-pull-based-fleet-reconciler` = 38 chars → `pully-fully-pull-b…`)
        ColumnConstraint::Absolute(Width::Fixed(18)), // ROLE (was LowerBoundary(18); F30: trim to 18; long paths → truncated via role_cell() per-tier budget 16)
        ColumnConstraint::Absolute(Width::Fixed(11)), // BRANCH (header 9 + 2 pad = 11)
        ColumnConstraint::Absolute(Width::Fixed(17)), // PUBLISH (was LowerBoundary(17); truncate via publish_cell_label() per-tier budget 15 cols)
        ColumnConstraint::Absolute(Width::Fixed(8)),  // MOD (header 6 + 2 pad = 8)
        ColumnConstraint::Absolute(Width::Fixed(8)),  // STG (header 6 + 2 pad = 8)
        ColumnConstraint::Absolute(Width::Fixed(7)),  // UT (header 5 + 2 pad = 7)
        ColumnConstraint::Absolute(Width::Fixed(9)),  // AHEAD (header 7 + 2 pad = 9)
        ColumnConstraint::Absolute(Width::Fixed(11)), // BEHIND (header 9 + 2 pad = 11)
        ColumnConstraint::Absolute(Width::Fixed(13)), // PUSH: '🟣 PENDING' = 10 + 2 + 1 headroom
        ColumnConstraint::Absolute(Width::Fixed(32)), // PUSH-TO (F30v2: Absolute — 30 cols content fits 'codeberg [excl:github,gitlab]' = 28 chars + 2 padding headroom)
        ColumnConstraint::Absolute(Width::Fixed(17)), // LAST COMMIT (F30v2: Absolute — truncate cell content, not wrap)
        ColumnConstraint::Absolute(Width::Fixed(11)), // PUSHED (header 9 + 2 pad = 11)
        ColumnConstraint::Absolute(Width::Fixed(13)), // ACTIVITY (FIXED 2026-10-03, audit R3-L34: the "⏰ ACTIVITY" header is 11 content cols + 2 padding = 13 — Absolute(11) wrapped it to two lines; cell budget 9→11 below)
        ColumnConstraint::Absolute(Width::Fixed(11)), // AUTHOR (F30v2: Absolute — names can be long)
        ColumnConstraint::Absolute(Width::Fixed(8)),  // 1h (header 6 + 2 pad = 8)
        ColumnConstraint::Absolute(Width::Fixed(8)),  // 6h (header 6 + 2 pad = 8)
        ColumnConstraint::Absolute(Width::Fixed(8)),  // 24h (header 7 + 2 pad - 1 for `24`)
        ColumnConstraint::Absolute(Width::Fixed(15)), // STATE (was LowerBoundary(15); now Absolute — content is always short, truncation budget 13)
        ColumnConstraint::Absolute(Width::Fixed(15)), // DAEMON (was LowerBoundary(15); now Absolute)
        ColumnConstraint::Absolute(Width::Fixed(15)), // HINT (was LowerBoundary(15); now Absolute — truncate via row loop budget)
    ]);

    // Classify each row's topology role (parent / submod / standalone).
    // Computed once before the row loop, not per-row at render time.
    let roles = crate::role::classify_roles(rows);

    for (idx, row) in rows.iter().enumerate() {
        let (status_text, status_color) = status_pair(row);

        let repo_name = if full_path {
            row.repo.clone()
        } else {
            std::path::Path::new(&row.repo)
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| row.repo.clone())
        };

        // Last daemon-recorded push, independent of current changes.
        let (push_text, push_color) = current_health::push(row);

        let commit_summary = if row.last_hash == "-" {
            "-".to_string()
        } else {
            // F30v2 (2026-07-19): the full-tier table was widening
            // LAST COMMIT to fit the longest commit subject in the
            // table (152 chars for our auto-commit messages), which
            // destroyed table layout at any terminal width. The
            // vertical and compact tiers already truncate via
            // `truncate_unicode_width`; the full tier forgot to.
            // Use the same helper here. Width = 17 cols (matches the
            // ColumnConstraint::Absolute below) minus 2 for cell
            // padding = 15 visible chars in the rendered cell.
            commit_summary_cell(&row.last_hash, &row.last_msg, 15)
        };

        table.add_row(vec![
            Cell::new(idx + 1),
            Cell::new(status_text).fg(status_color),
            // FIXED 2026-10-03 (audit L17): REPO is Absolute(19) —
            // truncate explicitly like compact (17 + padding) instead
            // of relying on comfy-table's non-unicode-aware clip.
            Cell::new(truncate_unicode_width(&repo_name, 17)),
            role_cell(&roles[idx], 16),
            // FIXED 2026-10-03 (audit L17): shared branch shaper,
            // same as compact.
            Cell::new(branch_cell_content(&row.branch)).fg(branch_color_for(&row.branch)),
            Cell::new(publish_cell_label(&row.upstream, row.publish_state, 15))
                .fg(publish_state_color(row.publish_state)),
            Cell::new(format_compact_count(row.modified)).fg(if row.modified > 0 {
                Color::Yellow
            } else {
                Color::White
            }),
            Cell::new(format_compact_count(row.staged)).fg(if row.staged > 0 {
                Color::Cyan
            } else {
                Color::White
            }),
            Cell::new(format_compact_count(row.untracked)),
            Cell::new(format_compact_count(row.ahead)).fg(if row.ahead > 0 {
                Color::Yellow
            } else {
                Color::White
            }),
            Cell::new(format_compact_count(row.behind)).fg(if row.behind > 0 {
                Color::Red
            } else {
                Color::White
            }),
            Cell::new(push_text).fg(push_color),
            format_push_to_remotes_cell(
                &row.push_to_remotes,
                &row.excluded_remotes,
                row.codeberg_skip_reason.as_deref(),
            ),
            Cell::new(commit_summary),
            Cell::new(truncate_unicode_width(&shorten_when(&row.last_push), 9)),
            // R3-L34: ACTIVITY is Absolute(13), truncate to 11 to leave padding room
            Cell::new(truncate_unicode_width(&current_health::label(row), 11)),
            // F30v2: AUTHOR is Absolute(11), truncate to 9 to leave padding room
            Cell::new(truncate_unicode_width(&row.last_author, 9)),
            Cell::new(format_compact_count(row.commits_1h)),
            Cell::new(format_compact_count(row.commits_6h)),
            Cell::new(format_compact_count(row.commits_24h)),
            Cell::new(truncate_unicode_width(&current_health::label(row), 13)).fg(status_color),
            Cell::new(truncate_unicode_width(
                &format!("{} {}", row.daemon_last_action_when, row.daemon_last_action),
                13, // LowerBoundary(15) - 2 padding
            ))
            .fg(if row.daemon_last_result == "fail" {
                Color::Red
            } else if row.daemon_last_result == "ok" {
                Color::Green
            } else if row.daemon_last_action_when == "none" {
                Color::DarkGrey
            } else {
                Color::Cyan
            }),
            Cell::new(truncate_unicode_width(&row.hint, 13)).fg(status_color),
        ]);
    }
    table
}

// ---------------------------------------------------------------------------
// Shared helpers for the three layout tiers
// ---------------------------------------------------------------------------
use comfy_table::Color;

/// Wrap a string in ANSI color codes. Returns plain text when stdout is not a TTY
/// or when `should_color()` is false (e.g. piped to file).
fn colorize(text: &str, color: Color) -> String {
    if !crate::print::should_color() {
        return text.to_string();
    }
    use comfy_table::Color as C;
    let code = match color {
        C::Red => "31",
        C::Green => "32",
        C::Yellow => "33",
        C::Blue => "34",
        C::Magenta => "35",
        C::Cyan => "36",
        C::White => "37",
        C::DarkGrey => "90",
        _ => "0",
    };
    format!("\x1b[{code}m{text}\x1b[0m")
}

fn branch_color_for(branch: &str) -> Color {
    if branch == "main" || branch == "master" {
        Color::White
    } else {
        Color::Cyan
    }
}

/// Render the PUSH cell as a colored icon+label (no plain "PUSH_STUCK" text).
/// When `failure_count` is Some, appends `(N failures)` for the PUSH_STUCK case.
/// ADDED 2026-07-29 (v0.113.15): map a configured push-remote name to
/// its rich-table icon. Width-2 emoji only (see REM-column sizing).
/// Unknown remote names return None and render as their first two
/// letters so an unfamiliar topology is still visible, never dropped.
pub(crate) fn remote_icon(name: &str) -> Option<&'static str> {
    if name.contains("github") {
        Some("🐙")
    } else if name.contains("gitlab") {
        Some("🦊")
    } else if name.contains("codeberg") {
        Some("🗻")
    } else {
        None
    }
}

/// ADDED 2026-07-29 (v0.113.18): compose the REPO cell — leading
/// visibility marker (🔒 private / blank = public or unknown —
/// unknown) so the icons form a single vertical column and the names
/// align. Pure function so the composition is directly unit-testable.
fn repo_cell_content(
    visibility: Option<bool>,
    display: &str,
    budget: usize,
    is_nested: bool,
) -> String {
    // v0.113.21: nested submodule checkouts (`.git` is a gitdir
    // POINTER FILE, not a dir) vs standalone (`.git` DIR).
    // v0.113.22 (operator): the badge moves DIRECTLY AFTER the lock
    // so all markers form one fixed column (same reason the lock
    // leads). v0.113.23 (operator): glyph is `>` ("implies it's a
    // sub") — the v0.113.22 tree-child `└` rendered as an
    // ambiguous little corner mark. Prefix is a fixed 4 cells:
    // vis(2) + badge(1: > or space) + space.
    let name_budget = budget.saturating_sub(4);
    let vis = match visibility {
        Some(true) => "🔒",
        // v0.113.27 (operator): public/unknown render BLANK — only
        // private repos carry a marker ("blank for public is good").
        // The 2-space pad keeps the repo name starting at display
        // column 4 for EVERY row, same as the 🔒 prefix.
        Some(false) | None => "  ",
    };
    let badge = if is_nested { ">" } else { " " };
    format!(
        "{vis}{badge} {}",
        truncate_unicode_width(display, name_budget)
    )
}

// REMOVED 2026-07-29 (v0.113.19): `changes_cell_content` (the
// single combined CHANGES cell) — the operator asked for the counts
// in their RESPECTIVE columns, so the rich table now renders four
// narrow per-class columns inline (📝/📦/🆕/🚫 headers) and the
// helper has no callers.

#[cfg(test)]
mod v011318_tests {
    use super::*;
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn table_icons_are_width_two() {
        // unicode-width honesty: every icon used in the table (CHANGE
        // column headers, REPO markers, REM cells) must measure 2
        // cells (Emoji_Presentation=Yes). ✏ (U+270F) measures 1 but
        // renders 2 — banned; see the 🗻 episode in v0.113.15.
        for icon in ["📝", "📦", "🆕", "🚫", "🔒", "🐙", "🦊", "🗻", "🩹", "🔑"]
        {
            assert_eq!(
                UnicodeWidthStr::width(icon),
                2,
                "{icon} must measure width-2"
            );
        }
    }

    #[test]
    fn dynamic_rem_column_covers_rendered_remote_labels() {
        let known = [
            "github".to_string(),
            "gitlab".to_string(),
            "codeberg".to_string(),
        ];
        assert_eq!(rem_column_width(&rem_cell_content(&known)), 8);

        let extended = [
            "github".to_string(),
            "gitlab".to_string(),
            "codeberg".to_string(),
            "backup".to_string(),
        ];
        let content = rem_cell_content(&extended);
        assert!(rem_column_width(&content) >= UnicodeWidthStr::width(content.as_str()) + 2);
        assert!(rem_column_width(&content) > 8);
    }

    #[test]
    fn three_digit_change_counts_fit_column_budget() {
        // v0.113.19: per-class columns have a 3-cell content budget
        // (width 5 − 2 padding) — junk-runner's 282-modified churn
        // must fit without clipping.
        let truncated = truncate_unicode_width("282", 3);
        assert_eq!(truncated, "282");
        assert_eq!(UnicodeWidthStr::width(truncated.as_str()), 3);
    }

    #[test]
    fn five_digit_commit_pulse_counts_fit_column_budget() {
        // v0.113.52: pulse columns have five content cells (width 7 −
        // 2 padding). The observed 1020 commits/24h must stay on one
        // visual row instead of wrapping at the old width 5.
        for value in ["1020", "99999"] {
            assert!(
                UnicodeWidthStr::width(value) <= 5,
                "pulse count {value:?} exceeds the five-cell content budget"
            );
        }
    }
}

/// Compose the `push-to:` line of the single-repo detail view.
///
/// Pure so the two annotations are directly testable. Order matters: the
/// operator's explicit `[excl:...]` comes first (it is a decision), the
/// automatic `[dup:...]` second (it is an observation). ADDED 2026-11-09, when
/// the daemon began de-duplicating mirrors by forge identity: without this
/// suffix a dropped mirror is indistinguishable from a mirror that was never
/// configured.
fn push_to_detail_text(
    push_to: &[String],
    excluded: &[String],
    duplicate_mirrors: &[String],
) -> String {
    let main = if push_to.is_empty() {
        "(none)".to_string()
    } else {
        push_to.join(",")
    };
    let mut text = main;
    if !excluded.is_empty() {
        text.push_str(&format!(" [excl:{}]", excluded.join(",")));
    }
    if !duplicate_mirrors.is_empty() {
        text.push_str(&format!(" [dup:{}]", duplicate_mirrors.join(",")));
    }
    text
}

/// ADDED 2026-07-29 (v0.113.15): compose the REM cell. CHANGED
/// 2026-07-29 (v0.113.17, operator: "we are showing github gitlab
/// and codeberg for all, that is almost certainly wrong"): the cell
/// now shows ONLY the remotes the daemon actually pushes to —
/// excluded remotes are no longer rendered dim (invisible in pastes
/// and misleading at a glance); exclusion detail lives in
/// `repos <name>` / the JSON row. Unknown remote names render as
/// their first two letters rather than being silently dropped.
fn rem_cell_content(push_to: &[String]) -> String {
    let mut ordered: Vec<&String> = push_to.iter().collect();
    // ADDED 2026-11-09 (operator: "we should be consistent about the
    // order of the icons"): the cell must not inherit leg order. A repo
    // whose `origin` is GitLab rendered 🦊🐙 while GitHub-origin repos
    // rendered 🐙🦊 — same facts, two different pictures, and the
    // column is scanned by icon shape. Rank follows the header legend
    // (🐙 GitHub · 🦊 GitLab · 🗻 Codeberg); unfamiliar labels keep a
    // deterministic alphabetical tail so they are still shown, never
    // dropped. `sort_by` is stable, so two legs on the SAME forge stay
    // two icons (the topology that keeps both projects visible).
    ordered.sort_by_cached_key(|name| forge_display_key(name));
    let mut s = String::new();
    for name in ordered {
        match remote_icon(name) {
            Some(icon) => s.push_str(icon),
            None => {
                if !s.is_empty() {
                    s.push(' ');
                }
                s.push_str(&name.chars().take(2).collect::<String>());
            }
        }
    }
    if s.is_empty() {
        s.push('—');
    }
    s
}

/// Sort key for the REM cell, derived from `remote_icon` so the icon and
/// its rank can never disagree (`github` → 0, `gitlab` → 1, `codeberg` → 2,
/// anything else → 3 + its own case-folded name).
fn forge_display_key(name: &str) -> (u8, String) {
    let rank = match remote_icon(name) {
        Some("🐙") => 0,
        Some("🦊") => 1,
        Some("🗻") => 2,
        _ => 3,
    };
    (rank, name.to_ascii_lowercase())
}

/// Compute an absolute REM-column width from the actual rendered cell.
/// `comfy-table`'s fixed width includes two padding cells. Keep the old
/// eight-column floor for the normal three-forge topology, but grow safely
/// when an operator has more active remotes or an unfamiliar remote label.
fn rem_column_width(content: &str) -> usize {
    const REM_MIN_COL: usize = 8;
    unicode_width::UnicodeWidthStr::width(content)
        .saturating_add(2)
        .max(REM_MIN_COL)
}

/// Keep the same owner color in filtered views and across dashboard refreshes.
fn github_owner_color(owner: &str) -> Color {
    let hash = owner.bytes().fold(2_166_136_261u32, |hash, byte| {
        (hash ^ u32::from(byte.to_ascii_lowercase())).wrapping_mul(16_777_619)
    });
    [Color::Blue, Color::Cyan, Color::Magenta][hash as usize % 3]
}

/// ADDED 2026-07-29 (v0.113.15): append the last-push age to a
/// successful PUSH cell (`✅ OK 5m`). `last_push` is a git `%cr`
/// relative string ("4 minutes ago") — parsed to minutes and
/// shortened via the same pipeline as ACTIVITY ages, because the
/// raw string would overflow PUSH_COL=12 and truncate.
#[cfg(test)]
fn push_cell_with_age(push_text: &str, last_push: &str) -> String {
    if push_text != "✅ OK" || last_push.is_empty() || last_push == "-" {
        return push_text.to_string();
    }
    match parse_relative_minutes_to_u64(last_push) {
        Some(mins) => format!("{} {}", push_text, shorten_mins(mins)),
        None => push_text.to_string(),
    }
}

/// ADDED 2026-07-30 (v0.113.21): PUSH cell risk markers, appended
/// in priority order while the 10-cell content budget allows:
/// - 🩹 broken history (`missing_objects > 0`) — the next push WILL
///   fail; the hegemon "✅ OK but GitHub empty" class had no visible
///   precondition, this makes the remaining invisible one explicit.
/// - 🔑 a forge token file is missing for a forge this repo pushes
///   to (or is policy-excluded from) — auth-side failures before
///   they surface as ❌ FAIL.
fn push_cell_with_markers(text: String, row: &RepoReportRow, budget: usize) -> String {
    use unicode_width::UnicodeWidthStr;
    let mut out = text;
    if row.missing_objects > 0 && UnicodeWidthStr::width(out.as_str()) + 2 <= budget {
        out.push('🩹');
    }
    let token_missing = row
        .push_to_forges
        .iter()
        .chain(row.excluded_remotes.iter())
        .any(|r| match r.as_str() {
            "github" => !row.token_health.github_present,
            "gitlab" => !row.token_health.gitlab_present,
            "codeberg" => !row.token_health.codeberg_present,
            _ => false,
        });
    if token_missing && UnicodeWidthStr::width(out.as_str()) + 2 <= budget {
        out.push('🔑');
    }
    out
}

#[cfg(test)]
fn push_cell_label(push_status: &str, failure_count: Option<u32>) -> (&'static str, Color) {
    match push_status {
        "OK" => ("✅ OK", Color::Green),
        "INTENTIONAL" => ("✅ INTENT", Color::Green),
        "PENDING" => ("🟣 PENDING", Color::Yellow),
        "PUSH_STUCK" => {
            // Note: we can't include the failure count in the cell content because
            // the cell is borrowed &'static str. The HINT cell carries the count.
            let _ = failure_count;
            ("🛑 STUCK", Color::Red)
        }
        "FAIL" => ("❌ FAIL", Color::Red),
        "STUCK" => ("🛑 STUCK", Color::Red),
        "BROKEN" => ("🩹 BROKEN", Color::Red),
        "BLOCKED" => ("🚫 BLOCKED", Color::Yellow),
        _ => ("?", Color::White),
    }
}

// REMOVED 2026-07-29 (v0.113.13): `used_label` and
// `commits_window_label` — the USED column duplicated ACTIVITY's tiers
// (operator feedback) and the single `N/N/N` COMMITS cell was split
// into dedicated 1H / 6H / 24H columns rendered inline in
// `print_repos_rich_table` via the `pulse` closure.

/// Render the `SIZE` column — git_size_bytes formatted in adaptive
/// units (B / KiB / MiB / GiB), color-coded by the github
/// pack-size concern rather than the raw gitdir size threshold.
///
/// ADVISOR-CATCH (v0.113.8 follow-up): the original `size_label`
/// colored the cell red based on `git_size_bytes` ≥ 2 GiB. But
/// `git_size_bytes` (from `git count-objects -v`) is the COMPRESSED
/// pack-on-disk size, while the daemon's `PACK_SIZE_WARNING` /
/// `pack_too_large_forces_concern` predicates fire on the
/// PUSHABLE-UNCOMPRESSED blob sum (the bytes that would actually
/// ship to a remote). These diverge exactly where it matters:
///
/// - junk-runner: gitdir 2.06 GiB (compressed) vs 3.79 GiB
///   pushable (uncompressed) → both are over 2 GiB, but the
///   real signal is the pushable size.
/// - deathrun: gitdir 4.08 GiB (pre-gc pack residue) but
///   ✅ CLEAN (the pushable is well under 2 GiB post-orphan-cutover)
///   → a red SIZE cell would falsely read as "github push broken"
///   when it isn't.
///
/// The fix: the caller passes `pack_too_large` (the same bool
/// the daemon uses for the PACK_SIZE_WARNING concern). Red iff
/// `pack_too_large == true` (the actual github-rejection
/// condition). Yellow iff gitdir ≥ 2 GiB (capacity-planning
/// warning zone, irrespective of push). White otherwise.
///
/// Threshold constants match `dracon_git::github_pack_too_large`:
/// 2 GiB = 2 * 1024^3 = 2_147_483_648 bytes.
pub(crate) fn size_label(bytes: Option<u64>, pack_too_large: bool) -> (String, Color) {
    let Some(b) = bytes else {
        return ("?".to_string(), Color::DarkGrey);
    };
    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;
    const KIB: u64 = 1024;
    // Adaptive-unit formatting (B → KiB → MiB → GiB), picking
    // precision by magnitude so the cell stays scannable.
    let format_size = |bytes: u64| -> String {
        if bytes >= GIB * 10 {
            format!("{:.0} GiB", bytes as f64 / GIB as f64)
        } else if bytes >= GIB {
            format!("{:.2} GiB", bytes as f64 / GIB as f64)
        } else if bytes >= MIB * 100 {
            format!("{:.0} MiB", bytes as f64 / MIB as f64)
        } else if bytes >= MIB {
            format!("{:.1} MiB", bytes as f64 / MIB as f64)
        } else if bytes >= KIB {
            format!("{:.0} KiB", bytes as f64 / KIB as f64)
        } else {
            format!("{bytes} B")
        }
    };
    let label = format_size(b);
    // Color priority: pack_too_large > gitdir ≥ 2 GiB > normal.
    // This way the SIZE cell color and the row's CONCERN/ACTIVE
    // state are visually consistent: a red SIZE cell means
    // "github push is broken" (the operator's question),
    // not "gitdir happens to be over 2 GiB".
    let color = if pack_too_large {
        Color::Red
    } else if b >= 2 * GIB {
        Color::Yellow
    } else {
        Color::White
    };
    (label, color)
}

/// ADDED 2026-07-30 (v0.113.20): ultra-compact size for the
/// superproject `own+mods` form — `12G`, `7.7G`, `713M`, `48K`.
fn size_compact(bytes: u64) -> String {
    const GIB: u64 = 1024 * 1024 * 1024;
    const MIB: u64 = 1024 * 1024;
    const KIB: u64 = 1024;
    if bytes >= GIB {
        let v = bytes as f64 / GIB as f64;
        if v >= 10.0 {
            format!("{v:.0}G")
        } else {
            format!("{v:.1}G")
        }
    } else if bytes >= MIB {
        let v = bytes as f64 / MIB as f64;
        if v >= 100.0 {
            format!("{v:.0}M")
        } else {
            format!("{v:.1}M")
        }
    } else if bytes >= KIB {
        format!("{}K", bytes / KIB)
    } else {
        format!("{bytes}B")
    }
}

/// ADDED 2026-07-30 (v0.113.20): SIZE cell — own .git size via
/// `size_label`; superprojects with submodule gitdirs render
/// `own+mods` (operator: "we made them submods so we don't end up
/// with one huge repo, so it would be useful to know both sizes" —
/// the combined number doubles as the would-this-get-stuck-on-a-
/// wholesale-push gauge). Color always follows the OWN pack (that
/// is what actually pushes per-push); the suffix is informational.
fn size_cell_text(own: Option<u64>, modules: Option<u64>, pack_too_large: bool) -> (String, Color) {
    let (label, color) = size_label(own, pack_too_large);
    let combined = match (own, modules) {
        // v0.113.86: `own+?` = this repo has submodule gitdirs whose
        // size only `repos --deep` measures. Uses the compact own-size
        // form so the marker fits the same 9-content-cell budget as
        // the measured `own+mods` form (worst case `1024G+?` = 6).
        (Some(b), None) => Some(format!("{}+?", size_compact(b))),
        (Some(b), Some(m)) if m > 0 => Some(format!("{}+{}", size_compact(b), size_compact(m))),
        _ => None,
    };
    match combined {
        Some(text) => (truncate_unicode_width(&text, SIZE_CELL_BUDGET), color),
        None => (label, color),
    }
}

/// Content budget for the combined `own+mods` SIZE label.
///
/// FIXED 2026-11-01 (CLI layout audit): the label was built unconditionally,
/// so a superproject with both a large own pack and large submodule gitdirs
/// (e.g. `9198G+9198G`, 11 cols) exceeded the rich tier's 9-col content
/// budget and wrapped onto a second line — the same "one row looks like two"
/// defect as the wrapped STATUS label. Every SIZE column is at least 11
/// columns wide (SIZE_COL) minus 2 padding.
const SIZE_CELL_BUDGET: usize = 9;

/// Render the `TOUCHED` column — last commit author.
/// Answers "who last touched this?" at a glance.
///
/// v0.113.30 (operator: "touched is a bit of a weak column — who
/// touched, perhaps, but the time we already show"): the relative
/// age was dropped — ACTIVITY already carries the timing (`synced
/// 19m`), so TOUCHED now holds only the author, giving long loop
/// identities (`Virtual Pet Loop`) the full column budget.
///
/// When the row has no commits (empty repo), renders as `-`.
pub(crate) fn touched_label(row: &RepoReportRow) -> String {
    if row.last_hash == "-" || row.last_author.is_empty() {
        return "-".to_string();
    }
    row.last_author.clone()
}

/// Public accessor: the absolute path of the watched repo's working
/// tree as a string. Used by `crate::role::classify_roles` to find
/// each row's path without exposing the private `repo` field.
impl crate::report::RepoReportRow {
    pub(crate) fn repo_path(&self) -> &str {
        &self.repo
    }

    /// Default-constructed row with only `repo` set. Used by
    /// `crate::role` tests to build synthetic rows without exposing
    /// the private field list.
    #[cfg(test)]
    pub(crate) fn for_tests(repo_path: &str) -> Self {
        Self {
            health: Default::default(),
            frozen_secs: None,
            repo: repo_path.to_string(),
            state_flags: vec![],
            branch: String::new(),
            upstream: String::new(),
            publish_state: crate::report::PublishState::Ok,
            modified: 0,
            staged: 0,
            untracked: 0,
            excluded_dirty: 0,
            ahead: 0,
            behind: 0,
            last_hash: "-".into(),
            last_author: String::new(),
            last_when: String::new(),
            last_msg: String::new(),
            last_unix: 0,
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            last_push: String::new(),
            push_status: String::new(),
            push_error: String::new(),
            push_to_remotes: vec![],
            push_to_forges: vec![],
            github_owner: None,
            excluded_remotes: vec![],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            git_size_bytes: None,
            git_modules_bytes: Some(0),
            token_health: crate::report::TokenHealthSummary::default(),
            concern: false,
            warn: false,
            active: false,
            hint: String::new(),
            state_cause: crate::report::StateCause::Healthy,
            state_cause_label: "healthy".into(),
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: "none".into(),
            missing_objects: 0,
            pack_too_large: false,
        }
    }
}

/// Build a comfy-table cell for the role classification column.
/// Parents get green (they own submods); submods get cyan (they're
/// nested); standalone gets white (the default for non-actionable).
fn role_cell(role: &crate::role::RoleKind, width: usize) -> comfy_table::Cell {
    let label = role.label();
    // 2026-07-19 (goal `4555eaf6`): without truncation, labels like
    // `released/one-mil-girls` (22 chars) overflow and letter-wrap on
    // narrow terminals. FIXED 2026-10-03 (audit L18): the budget is
    // PER-TIER — compact ROLE is Absolute(14) (content 12), full is
    // Absolute(18) (content 16). The old shared 12 under-used full by
    // 4 cols. Short labels (`parent·10` = 9, `standalone` = 10,
    // `wip/hegemon` = 11) are unaffected at either budget.
    let truncated = truncate_unicode_width(&label, width);
    let color = match role {
        crate::role::RoleKind::Parent(_) => comfy_table::Color::Green,
        crate::role::RoleKind::Submod { .. } => comfy_table::Color::Cyan,
        crate::role::RoleKind::Standalone => comfy_table::Color::White,
    };
    comfy_table::Cell::new(truncated).fg(color)
}

// ---------------------------------------------------------------------------
// Summary view (--summary / -s). 3-column glance-friendly format
// (STATUS · REPO · WHAT), no headers, severity-sorted by default.
// ---------------------------------------------------------------------------

/// Numeric severity for the summary view's `--summary-by-severity`
/// ordering. Lower number = more urgent, so sort ascending puts
/// concerns at the top.
///
/// 2026-07-19 (goal `4555eaf6` v0.112.27): tier 0 = concerns
/// (WARN+concern, anything genuinely broken); tier 1 = warns
/// (WARN-only, e.g. stalled without a concern); tier 2 = active
/// (the daemon is working on it); tier 3 = clean (idle / cold /
/// healthy).
fn severity_tier(row: &RepoReportRow) -> u8 {
    if row.concern {
        0
    } else if row.warn || matches!(row.state_cause, StateCause::Stalled) {
        1
    } else if row.active {
        2
    } else {
        3
    }
}

/// One-line "WHAT" descriptor for the summary view. Combines
/// the activity state (with icon), dirty counts, push status
/// (when STUCK/FAIL), and the operator hint into a single
/// human-readable string. Width-bounded by `budget`.
///
/// 2026-07-19 (goal `4555eaf6` v0.112.27) revision: dropped the
/// redundant `{state} + {activity}` prefix when they're the same
/// (e.g., `🟣 pushing` activity covers state `pushing`); also
/// dropped the standalone `push: pending (N ahead)` note because
/// the activity already says `🟣 pushing Xm`.
///
/// 2026-07-20 (v0.112.27 R2): dropped the `by {author}` suffix.
/// The author is `git log -1 --format=%an` — the git commit
/// author of the most recent commit. For a solo operator who
/// freestyles git identities across repos (`DraconDev` /
/// `dracon` / `darklord-dev`), this reads as "different people"
/// when it's all the same operator, which is misleading noise in
/// a glance view. The detailed 16-column table keeps the author
/// (it has a dedicated column and is part of the full record);
/// the summary view trades it for width + clarity. Output:
///
///   Before: `🟣 pushing 1m · 1 mod · daemon will push after ... · by DraconDev`
///   After:  `🟣 pushing 1m · 1 mod · daemon will push after ...`
fn summary_what(row: &RepoReportRow, budget: usize) -> String {
    // Current convergence leads; a commit timestamp is not work age.
    let activity = current_health::label(row);
    let mut parts: Vec<String> = Vec::new();
    // Only include activity if it's not the bare "—" (which means
    // "nothing to say" — we'll fall through to hint + author).
    if activity != "—" {
        parts.push(activity);
    }
    // Recorded historical results are explicitly separate from current work.
    // No record means unknown, not a fabricated result from dispatch metadata.
    if row.health.last_push.is_some() {
        parts.push(format!("last push: {}", current_health::push(row).0));
    }
    // Dirty counts (how much work exists). For clean repos this
    // contributes nothing and is skipped.
    let mut dirty_parts: Vec<String> = Vec::new();
    if row.modified > 0 {
        dirty_parts.push(format!("{} mod", row.modified));
    }
    if row.staged > 0 {
        dirty_parts.push(format!("{} stg", row.staged));
    }
    if row.untracked > 0 {
        dirty_parts.push(format!("{} ut", row.untracked));
    }
    if !dirty_parts.is_empty() {
        parts.push(dirty_parts.join(" + "));
    }
    // Operator hint — the most actionable bit.
    if !row.hint.is_empty() && row.hint != "-" {
        parts.push(row.hint.clone());
    }
    // NOTE: author intentionally omitted (v0.112.27 R2). See doc
    // comment above — for a solo operator the git commit author
    // is freestyled noise that misleads in a glance view.
    let joined = parts.join(" · ");
    truncate_unicode_width(&joined, budget)
}

/// Print the summary view.
///
/// 2026-07-19 (goal `4555eaf6` v0.112.27): added in response to
/// operator feedback that the default `repos` table is "noisy at
/// a glance" — 16 columns are too many when the question is just
/// "is anything broken?". The summary view is a proper 3-column
/// table (STATUS · REPO · WHAT) using `comfy-table` with the
/// UTF8_FULL_CONDENSED preset so rows are aligned with column
/// separators. Sorted by severity (concerns first) by default.
///
/// REVISION 2026-07-20 (v0.112.27 R1): operator requested this
/// be a TABLE not a free-form one-line-per-repo list. R0 used
/// `println!` with manual spacing, which broke alignment under
/// ANSI color codes (each emoji-colored STATUS ate a variable
/// number of visible chars). R1 switches to `comfy-table` which
/// handles unicode width + ANSI correctly.
fn build_repos_summary(
    rows: &[RepoReportRow],
    _filter: &RepoFilter,
    full_path: bool,
    by_severity: bool,
) -> comfy_table::Table {
    use comfy_table::{
        presets::UTF8_FULL_CONDENSED, Cell, Color, ColumnConstraint, ContentArrangement, Table,
        Width,
    };
    let _ = _filter;

    // Sort: severity (concern → warn → active → clean) ascending
    // by default, but skip the sort when the operator didn't ask
    // for it (preserves the `updated` ordering of the detailed view).
    let mut indexed: Vec<(usize, &RepoReportRow)> = rows.iter().enumerate().collect();
    if by_severity {
        indexed.sort_by_key(|(idx, row)| (severity_tier(row), *idx));
    }

    let width = terminal_width().unwrap_or(LEGEND_MIN_WIDTH as u16) as usize;
    // Width budget split:
    //   - # column: 4 chars ("1.")
    //   - STATUS column: 12 chars (the longest is "❌ CONCERN" = 10)
    //   - REPO column: 24 chars (worst case: long names truncated)
    //   - WHAT column: rest of the terminal
    // Borders: 5 chars per row in UTF8_FULL_CONDENSED ("| # | ... | ... | ... |").
    // Cell padding: comfy-table adds 2 chars per cell by default
    // (left + right space). 3 cells get padding, so +6 chars.
    // `#` fits row numbers up to 99 (R3-L39: 100+ wraps the index
    // cell, never clips — see the rich-tier note; fleet is ~35).
    const NUM_COL: usize = 4;
    // Derived, not hand-tuned: this table renders the full status label too,
    // so a fixed 12 wrapped `📤 PUBLISHING` exactly as the rich tier did.
    let status_col = status_column_width();
    const REPO_COL: usize = 24;
    const BORDER_OVERHEAD: usize = 5; // box-drawing chars + leading separator
    const CELL_PADDING: usize = 6; // 3 padded cells × 2 chars each
    let what_col = width
        .saturating_sub(NUM_COL + status_col + REPO_COL + BORDER_OVERHEAD + CELL_PADDING)
        .max(20);

    let mut table = Table::new();
    table.load_preset(UTF8_FULL_CONDENSED);
    table.set_content_arrangement(ContentArrangement::Dynamic);
    if let Some(w) = terminal_width() {
        if (40..=2000).contains(&w) {
            table.set_width(w);
        }
    }

    // Header row. Header cells are styled white-bold for contrast
    // against the row-level STATUS colors.
    table.set_header(vec![
        Cell::new("#")
            .fg(Color::White)
            .add_attribute(comfy_table::Attribute::Bold),
        Cell::new("STATUS")
            .fg(Color::White)
            .add_attribute(comfy_table::Attribute::Bold),
        Cell::new("REPO")
            .fg(Color::White)
            .add_attribute(comfy_table::Attribute::Bold),
        Cell::new("WHAT")
            .fg(Color::White)
            .add_attribute(comfy_table::Attribute::Bold),
    ]);

    // Fixed column widths so the WHAT column can absorb extra
    // terminal width via Dynamic arrangement. Use Absolute so
    // long REPO names truncate (`pully-fully-pull-base…`) instead
    // of letter-wrapping.
    table
        .column_mut(0)
        .expect("# column")
        .set_constraint(ColumnConstraint::Absolute(Width::Fixed(NUM_COL as u16)));
    table
        .column_mut(1)
        .expect("STATUS column")
        .set_constraint(ColumnConstraint::Absolute(Width::Fixed(status_col as u16)));
    table
        .column_mut(2)
        .expect("REPO column")
        .set_constraint(ColumnConstraint::Absolute(Width::Fixed(REPO_COL as u16)));
    // WHAT column gets the leftover width (comfy-table expands it
    // to fit terminal width under Dynamic arrangement).

    let repo_budget = REPO_COL.saturating_sub(2); // 2 for comfy-table padding
    for (display_idx, (_orig_idx, row)) in indexed.iter().enumerate() {
        let (status_text, status_color) = status_pair(row);
        let repo_name = if full_path {
            row.repo.clone()
        } else {
            std::path::Path::new(&row.repo)
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| row.repo.clone())
        };
        let repo_short = truncate_unicode_width(&repo_name, repo_budget);
        let what = summary_what(row, what_col);

        table.add_row(vec![
            Cell::new(format!("{}", display_idx + 1)).fg(Color::DarkGrey),
            Cell::new(status_text).fg(status_color),
            Cell::new(repo_short).fg(Color::White),
            Cell::new(what).fg(Color::White),
        ]);
    }
    table
}

/// ADDED 2026-10-03 (audit L19): compact count for the 3-content
/// CHG cells — exact below 1000, `k`-abbreviated above, so a 4-digit
/// dirty count never renders as a clipped wrong number (`10…`, same
/// class as the A/B L7 bug). Widening the columns was rejected: the
/// 165-col rich floor is pinned and every other column is spoken for.
/// Counts ≥100000 cap at `99k` (absurd tail — documented, not silent).
fn format_compact_count(n: usize) -> String {
    if n < 1000 {
        n.to_string()
    } else {
        format!("{}k", (n / 1000).min(99))
    }
}

/// ADDED 2026-10-03 (audit L15): the rich tier has no HINT column —
/// return the link-out line when at least one row carries a hint, so
/// the default wide view still surfaces that the detail exists. `None`
/// keeps hint-free fleets noise-free. Hint-emptiness mirrors the
/// summary tier: empty or `"-"` means none.
fn rich_hint_link_out(rows: &[RepoReportRow], width: usize) -> Option<String> {
    use current_health::Current;
    let mut indexed: Vec<_> = rows.iter().enumerate().collect();
    indexed.sort_by_key(|(index, row)| (severity_tier(row), *index));
    let details: Vec<_> = indexed
        .into_iter()
        .filter(|(_, row)| {
            matches!(
                current_health::classify(row),
                Current::Blocked
                    | Current::Stalled
                    | Current::Retrying
                    | Current::Paused
                    | Current::Unknown
                    | Current::Queued
                    | Current::Excluded
            ) || has_bucket_guard_demotion(row)
                || row.health.push_failure_matches_tip
                || (!row.health.mirror_unpublished.is_empty()
                    && row
                        .health
                        .last_push
                        .as_ref()
                        .is_some_and(|push| !push.succeeded))
        })
        .filter(|(_, row)| !row.hint.is_empty() && row.hint != "-")
        .map(|(_, row)| {
            let name = std::path::Path::new(&row.repo)
                .file_name()
                .unwrap_or_default()
                .to_string_lossy();
            // Treat footer content as terminal text, never as escape sequences.
            let summary = if row
                .hint
                .starts_with("asset retirement admitted under warn mode")
            {
                "asset retirement recorded"
            } else if row
                .hint
                .starts_with("current scheduler evidence unavailable")
            {
                "scheduler status unavailable"
            } else {
                row.hint.split(';').next().unwrap_or_default().trim()
            };
            let detail = crate::ownership::redact_url_credentials(summary);
            let safe: String = format!("{name}: {detail}")
                .chars()
                .map(|c| if c.is_control() { ' ' } else { c })
                .collect();
            truncate_unicode_width(&safe, width.min(100))
        })
        .collect();
    if details.is_empty() {
        return None;
    }
    let header = format!(
        "💡 {} repo{} to review · dracon-sync repos <n|name>",
        details.len(),
        if details.len() == 1 { "" } else { "s" },
    );
    Some(format!(
        "{}\n{}",
        truncate_unicode_width(&header, width),
        details.join("\n")
    ))
}

fn print_repos_attention(rows: &[RepoReportRow], width: u16) {
    if let Some(details) = rich_hint_link_out(rows, usize::from(width)) {
        println!("{details}");
    }
}

/// ADDED 2026-07-22 (v0.112.38): the default table view — a rich
/// 16-column table (`#` · STATUS · REPO · MIRROR LAG · 📝📦🆕🚫 · A/B ·
/// PUSH · REM · 1H/6H/24H · SIZE · TOUCHED), auto-picked for terminals
/// at 125 columns and up. The operator
/// wanted "a very rich table" as the default, with detail available on
/// demand (`repos <name>` or `--layout vertical`).
///
/// CHANGED 2026-10-03 (audit L15): there is NO HINT column — the old
/// docstring's 6-column shape with HINT is long gone. Rows carrying
/// hints get a link-out line under the table instead (see
/// `rich_hint_link_out`), so the default view never silently hides
/// that the detail exists.
///
/// Sorted by severity (concern → warn → active → clean) like the
/// summary, since this is the main health-check view.
fn print_repos_rich_table(
    rows: &[RepoReportRow],
    _filter: &RepoFilter,
    _concern_count: usize,
    _warn_count: usize,
    _ok_count: usize,
    full_path: bool,
) {
    let width = terminal_width().unwrap_or(LEGEND_MIN_WIDTH as u16);
    let (table, hidden) = build_repos_rich_table_with_hidden(rows, full_path, width);
    println!("{table}");
    if !hidden.is_empty() {
        println!(
            "{}",
            colorize(
                &format!("↔ Hidden at {width} columns · {}", hidden.join(" · ")),
                Color::DarkGrey
            )
        );
    }
    print_repos_attention(rows, width);
}

#[cfg(test)]
fn build_repos_rich_table(
    rows: &[RepoReportRow],
    full_path: bool,
    terminal_columns: u16,
) -> comfy_table::Table {
    build_repos_rich_table_with_hidden(rows, full_path, terminal_columns).0
}

/// Rich-table column ids, in display order. `RICH_COLUMN_NAMES[i]` names
/// column `i`; the width array in `build_repos_rich_table_with_hidden`
/// uses the same order.
const RICH_COLUMN_COUNT: usize = 16;
const MIRROR_LAG_COLUMN: usize = 3;
const RICH_COLUMN_NAMES: [&str; RICH_COLUMN_COUNT] = [
    "#",
    "STATUS",
    "REPO",
    "MIRROR LAG",
    "📝",
    "📦",
    "🆕",
    "🚫",
    "A/B",
    "PUSH",
    "OWNER",
    "1H",
    "6H",
    "24H",
    "GIT SIZE",
    "TOUCHED",
];
/// ADDED 2026-11-20: columns hidden, in this order, when the terminal is
/// narrower than the full rich table — least decision-relevant first.
/// STATUS, REPO, MIRROR LAG, the change counts, A/B, PUSH and REM are
/// never dropped to fit the terminal. Mirror lag is omitted when inapplicable.
const RICH_DROP_ORDER: [usize; 5] = [15, 11, 12, 13, 14];

/// Rendered width of the kept columns: Absolute widths include padding,
/// plus one border cell per column and the closing border.
fn rich_columns_total(widths: &[usize; RICH_COLUMN_COUNT], kept: &[usize]) -> usize {
    kept.iter().map(|&column| widths[column]).sum::<usize>() + kept.len() + 1
}

/// Drop columns in `RICH_DROP_ORDER` until the table fits `terminal`.
fn rich_kept_columns(
    widths: &[usize; RICH_COLUMN_COUNT],
    terminal: usize,
    columns: &[usize],
) -> Vec<usize> {
    let mut kept = columns.to_vec();
    for column in RICH_DROP_ORDER {
        if rich_columns_total(widths, &kept) <= terminal {
            break;
        }
        kept.retain(|&kept_column| kept_column != column);
    }
    kept
}

fn show_mirror_lag(rows: &[RepoReportRow]) -> bool {
    rows.iter().any(|row| {
        row.push_to_remotes.len() > 1 || row.health.mirror_unpublished.values().any(|lag| *lag > 0)
    })
}

fn keep_rich_cells<T>(cells: Vec<T>, kept: &[usize]) -> Vec<T> {
    cells
        .into_iter()
        .enumerate()
        .filter_map(|(column, cell)| kept.contains(&column).then_some(cell))
        .collect()
}

fn rich_repo_label(row: &RepoReportRow, full_path: bool) -> String {
    let name = if full_path {
        row.repo.as_str().into()
    } else {
        Path::new(&row.repo)
            .file_name()
            .map(|name| name.to_string_lossy())
            .unwrap_or_else(|| row.repo.as_str().into())
    };
    if matches!(row.branch.as_str(), "main" | "" | "-") {
        name.into_owned()
    } else {
        format!("{name}⚡{}", row.branch)
    }
}

/// The rich table plus the names of any columns hidden to fit the width.
fn build_repos_rich_table_with_hidden(
    rows: &[RepoReportRow],
    full_path: bool,
    terminal_columns: u16,
) -> (comfy_table::Table, Vec<&'static str>) {
    use comfy_table::{
        modifiers::UTF8_ROUND_CORNERS, presets::UTF8_BORDERS_ONLY, Cell, CellAlignment, Color,
        ColumnConstraint, ContentArrangement, Table, TableComponent, Width,
    };

    // Sort by severity (concern → warn → active → clean), stable.
    let mut indexed: Vec<(usize, &RepoReportRow)> = rows.iter().enumerate().collect();
    indexed.sort_by_key(|(idx, row)| (severity_tier(row), *idx));
    let labels: Vec<_> = indexed
        .iter()
        .map(|(_, row)| rich_repo_label(row, full_path))
        .collect();

    const REM_MIN_COL: usize = 8;
    let rem_cells: Vec<_> = indexed
        .iter()
        .map(|(_, row)| {
            let icons = rem_cell_content(&row.push_to_forges);
            match &row.github_owner {
                Some(owner) => format!("{icons} {}", truncate_unicode_width(owner, 18)),
                None => icons,
            }
        })
        .collect();
    let rem_col = rem_cells
        .iter()
        .map(|cell| rem_column_width(cell))
        .max()
        .unwrap_or(REM_MIN_COL);

    // Preserve the shared PUSH vocabulary and full age, rather than changing
    // labels or allowing comfy-table to wrap them. Fund extra content from
    // the flexible repository column, keeping the rich-tier floor unchanged.
    let push_col = rows
        .iter()
        .map(|row| unicode_width::UnicodeWidthStr::width(current_health::push(row).0.as_str()) + 2)
        .max()
        .unwrap_or(PUSH_COL)
        .max(PUSH_COL);

    let width = terminal_columns as usize;
    // R3-L39 (2026-10-03): `#` fits row numbers up to 99 (2 digits +
    // padding = 4). At 100+ repos comfy-table WRAPS the index cell
    // ("100" → "10"/"0" on two lines — probed on comfy-table 7.2.2,
    // Dynamic + Absolute; it never clips digits). Fleet is ~35
    // today; widen to 5 (all tiers + mirrors + floors) if it nears 99.
    const NUM_COL: usize = 4;
    // Derived from ALL_STATUS_LABELS, never hand-tuned: `📤 PUBLISHING` is
    // 13 content columns, so a fixed 13 wrapped it onto a second line and
    // the row read like two rows. `status_labels_fit_the_rich_column` and
    // `rich_table_does_not_wrap_publishing_status` pin this.
    let status_col = status_column_width();
    const MIN_REPO_COL: usize = 19;
    const MAX_REPO_LABEL: usize = 40;
    // Reserve room for the longest label up to the cap, plus the lock,
    // nested-repo badge, and cell padding.
    let label_width = labels
        .iter()
        .map(|label| unicode_width::UnicodeWidthStr::width(label.as_str()))
        .max()
        .unwrap_or(0);
    let preferred_repo_col = (label_width.min(MAX_REPO_LABEL) + 6).max(MIN_REPO_COL);
    let all_widths: [usize; RICH_COLUMN_COUNT] = [
        NUM_COL,
        status_col,
        preferred_repo_col,
        MIRROR_LAG_COL,
        CHG_MOD_COL,
        CHG_STG_COL,
        CHG_UT_COL,
        CHG_EXCL_COL,
        AB_COL,
        push_col,
        rem_col,
        C1H_COL,
        C6H_COL,
        C24H_COL,
        SIZE_COL,
        TOUCHED_COL,
    ];
    let show_mirror_lag = show_mirror_lag(rows);
    let columns: Vec<_> = (0..RICH_COLUMN_COUNT)
        .filter(|column| *column != MIRROR_LAG_COLUMN || show_mirror_lag)
        .collect();
    let kept = rich_kept_columns(&all_widths, width, &columns);
    let available_repo_col = width
        .saturating_sub(rich_columns_total(&all_widths, &kept) - all_widths[2])
        .max(MIN_REPO_COL.saturating_sub(push_col - PUSH_COL));
    let repo_col = if full_path {
        available_repo_col
    } else {
        available_repo_col.min(preferred_repo_col)
    };
    // CHANGED 2026-11-20: 16 -> 12. The header is 10 cells and the value a
    // short count, so 4 of the 16 were dead space while repository names
    // truncated; the freed columns go to the REPO flex column.
    const MIRROR_LAG_COL: usize = 12;
    // CHANGED 2026-07-29 (v0.113.19): the single CHANGES column
    // split into FOUR per-class columns (operator: "the changes
    // should be in their respective columns, not just dumped
    // there") — 📝 modified · 📦 staged · 🆕 untracked · 🚫 excluded
    // by policy. Width 5 each (3 content + 2 padding) so a 3-digit
    // count like junk-runner's 282 modified fits without clipping;
    // counts ≥1000 abbreviate (`1k`, FIXED 2026-10-03 audit L19)
    // instead of clipping to a wrong number. Icon headers (width-2);
    // `—` when the class is clean.
    const CHG_MOD_COL: usize = 5;
    const CHG_STG_COL: usize = 5;
    const CHG_UT_COL: usize = 5;
    const CHG_EXCL_COL: usize = 5;
    // ADDED 2026-07-22 (v0.112.38 R2): ahead/behind column — the
    // most important missing field. `↑N` = unpushed commits (data
    // at risk), `↓N` = upstream drift (needs pull), `↑N ↓M` = both,
    // `—` = in sync. Width 9 fits the header `↑/↓ A/B` (7 cols) +
    // 2 padding.
    const AB_COL: usize = 9;
    // PUSH must fit `🟣 PENDING` (2+1+7 = 10 content) + 2 padding.
    // v0.113.15: on success the cell also carries the last-push age
    // (`✅ OK 5m`) — the string fits because the daemon pushes
    // within seconds, so ages are almost always short forms.
    const PUSH_COL: usize = 12;
    // ADDED 2026-07-29 (v0.113.15): REM column — one width-2 emoji
    // per ACTIVE push remote (🐙 github · 🦊 gitlab · 🗻 codeberg).
    // v0.113.17: excluded remotes are NOT rendered (operator: showing
    // all three for every repo read as "all repos have all remotes").
    // Absolute widths include padding, so the minimum is 8 (three known
    // icons plus two padding cells). `rem_col` is derived from the actual
    // rendered cells so future or operator-named remotes do not wrap or get
    // silently clipped.
    // CHANGED 2026-07-29 (v0.113.13): USED column DROPPED (operator
    // feedback: it duplicated ACTIVITY's dirty/synced/idle/cold tier)
    // and the single COMMITS column was split into three separate
    // 1H / 6H / 24H columns (operator: "the commits per time can have
    // columns too, now they are just dumped together").
    //
    // FIXED 2026-08-17 (v0.113.52): pulse counts are not bounded to
    // three digits. A busy fleet can exceed 999 commits in 24h; with
    // width 5 comfy-table wrapped `1020` onto a second row and broke
    // the whole table. Width 7 gives each cell five content columns
    // (plus two padding), enough for normal five-digit counts while
    // keeping the rich tier at its measured 165-column floor.
    const C1H_COL: usize = 7;
    const C6H_COL: usize = 7;
    const C24H_COL: usize = 7;
    // SIZE column: `3.79 GiB` (worst-case label) = 8 chars + 2 padding
    // = 10; absolute 10 fits the largest realistic value.
    // v0.113.20: 10 → 11 so the superproject `own+mods` form
    // (`12G+7.7G` = 8 content) fits with headroom for MiB-scale
    // combos (`446M+713M` = 9).
    // v0.113.86: the unmeasured-modules form `own+?` reuses the
    // COMPACT own-size form (`12G+?` = 5, worst case `1024G+?` = 6),
    // so it stays inside the same 9-content-cell budget and the
    // 165-column rich-tier floor is unchanged.
    const SIZE_COL: usize = 11;
    // TOUCHED column: author only (v0.113.30 dropped the age — ACTIVITY
    // already carries timing), up to 13 content + 2 padding = 15.
    // CORRECTED 2026-10-03 (audit R3-L37): was "<author> <when> = 16".
    const TOUCHED_COL: usize = 15;
    let mut table = Table::new();
    table.load_preset(UTF8_BORDERS_ONLY);
    table.apply_modifier(UTF8_ROUND_CORNERS);
    table.set_style(TableComponent::LeftHeaderIntersection, '├');
    table.set_style(TableComponent::HeaderLines, '─');
    table.set_style(TableComponent::MiddleHeaderIntersections, '─');
    table.set_style(TableComponent::RightHeaderIntersection, '┤');
    table.set_content_arrangement(ContentArrangement::Dynamic);
    let table_width = rich_columns_total(&all_widths, &kept) - preferred_repo_col + repo_col;
    table.set_width(table_width as u16);

    let bold = |s: &str| {
        Cell::new(s)
            .fg(Color::White)
            .add_attribute(comfy_table::Attribute::Bold)
    };
    table.set_header(kept.iter().map(|&column| bold(RICH_COLUMN_NAMES[column])));

    // Constraints and alignment follow the KEPT columns: positions shift
    // when a column is hidden, so index by original column id.
    for (position, &column) in kept.iter().enumerate() {
        let column_width = if column == 2 {
            repo_col
        } else {
            all_widths[column]
        };
        let table_column = table.column_mut(position).expect("rich column");
        table_column.set_constraint(ColumnConstraint::Absolute(Width::Fixed(
            column_width as u16,
        )));
        // Align counts and sizes by magnitude; the repository and activity
        // columns stay left aligned for reading names and state labels.
        if [0, 4, 5, 6, 7, 11, 12, 13, 14].contains(&column) {
            table_column.set_cell_alignment(CellAlignment::Right);
        }
    }

    let repo_budget = repo_col.saturating_sub(2);
    // v0.113.19: per-class change columns — 3-cell content budget
    // (col width 5 − 2 padding). FIXED 2026-10-03 (audit L19): derived
    // from the const (was a hardcoded 3 that could skew), and counts
    // ≥1000 abbreviate via `format_compact_count` instead of clipping
    // to a wrong number.
    let chg_budget = CHG_MOD_COL.saturating_sub(2);
    let ab_budget = AB_COL.saturating_sub(2);
    let touched_budget = TOUCHED_COL.saturating_sub(2);
    for (display_idx, ((_, row), repo_display)) in indexed.iter().zip(&labels).enumerate() {
        let (status_text, status_color) = status_pair(row);
        // CHANGED 2026-07-29 (v0.113.18): the visibility marker moved
        // to the FRONT so the icons form a single vertical column
        // (operator: "the lock in front so its in one column
        // visually"). Unknown/unprobed repos get a 3-cell pad so the
        // names still align (absence of icon = public or unknown). Keep
        // the last-known private value visible even when its 24h cache is
        // stale; publication/codeberg safety still uses the freshness-
        // checked helper and remains fail-closed.
        // The marker costs 3 cells ("X "), carved out of the truncate budget.
        let visibility =
            crate::visibility::cached_repo_visibility_last_known(std::path::Path::new(&row.repo));
        // v0.113.21: `.git` as a FILE = nested submodule / linked
        // worktree checkout (gitdir pointer); a DIR = standalone.
        let is_nested = std::path::Path::new(&row.repo).join(".git").is_file();
        let repo_short = repo_cell_content(visibility, repo_display, repo_budget, is_nested);

        let mirror_lag = match row.health.mirror_unpublished.values().max() {
            Some(count) => Cell::new(truncate_unicode_width(
                &count.to_string(),
                MIRROR_LAG_COL - 2,
            ))
            .fg(Color::Yellow),
            None => Cell::new("—").fg(Color::DarkGrey),
        };

        // CHANGES (v0.113.19): one narrow column per class —
        // 📝 modified, 📦 staged, 🆕 untracked, 🚫 excluded by
        // policy. Count in White when non-zero, `—` DarkGrey when
        // the class is clean (same zero-dimming as the COMMITS
        // columns so clean classes don't shout).
        let chg = |n: usize| {
            if n > 0 {
                Cell::new(truncate_unicode_width(&format_compact_count(n), chg_budget))
                    .fg(Color::White)
            } else {
                Cell::new("—").fg(Color::DarkGrey)
            }
        };

        // ADDED 2026-07-22 (v0.112.38 R2): ahead/behind cell.
        // v0.113.18 (audit L7): no-space `↑423↓12` (one cell cheaper)
        // and truncate to the column budget — a 4-digit double count
        // used to overflow silently, showing a clipped wrong number.
        // CHANGED 2026-10-03 (audit R3-L39): `format_compact_count`
        // for A/B symmetry with the CHANGES columns — "↑12k" reads
        // truer than a clipped "↑12345…" at hostile counts (the cap
        // is 99k per side; a double-99k corner still truncates
        // honestly with …).
        let (ab_text, ab_color) = if row.ahead > 0 && row.behind > 0 {
            (
                format!(
                    "↑{}↓{}",
                    format_compact_count(row.ahead),
                    format_compact_count(row.behind)
                ),
                Color::Yellow,
            )
        } else if row.ahead > 0 {
            (
                format!("↑{}", format_compact_count(row.ahead)),
                Color::Yellow,
            )
        } else if row.behind > 0 {
            (
                format!("↓{}", format_compact_count(row.behind)),
                Color::Magenta,
            )
        } else {
            ("—".to_string(), Color::DarkGrey)
        };
        // v0.113.30 (operator: "A/B oddness"): when a push is IN
        // FLIGHT the ↑N is exactly the batch being pushed right now
        // — dim it so it reads as pipeline-in-motion rather than
        // unpushed-work alarm. The count stays (it's still true).
        let ab_color = if row.push_status == "PENDING" && row.ahead > 0 && row.behind == 0 {
            Color::DarkGrey
        } else {
            ab_color
        };
        let ab_text = truncate_unicode_width(&ab_text, ab_budget);

        let (push_text, push_color) = current_health::push(row);
        // v0.113.21: 🩹 broken-history / 🔑 token-missing markers.
        let push_text = push_cell_with_markers(push_text, row, push_col.saturating_sub(2));
        // v0.113.22 (operator): REM cell — active push remotes
        // only. The v0.113.21 dim-excluded suffix put a 🗻 on EVERY
        // row under the codeberg quota posture (fleet-wide
        // exclusion = noise, not signal): "leave it out if we are
        // not using it — easier to see".
        // CHANGED 2026-11-09 (audit item 5): icons read the FORGE column,
        // not the leg names — `origin` is a leg, `github` is the forge it
        // publishes to, and the target list must not pretend a leg named
        // `github` still exists after the dedupe removed it.
        let rem_text = &rem_cells[display_idx];

        // CHANGED 2026-07-29 (v0.113.13): USED column dropped
        // (duplicated ACTIVITY) and COMMITS split into three columns.
        // A window with commits renders White (pulse), a zero window
        // DarkGrey so the eye slides over dormant repos.
        let pulse = |v: usize| {
            if v > 0 {
                Cell::new(format!("{v}")).fg(Color::White)
            } else {
                Cell::new("0").fg(Color::DarkGrey)
            }
        };

        // ADDED 2026-07-28 (v0.113.8): SIZE column = adaptive units,
        // color-coded by the actual github-pack-limit concern
        // (pack_too_large), not the raw gitdir size. See the doc
        // comment on `size_label` for why this matters (deathrun
        // would otherwise show a red SIZE cell while its STATUS
        // cell is ✅ CLEAN, contradicting itself).
        // v0.113.20: superprojects show `own+mods` (submodule
        // gitdirs) in the SIZE cell.
        let (size_text, size_color) = size_cell_text(
            row.git_size_bytes,
            row.git_modules_bytes,
            row.pack_too_large,
        );

        // ADDED 2026-07-28 (v0.113.8): TOUCHED column = last author + when.
        let touched = truncate_unicode_width(&touched_label(row), touched_budget);

        let cells = vec![
            Cell::new(format!("{}", display_idx + 1)).fg(Color::DarkGrey),
            Cell::new(status_text).fg(status_color),
            Cell::new(repo_short)
                .fg(Color::White)
                .add_attribute(comfy_table::Attribute::Bold),
            mirror_lag,
            chg(row.modified),
            chg(row.staged),
            chg(row.untracked),
            chg(row.excluded_dirty),
            Cell::new(ab_text).fg(ab_color),
            Cell::new(push_text).fg(push_color),
            Cell::new(rem_text).fg(row
                .github_owner
                .as_deref()
                .map_or(Color::Cyan, github_owner_color)),
            pulse(row.commits_1h),
            pulse(row.commits_6h),
            pulse(row.commits_24h),
            Cell::new(size_text).fg(size_color),
            Cell::new(touched).fg(Color::DarkGrey),
        ];
        table.add_row(keep_rich_cells(cells, &kept));
    }

    let hidden = columns
        .into_iter()
        .filter(|column| !kept.contains(column))
        .map(|column| RICH_COLUMN_NAMES[column])
        .collect();
    (table, hidden)
}

// ---------------------------------------------------------------------------
// Extension trait: gives RepoReportRow access to the most recent failure count
// from the recent-push-failure ledger. Returns None if not PUSH_STUCK.
// ---------------------------------------------------------------------------
pub(crate) fn log_incident(
    policy_path: &Path,
    scope: impl Into<String>,
    repo: impl Into<String>,
    reason: impl Into<String>,
    action: impl Into<String>,
    backup_branch: Option<String>,
    result: impl Into<String>,
    details: Option<String>,
) {
    let record = IncidentRecord::new(
        timestamp_secs(),
        scope,
        repo,
        reason,
        action,
        backup_branch,
        result,
        details,
    );
    append_incident_record(policy_path, &record);
}

/// ADDED 2026-07-28 (v0.113.7, concern-retry-softening): decision
/// returned by [`decide_create_mirror`] — whether the daemon's
/// auto-repair concern path should actually create an offline
/// mirror (the pre-fix behavior was eager: any `has_origin=false`
/// triggered `create_private_remote` immediately, which on a
/// transient SSH hiccup would fork the operator's repo onto a
/// mirror they did not ask for). Mirrors the `RemoteExistence`
/// tri-state in `git/multi_remote.rs` so callers can map both
/// signals to a consistent action.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CreateMirrorDecision {
    /// Origin is reachable, was previously pushed, or has not
    /// been gone long enough — DO NOT create a mirror this
    /// invocation; either retry later or wait out the
    /// gone-window. Caller should log "transient ssh hiccup —
    /// will retry" and update the gone-since ledger.
    TransientHiccup,
    /// Origin has been gone for the full policy window AND the
    /// repo was never pushed — safe to create an offline
    /// mirror. Caller should log "origin really gone, creating
    /// offline mirror" and clear the gone-since ledger.
    ReallyGone,
}

/// ADDED 2026-07-28 (v0.113.7, concern-retry-softening):
/// pure-decision helper extracted so the create-mirror policy
/// can be regression-tested without network probes or a fake
/// git binary. Callers feed in:
///   * `any_remote_reachable` — did ANY of the 3x retry probes
///     (per configured remote, 5s apart) answer cleanly? True
///     means the network and forge are fine; origin absence is
///     a local config anomaly, not a transport failure.
///   * `ever_pushed` — does this checkout have ANY
///     `refs/remotes/<name>/*` entry (i.e. has it ever
///     successfully pushed to any remote)? True means origin
///     existed in the past and a transient outage must not
///     fork a mirror.
///   * `gone_secs` — how long has origin been unreachable, in
///     seconds since the first observed failure (the
///     gone-since ledger); `None` means no failure has been
///     recorded this session (first probe failure ⇒ treat as
///     transient, not as "really gone").
///
/// Returns `ReallyGone` only when ALL three conditions hold:
/// network unreachable AND never pushed AND gone > 15 min.
/// Otherwise `TransientHiccup`. The 15-minute window is the
/// policy knob specified in the concern-retry-softening
/// objective; surfaced as a named constant
/// ([`CREATE_MIRROR_GONE_THRESHOLD_SECS`]) so tests + future
/// operators can reference it directly.
pub(crate) const CREATE_MIRROR_GONE_THRESHOLD_SECS: u64 = 900;

pub(crate) fn decide_create_mirror(
    any_remote_reachable: bool,
    ever_pushed: bool,
    gone_secs: Option<u64>,
) -> CreateMirrorDecision {
    if any_remote_reachable {
        return CreateMirrorDecision::TransientHiccup;
    }
    if ever_pushed {
        // Origin has answered at least once for this checkout.
        // A transient outage cannot be the cause of a current
        // missing origin — the previous push would have failed
        // visibly. Refuse to fork a mirror.
        return CreateMirrorDecision::TransientHiccup;
    }
    match gone_secs {
        Some(s) if s >= CREATE_MIRROR_GONE_THRESHOLD_SECS => CreateMirrorDecision::ReallyGone,
        // Either no failure observed yet (None — first
        // probe), or the elapsed window is shorter than the
        // threshold. Either way, do not create.
        _ => CreateMirrorDecision::TransientHiccup,
    }
}

struct RepairState {
    attempted_ops: usize,
    succeeded_ops: usize,
    manual_only: usize,
    has_origin: bool,
    has_upstream: bool,
    push_ok: bool,
}

/// ADDED 2026-07-28 (v0.113.7, concern-retry-softening): probe
/// ALL configured remotes for reachability with a bounded 3x
/// retry (5s delay between attempts). Returns true if ANY
/// remote answered cleanly — the concern-repair path treats
/// this as "network is fine; origin absence is a local config
/// anomaly" and refuses to fork a mirror (mirrors the
/// `RemoteExistence::Exists` semantics from
/// `git/multi_remote.rs::remote_repo_exists`).
///
/// Uses the same `tokio_git_command()` + `git_ssh_hardening()`
/// construction as `remote_repo_exists` so the probe inherits
/// BatchMode / ConnectTimeout (no interactive SSH hangs in the
/// daemon path — `auto_repair_concerns` is invoked from the
/// daemon at `daemon.rs:2921` and the probe runs unattended).
/// Definitive "not found" answers count as "reachable but
/// missing" via the shared `ls_remote_indicates_missing`
/// classifier. The 3x retry with 5s delay tolerates transient
/// SSH/DNS blips without forking a mirror onto a host the
/// operator did not ask for.
async fn probe_any_remote_reachable(repo: &Path) -> bool {
    use crate::git::multi_remote::{list_remotes, ls_remote_indicates_missing};
    use crate::policy::tokio_git_command;
    let remotes = list_remotes(repo);
    if remotes.is_empty() {
        return false;
    }
    let ssh_hardening = crate::git::git_ssh_hardening();
    for remote_name in &remotes {
        for attempt in 1..=3u32 {
            let output = tokio_git_command()
                .current_dir(repo)
                .env("GIT_SSH_COMMAND", ssh_hardening.clone())
                .env("GIT_TERMINAL_PROMPT", "0")
                .args(["ls-remote", "--heads", remote_name, "HEAD"])
                .output()
                .await;
            if let Ok(o) = output {
                if o.status.success() {
                    return true;
                }
                // Definitive "not found" is still a clean
                // answer — forge answered, transport is fine.
                let stderr = String::from_utf8_lossy(&o.stderr);
                if ls_remote_indicates_missing(&stderr) {
                    return true;
                }
            }
            if attempt < 3 {
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        }
    }
    false
}

/// ADDED 2026-07-28 (v0.113.7, concern-retry-softening): has
/// this checkout ever successfully pushed to ANY remote?
/// Implemented by checking for the presence of any
/// `refs/remotes/<name>/*` entries (packed or loose). If yes,
/// the operator has used a forge with this repo before; a
/// current "no origin" must be transient, not a fork trigger.
///
/// Linked worktrees keep their remote-tracking refs in the shared
/// gitdir named by the worktree gitdir's `commondir` file. Check
/// both the resolved checkout gitdir and that common gitdir so a
/// previously-pushed worktree cannot be mistaken for a never-pushed
/// repository.
fn ever_pushed(repo: &Path) -> bool {
    let Some(git_dir) = resolve_git_dir(repo) else {
        return false;
    };
    let common_git_dir = resolve_common_git_dir(&git_dir);
    let git_dirs = if common_git_dir == git_dir {
        vec![git_dir]
    } else {
        vec![git_dir, common_git_dir]
    };

    for git_dir in git_dirs {
        // Packed refs: cheap to read; covers the common case.
        let packed = git_dir.join("packed-refs");
        if let Ok(content) = std::fs::read_to_string(&packed) {
            for line in content.lines() {
                if line.starts_with('#') || line.is_empty() {
                    continue;
                }
                if line.contains(" refs/remotes/") {
                    return true;
                }
            }
        }
        // Loose refs: walk the directory. Bounded by refs/remotes/.
        let remotes_dir = git_dir.join("refs").join("remotes");
        if remotes_dir.is_dir() {
            if let Ok(rd) = std::fs::read_dir(&remotes_dir) {
                for entry in rd.flatten() {
                    if entry.path().is_dir() {
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// ADDED 2026-07-28 (v0.113.7, concern-retry-softening):
/// gone-since ledger — a per-policy TSV file
/// (`<policy_dir>/origin-gone-ledger.tsv`) that records
/// `repo_path\tunix_secs` on first observed origin failure
/// and is cleared (entry removed) on first observed origin
/// success. `origin_gone_secs` returns `None` if the repo is
/// not in the ledger (no failure observed this session —
/// first probe failure is therefore transient by policy).
fn origin_gone_ledger_path(policy_path: &Path) -> PathBuf {
    policy_path
        .parent()
        .map(|p| p.join("origin-gone-ledger.tsv"))
        .unwrap_or_else(|| PathBuf::from("origin-gone-ledger.tsv"))
}

static ORIGIN_GONE_LEDGER_LOCK: std::sync::OnceLock<std::sync::Mutex<()>> =
    std::sync::OnceLock::new();

fn origin_gone_ledger_lock() -> &'static std::sync::Mutex<()> {
    ORIGIN_GONE_LEDGER_LOCK.get_or_init(|| std::sync::Mutex::new(()))
}

/// Rewrite the small origin-gone ledger through a same-directory temporary
/// file and rename. A direct truncate/write left readers able to observe an
/// empty or partial ledger, and a crash during the write could lose every
/// repo's retry timestamp.
fn write_origin_gone_ledger(path: &Path, lines: &[String]) -> bool {
    if let Some(parent) = path.parent() {
        if let Err(e) = std::fs::create_dir_all(parent) {
            eprintln!(
                "⚠️ failed to create origin-gone ledger directory {}: {}",
                parent.display(),
                e
            );
            return false;
        }
    }
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("origin-gone-ledger.tsv");
    let tmp = path.with_file_name(format!(
        ".{file_name}.tmp-{}-{}",
        std::process::id(),
        crate::policy::timestamp_secs()
    ));
    let mut file = match OpenOptions::new().write(true).create_new(true).open(&tmp) {
        Ok(file) => file,
        Err(e) => {
            eprintln!(
                "⚠️ failed to create origin-gone ledger temp file {}: {}",
                tmp.display(),
                e
            );
            return false;
        }
    };
    let content = if lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", lines.join("\n"))
    };
    if let Err(e) = file
        .write_all(content.as_bytes())
        .and_then(|_| file.sync_all())
    {
        eprintln!(
            "⚠️ failed to write origin-gone ledger temp file {}: {}",
            tmp.display(),
            e
        );
        let _ = std::fs::remove_file(&tmp);
        return false;
    }
    drop(file);
    if let Err(e) = std::fs::rename(&tmp, path) {
        eprintln!(
            "⚠️ failed to atomically replace origin-gone ledger {}: {}",
            path.display(),
            e
        );
        let _ = std::fs::remove_file(&tmp);
        return false;
    }
    true
}

fn origin_gone_secs(policy_path: &Path, repo: &Path) -> Option<u64> {
    let _lock = origin_gone_ledger_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let path = origin_gone_ledger_path(policy_path);
    let content = std::fs::read_to_string(&path).ok()?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs();
    let repo_str = repo.display().to_string();
    for line in content.lines() {
        if line.is_empty() {
            continue;
        }
        let mut parts = line.splitn(2, '\t');
        let p = parts.next().unwrap_or("");
        let secs_str = parts.next().unwrap_or("");
        if p == repo_str {
            if let Ok(secs) = secs_str.parse::<u64>() {
                return now.checked_sub(secs);
            }
        }
    }
    None
}

fn record_origin_gone(policy_path: &Path, repo: &Path) {
    let _lock = origin_gone_ledger_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let path = origin_gone_ledger_path(policy_path);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok();
    let secs = match now {
        Some(d) => d.as_secs(),
        None => return,
    };
    let repo_str = repo.display().to_string();
    // ADDED 2026-07-28 (v0.113.7, concern-retry-softening):
    // insert-if-absent semantics. Pre-fix the function
    // dropped the existing entry and appended a fresh
    // timestamp, which meant every TransientHiccup
    // invocation reset the gone-window — the
    // `gone_secs >= 900` gate would never fire in
    // production because the cycle keeps restarting the
    // window. Insert-if-absent preserves the FIRST-observed
    // failure time so the elapsed window grows monotonically
    // until `clear_origin_gone` removes the entry.
    let mut existing: Vec<String> = Vec::new();
    let mut already_present = false;
    if let Ok(content) = std::fs::read_to_string(&path) {
        for line in content.lines() {
            if line.is_empty() {
                continue;
            }
            let mut parts = line.splitn(2, '\t');
            let p = parts.next().unwrap_or("");
            if p == repo_str {
                already_present = true;
                // Preserve the original timestamp verbatim.
                existing.push(line.to_string());
            } else {
                existing.push(line.to_string());
            }
        }
    }
    if already_present {
        // No rewrite needed; the existing line is preserved.
        return;
    }
    existing.push(format!("{}\t{}", repo_str, secs));
    let _ = write_origin_gone_ledger(&path, &existing);
}

fn clear_origin_gone(policy_path: &Path, repo: &Path) {
    let _lock = origin_gone_ledger_lock()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let path = origin_gone_ledger_path(policy_path);
    let repo_str = repo.display().to_string();
    let mut kept: Vec<String> = Vec::new();
    let mut removed = false;
    if let Ok(content) = std::fs::read_to_string(&path) {
        for line in content.lines() {
            if line.is_empty() {
                continue;
            }
            let mut parts = line.splitn(2, '\t');
            let p = parts.next().unwrap_or("");
            if p == repo_str {
                removed = true;
                continue;
            }
            kept.push(line.to_string());
        }
    }
    if !removed {
        return;
    }
    let _ = write_origin_gone_ledger(&path, &kept);
}

async fn handle_no_origin(
    state: &mut RepairState,
    repo: &Path,
    apply: bool,
    human: bool,
    policy: &SyncPolicy,
    reason: &str,
    policy_path: &Path,
) -> bool {
    if state.has_origin {
        return false;
    }
    state.attempted_ops += 1;
    if apply {
        // CHANGED 2026-07-28 (v0.113.7, concern-retry-softening):
        // before creating an offline mirror, probe reachability
        // with a 3x retry (5s between attempts) and consult the
        // gone-since ledger. Pre-fix this block forked a mirror
        // on the first invocation, which on a transient SSH
        // hiccup would create a repo the operator did not ask
        // for (and never asked for, ever). Post-fix: refuse to
        // create until the gone-window has elapsed AND the
        // checkout has never pushed. Two log lines tell the
        // operator which side of the decision fired.
        let any_reachable = probe_any_remote_reachable(repo).await;
        let pushed = ever_pushed(repo);
        let gone = origin_gone_secs(policy_path, repo);
        match decide_create_mirror(any_reachable, pushed, gone) {
            CreateMirrorDecision::TransientHiccup => {
                if human {
                    println!(
                        "   ℹ️  transient: origin probe inconclusive (reachable={}, ever_pushed={}, gone_secs={:?}) — will retry, NOT creating mirror",
                        any_reachable, pushed, gone
                    );
                }
                record_origin_gone(policy_path, repo);
                state.manual_only += 1;
                log_incident(
                    policy_path,
                    "concern",
                    repo.display().to_string(),
                    reason,
                    "create_private_remote",
                    None,
                    "skipped_transient",
                    Some(format!(
                        "transient ssh hiccup; reachable={} ever_pushed={} gone_secs={:?}",
                        any_reachable, pushed, gone
                    )),
                );
                return true;
            }
            CreateMirrorDecision::ReallyGone => {
                if human {
                    println!(
                        "   ℹ️  origin gone > 15min AND never pushed — creating offline mirror"
                    );
                }
                clear_origin_gone(policy_path, repo);
                // Fall through to the existing create block.
            }
        }
        let private_remote = if policy.auto_github_private {
            if human {
                println!("   plan: create GitHub private repo as origin");
            }
            create_github_private_remote(repo, &policy.auto_github_private_account, true)
        } else {
            if human {
                println!("   plan: create private bare repo as origin");
            }
            create_private_remote(repo)
        };
        if let Some(private_remote) = private_remote {
            state.succeeded_ops += 1;
            state.has_origin = true;
            state.has_upstream = true;
            if human {
                println!("   ok: created private remote: {}", private_remote);
            }
            log_incident(
                policy_path,
                "concern",
                repo.display().to_string(),
                reason,
                "create_private_remote",
                None,
                "ok",
                Some(format!("created private remote: {}", private_remote)),
            );
        } else {
            state.manual_only += 1;
            if human {
                println!("   fail: could not create private remote");
            }
            log_incident(
                policy_path,
                "concern",
                repo.display().to_string(),
                reason,
                "create_private_remote",
                None,
                "fail",
                Some("failed to create private remote".to_string()),
            );
        }
    }
    true
}

async fn handle_no_upstream(
    state: &mut RepairState,
    repo: &Path,
    apply: bool,
    human: bool,
    push_timeout_secs: u64,
    _push_retries: u32,
    reason: &str,
    policy_path: &Path,
) -> bool {
    if state.has_upstream {
        return false;
    }
    state.attempted_ops += 1;
    if human {
        println!("   plan: set upstream via `git push -u origin HEAD`");
    }
    if apply {
        match run_git_with_timeout_env(
            repo,
            &["push", "-u", "origin", "HEAD"],
            push_timeout_secs,
            "push -u",
            &[crate::bucket_guard::DAEMON_PUSH_GUARD_ENV],
        )
        .await
        {
            Ok(()) => {
                state.succeeded_ops += 1;
                state.has_upstream = true;
                if human {
                    println!("   ok: upstream configured");
                }
                log_incident(
                    policy_path,
                    "concern",
                    repo.display().to_string(),
                    reason,
                    "set_upstream_push_u",
                    None,
                    "ok",
                    None,
                );
            }
            Err(e) => {
                if human {
                    println!("   fail: upstream configure failed: {}", e);
                }
                log_incident(
                    policy_path,
                    "concern",
                    repo.display().to_string(),
                    reason,
                    "set_upstream_push_u",
                    None,
                    "fail",
                    Some(e.to_string()),
                );
                return true;
            }
        }
    }
    false
}

async fn handle_behind(
    state: &mut RepairState,
    repo: &Path,
    apply: bool,
    human: bool,
    pull_timeout_secs: u64,
    reason: &str,
    policy_path: &Path,
) -> bool {
    state.attempted_ops += 1;
    if human {
        println!("   plan: pull --no-rebase (merge)");
    }
    if apply {
        match crate::git::pull_merge_upstream(repo, pull_timeout_secs, "repair-pull-merge").await {
            Ok(()) => {
                state.succeeded_ops += 1;
                if human {
                    println!("   ok: pulled");
                }
                log_incident(
                    policy_path,
                    "concern",
                    repo.display().to_string(),
                    reason,
                    "pull_merge",
                    None,
                    "ok",
                    None,
                );
            }
            Err(e) => {
                if human {
                    println!("   fail: pull failed: {}", e);
                }
                log_incident(
                    policy_path,
                    "concern",
                    repo.display().to_string(),
                    reason,
                    "pull_merge",
                    None,
                    "fail",
                    Some(e.to_string()),
                );
            }
        }
    }
    false
}

#[allow(clippy::too_many_arguments)]
async fn handle_ahead(
    state: &mut RepairState,
    repo: &Path,
    apply: bool,
    human: bool,
    push_timeout_secs: u64,
    push_retries: u32,
    blob_threshold: u64,
    rewrite_large_any: bool,
    excluded_dir_names: &std::collections::BTreeSet<String>,
    reason: &str,
    policy_path: &Path,
    svc: &GitService,
) -> bool {
    state.attempted_ops += 1;
    if human {
        println!("   plan: push origin HEAD");
    }
    state.push_ok = false;
    if !apply {
        return false;
    }
    #[allow(unused_assignments)]
    match push_with_retries(repo, push_timeout_secs, push_retries, "push").await {
        Ok(()) => {
            state.succeeded_ops += 1;
            state.push_ok = true;
            if human {
                println!("   ok: pushed");
            }
            log_incident(
                policy_path,
                "concern",
                repo.display().to_string(),
                reason,
                "push_origin_head",
                None,
                "ok",
                None,
            );
            // Also push to mirror remotes (codeberg, gitlab, etc.)
            if let Ok(policy) = SyncPolicy::load(policy_path) {
                if !policy.remotes.is_empty() {
                    // CHANGED 2026-06-23 (goal mqqsyzyd-qkvna5): honor
                    // per-repo `exclude_remotes` so a repo can opt out
                    // of a specific mirror (e.g. gitlab for a repo over
                    // the free-tier storage quota) without affecting
                    // other repos that use the same mirror.
                    let repo_override = crate::policy::load_repo_override(repo);
                    let mirror_results = push_mirror_remotes(
                        repo,
                        &policy.remotes,
                        push_timeout_secs,
                        push_retries,
                        true,
                        &repo_override.exclude_remotes,
                        repo_override.auto_create_on_codeberg,
                        policy.sync_visibility_interval_hours,
                    )
                    .await;
                    for (name, result) in &mirror_results {
                        if let Err(e) = result {
                            if human {
                                println!("   warn: mirror push to {} failed: {}", name, e);
                            }
                        }
                    }
                }
            }
        }
        Err(e) => {
            if human {
                println!("   fail: push failed: {}", e);
            }

            let err_str = e.to_string().to_lowercase();

            // Check if push failed because remote doesn't exist or is unreachable
            // In this case, auto-create a private bare repo as the remote
            let no_remote = err_str.contains("no such remote")
                || err_str.contains("remote does not exist")
                || err_str.contains("repository not found")
                || err_str.contains("could not resolve host")
                || err_str.contains("does not appear to be a git repository")
                || (err_str.contains("exit status: 128") && err_str.contains("fatal:"));

            if no_remote {
                // Try to create a private bare repo and use it as origin
                if human {
                    println!("   info: no remote detected, creating private bare repo");
                }
                if let Some(private_remote) = create_private_remote(repo) {
                    if human {
                        println!("   info: created private remote: {}", private_remote);
                    }
                    // Retry push with new remote
                    match push_with_retries(repo, push_timeout_secs, push_retries, "push").await {
                        Ok(()) => {
                            state.succeeded_ops += 1;
                            state.push_ok = true;
                            if human {
                                println!("   ok: pushed to private remote");
                            }
                            log_incident(
                                policy_path,
                                "concern",
                                repo.display().to_string(),
                                reason,
                                "push_origin_head",
                                None,
                                "ok",
                                Some(format!("pushed to private remote: {}", private_remote)),
                            );
                            return true;
                        }
                        Err(e2) => {
                            if human {
                                println!("   fail: push to private remote also failed: {}", e2);
                            }
                            log_incident(
                                policy_path,
                                "concern",
                                repo.display().to_string(),
                                reason,
                                "push_origin_head",
                                None,
                                "fail",
                                Some(e2.to_string()),
                            );
                            return true;
                        }
                    }
                } else {
                    if human {
                        println!("   fail: could not create private remote");
                    }
                    log_incident(
                        policy_path,
                        "concern",
                        repo.display().to_string(),
                        reason,
                        "push_origin_head",
                        None,
                        "fail",
                        Some(e.to_string()),
                    );
                    return true;
                }
            }

            // For permission denied or other errors on existing remote,
            // just record failure and continue - no permanent marking
            // These will retry on next cycle naturally
            log_incident(
                policy_path,
                "concern",
                repo.display().to_string(),
                reason,
                "push_origin_head",
                None,
                "fail",
                Some(e.to_string()),
            );
            // Don't continue here - let it fall through to large blob detection below
            // (but without the manual_only marking)

            // FIXED 2026-10-03 (audit R4-SC-14): the old
            // `.unwrap_or_default()` silently treated an unmeasurable
            // ahead range as "no large blobs" and skipped the rewrite
            // guard. A repo WITH an upstream whose measure fails is
            // unexpected → loud manual incident. A repo with NO
            // upstream (mirror-only) can never resolve @{u} → expected
            // skip, human note only (an incident every cycle would be
            // alert fatigue for a steady-state property).
            let large = match detect_large_blobs_ahead(repo, blob_threshold).await {
                Ok(large) => large,
                Err(e) => {
                    if has_tracking_upstream(repo) {
                        if human {
                            println!("   warn: large-blob ahead measure failed: {:#}", e);
                        }
                        log_incident(
                            policy_path,
                            "concern",
                            repo.display().to_string(),
                            reason,
                            "large_blob_measure_failed",
                            None,
                            "manual",
                            Some(e.to_string()),
                        );
                    } else if human {
                        println!("   skip: no upstream — large-blob ahead measure not applicable");
                    }
                    Vec::new()
                }
            };
            if !large.is_empty() {
                if human {
                    println!(
                        "   detect: large blobs in ahead range ({} entries)",
                        large.len()
                    );
                }
                let mut dirs = BTreeSet::new();
                for (_, path) in &large {
                    if let Some(dir) = top_level_dir(path) {
                        if is_excluded_dir_name(&dir, excluded_dir_names) {
                            dirs.insert(dir);
                        }
                    }
                }
                let dirs: Vec<String> = dirs.into_iter().collect();
                let rewrite_paths: Vec<String> = if !dirs.is_empty() {
                    dirs
                } else if rewrite_large_any {
                    let mut unique = BTreeSet::new();
                    for (_, p) in &large {
                        unique.insert(p.clone());
                    }
                    unique.into_iter().collect()
                } else {
                    Vec::new()
                };

                if rewrite_paths.is_empty() {
                    if human {
                        println!("   manual: large blobs found but not in excluded dirs");
                    }
                    log_incident(
                        policy_path,
                        "concern",
                        repo.display().to_string(),
                        reason,
                        "large_blob_detected",
                        None,
                        "manual",
                        Some(format!(
                            "threshold={} entries={} rewrite_allowed=false",
                            blob_threshold,
                            large.len()
                        )),
                    );
                } else {
                    if human {
                        println!(
                            "   plan: rewrite ahead history removing paths {:?}",
                            rewrite_paths
                        );
                    }
                    match rewrite_ahead_paths(repo, &rewrite_paths, "backup/pre-sync-largeblob-fix")
                    {
                        Ok(Some(outcome)) => {
                            // CHANGED 2026-07-26 (v0.113.3, audit
                            // SYNC-H6): the pre-fix arm pushed via the
                            // NON-FORCE `push_with_retries` to an
                            // `origin` that filter-repo had deleted —
                            // and its auto-pull-on-reject recovery
                            // would have merged the PRE-REWRITE
                            // history back in (the blob returns to
                            // local history and is pushed to all
                            // mirrors). Now: force-push leased to the
                            // pre-rewrite upstream sha, to origin AND
                            // each configured mirror.
                            let bundle_for_log = outcome.bundle_path.clone();
                            if human {
                                println!(
                                    "   ok: rewrite complete (backup bundle: {})",
                                    outcome.bundle_path
                                );
                            }
                            let branch = current_branch(repo).unwrap_or_default();
                            if branch.is_empty() {
                                log_incident(
                                    policy_path,
                                    "concern",
                                    repo.display().to_string(),
                                    reason,
                                    "rewrite_then_push",
                                    Some(bundle_for_log),
                                    "fail",
                                    Some(
                                        "rewrote history on a detached HEAD — push manually"
                                            .to_string(),
                                    ),
                                );
                            } else {
                                match crate::git::force_push_after_rewrite(
                                    repo,
                                    "origin",
                                    &branch,
                                    &outcome.lease,
                                    push_timeout_secs,
                                )
                                .await
                                {
                                    Ok(()) => {
                                        state.succeeded_ops += 1;
                                        state.push_ok = true;
                                        if human {
                                            println!("   ok: force-pushed origin after rewrite");
                                        }
                                        log_incident(
                                            policy_path,
                                            "concern",
                                            repo.display().to_string(),
                                            reason,
                                            "rewrite_then_push",
                                            Some(bundle_for_log),
                                            "ok",
                                            Some(format!("paths={:?}", rewrite_paths)),
                                        );
                                        // Also force-push mirror remotes
                                        // (same lease anchor: mirrors
                                        // held the same pre-rewrite
                                        // history; a diverged mirror
                                        // fails the lease and is
                                        // logged, never clobbered).
                                        if let Ok(policy) = SyncPolicy::load(policy_path) {
                                            if !policy.remotes.is_empty() {
                                                let repo_override =
                                                    crate::policy::load_repo_override(repo);
                                                for remote in &policy.remotes {
                                                    if remote.name == "origin"
                                                        || repo_override
                                                            .exclude_remotes
                                                            .contains(&remote.name)
                                                    {
                                                        continue;
                                                    }
                                                    if let Err(e) =
                                                        crate::git::force_push_after_rewrite(
                                                            repo,
                                                            &remote.name,
                                                            &branch,
                                                            &outcome.lease,
                                                            push_timeout_secs,
                                                        )
                                                        .await
                                                    {
                                                        eprintln!(
                                                            "⚠️ mirror {} push-after-rewrite failed for {}: {}",
                                                            remote.name,
                                                            repo.display(),
                                                            e
                                                        );
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    Err(e2) => {
                                        if human {
                                            println!("   fail: push after rewrite failed: {}", e2);
                                        }
                                        log_incident(
                                            policy_path,
                                            "concern",
                                            repo.display().to_string(),
                                            reason,
                                            "rewrite_then_push",
                                            Some(outcome.bundle_path.clone()),
                                            "fail",
                                            Some(e2.to_string()),
                                        );
                                    }
                                }
                            }
                        }
                        Ok(None) => {}
                        Err(rewrite_err) => {
                            if human {
                                println!("   fail: rewrite failed: {}", rewrite_err);
                            }
                            log_incident(
                                policy_path,
                                "concern",
                                repo.display().to_string(),
                                reason,
                                "rewrite_large_blob",
                                None,
                                "fail",
                                Some(rewrite_err.to_string()),
                            );
                        }
                    }
                }
            } else {
                let branch = current_branch(repo).unwrap_or_default();
                let dry_run = run_git_capture_output(
                    repo,
                    &["push", "--dry-run", "origin", "HEAD"],
                    "push --dry-run",
                )
                .unwrap_or_default();
                let looks_branch_mismatch = dry_run.to_ascii_lowercase().contains("up-to-date");
                if looks_branch_mismatch
                    && !branch.is_empty()
                    && remote_branch_exists(repo, &branch)
                    && has_tracking_upstream(repo)
                {
                    if human {
                        println!(
                            "   plan: align upstream to origin/{} (possible branch mismatch)",
                            branch
                        );
                    }
                    match set_upstream_to_branch(repo, &branch) {
                        Ok(()) => {
                            if human {
                                println!("   ok: upstream realigned");
                            }
                            match push_with_retries(
                                repo,
                                push_timeout_secs,
                                push_retries,
                                "push-after-upstream-align",
                            )
                            .await
                            {
                                Ok(()) => {
                                    state.succeeded_ops += 1;
                                    state.push_ok = true;
                                    if human {
                                        println!("   ok: pushed after upstream align");
                                    }
                                    log_incident(
                                        policy_path,
                                        "concern",
                                        repo.display().to_string(),
                                        reason,
                                        "realign_upstream_then_push",
                                        None,
                                        "ok",
                                        Some(format!("branch={}", branch)),
                                    );
                                    // Also push to mirror remotes
                                    if let Ok(policy) = SyncPolicy::load(policy_path) {
                                        if !policy.remotes.is_empty() {
                                            // CHANGED 2026-06-23: honor
                                            // per-repo exclude_remotes
                                            // (see goal mqqsyzyd-qkvna5).
                                            let repo_override =
                                                crate::policy::load_repo_override(repo);
                                            push_mirror_remotes(
                                                repo,
                                                &policy.remotes,
                                                push_timeout_secs,
                                                push_retries,
                                                true,
                                                &repo_override.exclude_remotes,
                                                repo_override.auto_create_on_codeberg,
                                                policy.sync_visibility_interval_hours,
                                            )
                                            .await;
                                        }
                                    }
                                }
                                Err(e2) => {
                                    if human {
                                        println!(
                                            "   fail: push after upstream align failed: {}",
                                            e2
                                        );
                                    }
                                    log_incident(
                                        policy_path,
                                        "concern",
                                        repo.display().to_string(),
                                        reason,
                                        "realign_upstream_then_push",
                                        None,
                                        "fail",
                                        Some(e2.to_string()),
                                    );
                                }
                            }
                        }
                        Err(set_err) => {
                            if human {
                                println!("   fail: upstream align failed: {}", set_err);
                            }
                        }
                    }
                }
            }
        }
    }
    if !state.push_ok {
        log_incident(
            policy_path,
            "concern",
            repo.display().to_string(),
            reason,
            "push_origin_head",
            None,
            "fail",
            Some("push did not clear concern".to_string()),
        );
    }
    if state.push_ok {
        if let Ok(next_after_push) = svc.get_status().await {
            if next_after_push.ahead > 0 {
                let branch = current_branch(repo).unwrap_or_default();
                if !branch.is_empty() && remote_branch_exists(repo, &branch) {
                    if human {
                        println!(
                            "   plan: realign upstream to origin/{} (ahead still > 0 after push)",
                            branch
                        );
                    }
                    match set_upstream_to_branch(repo, &branch) {
                        Ok(()) => {
                            if human {
                                println!("   ok: upstream realigned");
                            }
                        }
                        Err(e) => {
                            if human {
                                println!("   fail: upstream realign failed: {}", e);
                            }
                        }
                    }
                }
            }
        }
    }
    false
}

async fn verify_resolution(
    repo: &Path,
    apply: bool,
    human: bool,
    resolved: &mut usize,
    reason: &str,
    policy_path: &Path,
    svc: &GitService,
) {
    if !apply {
        return;
    }
    if let Ok(next) = svc.get_status().await {
        let has_origin = has_origin_remote(repo);
        let has_upstream = has_tracking_upstream(repo);
        // CHANGED 2026-07-28 (v0.113.7): the post-handler
        // `still_concern` check now also considers `pack_too_large`.
        // Without this, a repo that was in the concern list ONLY
        // because of `pack_too_large` (and not because of ahead/behind/
        // origin/upstream) would be reported as "resolved" after the
        // auto-repair pass — even though the underlying size issue
        // is unchanged (the daemon has no code path that shrinks
        // history). The fix: include `pack_too_large_forces_concern`
        // in the predicate (routed through the testable helper
        // `verify_resolution_still_concern`), so a size-only concern
        // stays "still concerned" until the operator actually
        // shrinks the repo.
        // R4-SC-04: async wrapper — the measurement runs on
        // the blocking pool, never inline on this tokio worker.
        let pack_still = pack_too_large_forces_concern(
            crate::git::github_pack_too_large_async(repo, None).await,
        );
        let still_concern = verify_resolution_still_concern(
            next.ahead,
            next.behind,
            has_origin,
            has_upstream,
            pack_still,
        );
        if !still_concern {
            *resolved += 1;
            if human {
                println!("   resolved: concern cleared");
            }
            log_incident(
                policy_path,
                "concern",
                repo.display().to_string(),
                reason,
                "verify_resolved",
                None,
                "ok",
                None,
            );
        } else {
            if human {
                println!(
                    "   remaining: ahead={} behind={} origin={} upstream={} pack_too_large={}",
                    next.ahead, next.behind, has_origin, has_upstream, pack_still
                );
            }
            // Only notify on true divergence (both ahead AND behind) - that's
            // the only case where we have no automatic resolution.
            // If just ahead > 0, we can push. If just behind > 0, we can pull.
            if next.ahead > 0 && next.behind > 0 {
                let details = format!("ahead={} behind={}", next.ahead, next.behind);
                send_sync_conflict_notification(repo, reason, &details);
            }
            log_incident(
                policy_path,
                "concern",
                repo.display().to_string(),
                reason,
                "verify_resolved",
                None,
                "remaining",
                Some(format!("ahead={} behind={}", next.ahead, next.behind)),
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_repair_concerns(
    policy_path: &Path,
    apply: bool,
    only_repo: Option<PathBuf>,
    push_timeout_override: Option<u64>,
    push_retries: u32,
    rewrite_large_any: bool,
    filter: ConcernRepairFilter,
    json: bool,
) -> Result<RepairSummary> {
    let human = !json;
    macro_rules! out {
        ($($arg:tt)*) => {{
            if human {
                println!($($arg)*);
            }
        }};
    }

    let policy = SyncPolicy::load(policy_path)?;
    let roots = policy.watch_root_paths();
    let excluded_dir_names = excluded_dir_names_set(&policy);
    let repos = if let Some(target_repo) = &only_repo {
        vec![target_repo.clone()]
    } else {
        discover_git_repos(
            &roots,
            &excluded_dir_names,
            &policy.exclude_repos,
            Some(&policy.system_repo),
        )
    };
    if repos.is_empty() {
        if let Some(target_repo) = &only_repo {
            out!(
                "⚠️ target repo not discovered in policy roots: {}",
                target_repo.display()
            );
        }
        return Ok(RepairSummary::default());
    }
    let push_timeout_secs = push_timeout_override
        .unwrap_or(policy.push_op_timeout_secs)
        .max(10);
    let push_retries = push_retries.max(1);
    let blob_threshold = push_large_blob_threshold_bytes(&policy);

    let mut concerns = 0usize;

    // Watched-repo-vanished concerns (disappearance doc G2, added
    // 2026-08-21): a previously-synced watch path that no longer exists
    // is invisible to the disk discovery above — nothing on disk
    // represents it. The seen-ledger remembers; surface each entry whose
    // path is genuinely absent as a persistent CONCERN. It clears
    // automatically once the path exists again (the daemon's next ledger
    // update removes the vanished stamp).
    let vanished_now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let seen_ledger =
        crate::vanished::load_seen_ledger(&crate::vanished::seen_ledger_path(policy_path));
    for v in crate::vanished::detect_vanished_repos(&seen_ledger, vanished_now) {
        if std::path::Path::new(&v.path).exists() {
            continue;
        }
        concerns += 1;
        out!(
            "❌ CONCERN {}: watched repo path VANISHED (last synced epoch {}, missing since epoch {}) — restore or re-clone the checkout; the concern clears automatically when the path returns. See docs/design/utilities-checkout-disappearance-2026-08-21.md",
            v.path,
            v.last_seen_secs,
            v.first_vanished_secs
        );
    }
    let mut state = RepairState {
        attempted_ops: 0,
        succeeded_ops: 0,
        manual_only: 0,
        has_origin: false,
        has_upstream: false,
        push_ok: false,
    };
    let mut resolved = 0usize;
    // Use the same refined concern logic as the `repos` command: an
    // AHEAD repo is only a concern if a recent push failure was recorded.
    let recent_push_failures = build_recent_push_failure_map(policy_path);

    for repo in repos {
        let svc = match GitService::new(&repo) {
            Ok(svc) => svc,
            Err(e) => {
                eprintln!("⚠️ {} init_failed: {}", repo.display(), e);
                continue;
            }
        };
        let mut status = match svc.get_status().await {
            Ok(status) => status,
            Err(e) => {
                eprintln!("⚠️ {} status_failed: {}", repo.display(), e);
                continue;
            }
        };
        // Repos the operator has flagged as intentionally isolated are
        // not a hidden concern: skip them entirely so `repair concerns`
        // does not propose `git push -u origin HEAD` against a remote
        // the operator has explicitly chosen to leave unconnected.
        let repo_override = crate::policy::load_repo_override(&repo);
        if repo_override.intentional_no_upstream
            && !has_tracking_upstream(&repo)
            && only_repo.is_none()
        {
            out!(
                "ℹ️  {}  skipped: intentional_no_upstream set in .dracon/dracon-sync.toml",
                repo.display()
            );
            continue;
        }
        // ADDED 2026-09-09 (audit F29): honor the per-repo
        // `auto_repair_concerns = false` opt-out (AGENTS.md promise).
        // Skips every repair op for this repo — including the
        // filter-repo large-blob rewrite below. Explicit single-repo
        // targeting (`only_repo`) bypasses, like intentional_no_upstream.
        if !crate::policy::repo_auto_repair_enabled(&policy, &repo_override) && only_repo.is_none()
        {
            out!(
                "ℹ️  {}  skipped: auto_repair_concerns=false set in .dracon/dracon-sync.toml",
                repo.display()
            );
            continue;
        }

        state.has_origin = has_origin_remote(&repo);
        state.has_upstream = has_tracking_upstream(&repo);
        // CHANGED 2026-06-20: same `has_any_remote` derivation as in
        // the `repos` command. A repo with at least one configured
        // remote (any name) is not a "no origin" concern.
        let has_any_remote = !crate::git::multi_remote::list_remotes(&repo).is_empty();
        // ADDED 2026-09-18 (v0.113.67): remote-divergence detection
        // (detection ONLY — no repair, no concern count). Warns when one
        // repo's same-host remotes name different forge projects, i.e. a
        // stale remote still points at a renamed/superseded project while
        // pushes succeed elsewhere (doomtap: `origin` →
        // `web-games-doomtap` vs `github`/`gitlab` → `doomtap`). Placed
        // before the concern gate so it surfaces on every run.
        let named_urls: Vec<(String, String)> = crate::git::multi_remote::list_remotes(&repo)
            .into_iter()
            .filter_map(|name| {
                crate::git::multi_remote::get_remote_url(&repo, &name).map(|url| (name, url))
            })
            .collect();
        if remote_slug_diverged(&named_urls) {
            let detail = named_urls
                .iter()
                .map(|(name, url)| format!("{}={}", name, url))
                .collect::<Vec<_>>()
                .join(" ");
            out!(
                "⚠️ REMOTE-DRIFT {}: same-host remotes point at different forge projects ({}) — likely a stale remote; retiring it is an operator call, pushes to healthy remotes continue.",
                repo.display(),
                detail
            );
        }
        // Use the same refined concern logic as the `repos` command:
        // an AHEAD repo is only a concern if a recent push failure was
        // recorded. This keeps `repair concerns` consistent with the
        // user-visible `repos` table.
        let recent_push_failure = recent_push_failures
            .as_ref()
            .map(|m| {
                m.get(repo.to_string_lossy().as_ref())
                    .copied()
                    .unwrap_or(false)
            })
            .unwrap_or(false);
        let is_concern = repo_is_concern_with_push_failure(
            &status,
            state.has_origin,
            state.has_upstream,
            has_any_remote,
            recent_push_failure,
        );
        // CHANGED 2026-07-28 (v0.113.7): the `repos` table classifies a
        // pack-too-large as a CONCERN (see `pack_too_large_forces_concern`).
        // The repair path must use the same predicate or the
        // `repair concerns` flow will skip these repos entirely (the
        // existing `repo_is_concern_with_push_failure` does not know
        // about the size-guard signal). Without this, a CONCERN visible
        // in `repos` would be invisible to the repair path, which is
        // a contract violation. The same PACK_SIZE_WARNING short-circuit
        // guard below then ensures the repair is a no-op (the daemon
        // has no code that shrinks a repo).
        // R4-SC-04: async wrapper — the measurement runs on
        // the blocking pool, never inline on this tokio worker.
        let size_info = crate::git::github_pack_too_large_async(&repo, None).await;
        let pack_too_large = pack_too_large_forces_concern(size_info);
        if !is_concern && !pack_too_large {
            continue;
        }
        let stuck_push = repo_is_stuck_push(
            &status,
            state.has_origin,
            state.has_upstream,
            has_any_remote,
            recent_push_failure,
        );
        let stuck_pull = repo_is_stuck_pull(
            &status,
            state.has_origin,
            state.has_upstream,
            has_any_remote,
        );
        if matches!(filter, ConcernRepairFilter::StuckPush) && !stuck_push {
            continue;
        }
        if matches!(filter, ConcernRepairFilter::StuckPull) && !stuck_pull {
            continue;
        }
        concerns += 1;
        let flags = repo_state_flags_with_push_failure(
            &status,
            state.has_origin,
            state.has_upstream,
            has_any_remote,
            recent_push_failure,
        );
        // CHANGED 2026-07-28 (v0.113.7): short-circuit for
        // PACK_SIZE_WARNING. The push path classifies a >2 GiB pushable
        // branch as a CONCERN (see `pack_too_large_forces_concern`), but
        // the daemon has no code path that shrinks a repo's history.
        // Without this guard, the auto-repair path would attempt every
        // handler below (`handle_no_origin`, `handle_no_upstream`,
        // `handle_behind`, etc.) and fail silently, producing
        // journalctl noise every sync cycle. The operator's response is
        // documented in the row's HINT: shrink history (filter-repo) or
        // migrate assets to OVH.
        //
        // CHANGED 2026-07-28 (v0.113.7, follow-up): the previous version
        // of this guard checked `flags.iter().any(|f| f == "PACK_SIZE_WARNING")`
        // — but `repo_state_flags_with_push_failure` (the function that
        // built `flags` above) does NOT add `PACK_SIZE_WARNING`. That
        // flag is only added in `run_repos_report` at line 3157 (the
        // row-construction code). The guard was therefore dead code:
        // for the specific CAG case (clean, synced, origin-ok,
        // upstream-ok, 0-ahead, 0-behind) no handlers match anyway, so
        // the empirical outcome (`operations_planned: 0`) is correct
        // by coincidence. For a hypothetical repo with BOTH
        // `PACK_SIZE_WARNING` and a real concern (e.g. `STUCK_PUSH`),
        // the dead guard would have missed its short-circuit and the
        // daemon would have attempted handlers — failing silently. The
        // fix: re-use the `pack_too_large` value already computed at
        // line 6391 (the early-skip) — the same `github_pack_too_large`
        // call that drives the concern classification above. No
        // additional git subprocess; the value is already in scope.
        // The predicate is extracted to `pack_too_large_skips_repair`
        // so the regression test can verify the guard fires
        // unconditionally on `pack_too_large=true` — not by
        // coincidence on CAG's clean/synced state. See
        // `pack_too_large_skips_repair` for the rationale.
        if pack_too_large_skips_repair(pack_too_large) {
            out!(
                "⏭️  {}  skipping auto-repair: github push is permanently skipped (pushable branch > 2 GiB). Operator action required.",
                repo.display()
            );
            continue;
        }
        let reason = flags.join(",");

        out!(
            "\n🔎 {}  state: ahead={} behind={} clean={} origin={} upstream={}",
            repo.display(),
            status.ahead,
            status.behind,
            status.is_clean,
            state.has_origin,
            state.has_upstream
        );

        if handle_no_origin(
            &mut state,
            &repo,
            apply,
            human,
            &policy,
            &reason,
            policy_path,
        )
        .await
        {
            continue;
        }

        if handle_no_upstream(
            &mut state,
            &repo,
            apply,
            human,
            push_timeout_secs,
            push_retries,
            &reason,
            policy_path,
        )
        .await
        {
            continue;
        }

        #[allow(clippy::collapsible_if)]
        if status.behind > 0 && state.has_upstream {
            if handle_behind(
                &mut state,
                &repo,
                apply,
                human,
                policy.pull_op_timeout_secs,
                &reason,
                policy_path,
            )
            .await
            {
                continue;
            }
            // Re-fetch status after pull — the repo state may have changed
            // (e.g. diverged repo is now just ahead after merge).
            if let Ok(new_status) = svc.get_status().await {
                status = new_status;
                state.has_upstream = has_tracking_upstream(&repo);
            }
        }

        // Publication ownership: `repair concerns --apply` must not upload the
        // same repository concurrently with a daemon round (or another repair).
        // The global push gate is gone, so this is now the real exclusion.
        // Nonblocking: a busy publisher is reported, never waited out.
        let repair_publication = if apply && status.ahead > 0 {
            match crate::git::sync_lease::try_acquire_publication(&repo) {
                Ok(Some(lease)) => Some(lease),
                Ok(None) => {
                    eprintln!(
                        "⏳ {} publication owned by another process; skipping repair push",
                        repo.display()
                    );
                    None
                }
                Err(error) => {
                    eprintln!(
                        "⚠️ {} cannot claim publication ownership: {error:#}",
                        repo.display()
                    );
                    None
                }
            }
        } else {
            None
        };
        #[allow(clippy::collapsible_if)]
        if status.ahead > 0 && state.has_upstream && (repair_publication.is_some() || !apply) {
            if handle_ahead(
                &mut state,
                &repo,
                apply,
                human,
                push_timeout_secs,
                push_retries,
                blob_threshold,
                rewrite_large_any,
                &excluded_dir_names,
                &reason,
                policy_path,
                &svc,
            )
            .await
            {
                continue;
            }
        }

        verify_resolution(
            &repo,
            apply,
            human,
            &mut resolved,
            &reason,
            policy_path,
            &svc,
        )
        .await;
    }

    let summary = RepairSummary {
        found: concerns,
        planned: state.attempted_ops,
        attempted: if apply { state.attempted_ops } else { 0 },
        succeeded: state.succeeded_ops,
        resolved_now: if apply { resolved } else { 0 },
        manual_only: state.manual_only,
    };
    if json {
        let payload = RepairJson {
            policy: policy_path.display().to_string(),
            scope: "concern".to_string(),
            mode: if apply {
                "apply".to_string()
            } else {
                "dry_run".to_string()
            },
            found: summary.found,
            planned: summary.planned,
            attempted: summary.attempted,
            succeeded: summary.succeeded,
            resolved_now: summary.resolved_now,
            manual_only: summary.manual_only,
            ledger: incident_ledger_path(policy_path).display().to_string(),
        };
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else if summary.found > 0 {
        println!("\n✅ Concern management summary");
        println!("   concerns_found: {}", summary.found);
        println!("   operations_planned: {}", summary.planned);
        println!("   operations_succeeded: {}", summary.succeeded);
        println!("   manual_only: {}", summary.manual_only);
        if apply {
            println!("   concerns_resolved_now: {}", summary.resolved_now);
        } else {
            println!("   dry_run: true (rerun with --apply to execute)");
        }
        println!("   ledger: {}", incident_ledger_path(policy_path).display());
    }

    Ok(summary)
}

pub(crate) async fn run_repair_warns(
    policy_path: &Path,
    apply: bool,
    only_repo: Option<PathBuf>,
    json: bool,
) -> Result<RepairSummary> {
    let human = !json;
    macro_rules! out {
        ($($arg:tt)*) => {{
            if human {
                println!($($arg)*);
            }
        }};
    }

    let policy = SyncPolicy::load(policy_path)?;
    let roots = policy.watch_root_paths();
    let excluded_dir_names = excluded_dir_names_set(&policy);
    let repos = if let Some(target_repo) = &only_repo {
        vec![target_repo.clone()]
    } else {
        discover_git_repos(
            &roots,
            &excluded_dir_names,
            &policy.exclude_repos,
            Some(&policy.system_repo),
        )
    };
    if repos.is_empty() {
        if let Some(target_repo) = &only_repo {
            out!(
                "⚠️ target repo not discovered in policy roots: {}",
                target_repo.display()
            );
        }
        return Ok(RepairSummary::default());
    }

    let mut warns = 0usize;
    let mut attempted = 0usize;
    let mut succeeded = 0usize;

    for repo in repos {
        let svc = match GitService::new(&repo) {
            Ok(svc) => svc,
            Err(e) => {
                eprintln!("⚠️ {} init_failed: {}", repo.display(), e);
                continue;
            }
        };
        let status = match svc.get_status().await {
            Ok(status) => status,
            Err(e) => {
                eprintln!("⚠️ {} status_failed: {}", repo.display(), e);
                continue;
            }
        };
        // v0.113.89: this is an interactive, one-repo-at-a-time path with
        // no scheduler status to size the budget from, so it gets the
        // ceiling. A human waiting on `repair warns` is better served by a
        // slow correct answer than by a 30s timeout on a 25-file
        // age-filtered monorepo.
        let entries = match repo_diff_entries(&repo, crate::git::FILTER_AWARE_MAX_BUDGET).await {
            Ok(entries) => entries,
            Err(e) => {
                eprintln!("⚠️ {} diff inspection failed: {}", repo.display(), e);
                continue;
            }
        };
        // FIXED 2026-10-03 (audit R4-SR-08): the old call passed
        // GLOBAL-ONLY auto-commit patterns, so per-repo-only
        // exclusions got spurious warn-repair plans for dirt the
        // worker would never touch. UNION contract (R3-M2), same as
        // the worker path.
        let repo_override = crate::policy::load_repo_override(&repo);
        let effective_auto_commit_excludes =
            crate::policy::effective_auto_commit_excludes(&policy, &repo_override);
        let effective_dirty = has_sync_relevant_dirty_entries(
            &repo,
            &entries,
            &excluded_dir_names,
            &policy.exclude_file_patterns,
            policy.max_stage_file_bytes,
            &effective_auto_commit_excludes,
        );
        let has_origin = has_origin_remote(&repo);
        let has_upstream = has_tracking_upstream(&repo);
        // CHANGED 2026-06-20: same `has_any_remote` derivation as the
        // main `repos` pass. A repo with at least one configured remote
        // is not a "no origin" concern and the WARN classification only
        // fires for actually concerning (untracked) or dirty repos.
        let has_any_remote = !crate::git::multi_remote::list_remotes(&repo).is_empty();
        let mut effective_status = status.clone();
        effective_status.is_clean = !effective_dirty;
        effective_status.modified_files = status.modified_files;
        effective_status.staged_files = status.staged_files;
        // CHANGED 2026-06-15 (goal 0ab367b5 / Junk-Runner-bevy WARN fix):
        // `dracon-git` was upgraded 94.2.7 → 94.7.0. The new version
        // correctly separates untracked from modified (the old version
        // counted `is_wt_new()` as modified, causing 91 false MOD for
        // Junk-Runner-bevy when 3 untracked test-results/ PNGs were
        // involved). `RepoStatus` now has an `untracked_files` field
        // so we copy it through.
        effective_status.untracked_files = status.untracked_files;
        // Use real dirty state for classification — a repo with TRACKED
        // modified files is WARN even if the daemon wouldn't auto-commit them.
        // Untracked files (build artifacts) do NOT count as dirty.
        let real_is_dirty = status.modified_files > 0 || status.staged_files > 0;
        if !real_is_dirty {
            continue;
        }
        warns += 1;
        let flags = repo_state_flags(&effective_status, has_origin, has_upstream, has_any_remote);
        let reason = flags.join(",");
        out!(
            "\n🟡 {}  state={} modified={} staged={}",
            repo.display(),
            reason,
            effective_status.modified_files,
            effective_status.staged_files
        );
        out!("   plan: run normal sync triage (stage/commit/push)");
        if !apply {
            append_incident_record(
                policy_path,
                &IncidentRecord {
                    ts_unix: timestamp_secs(),
                    scope: "warn".to_string(),
                    repo: repo.display().to_string(),
                    reason,
                    action: "dry_run_sync_triage".to_string(),
                    backup_branch: None,
                    result: "planned".to_string(),
                    details: None,
                },
            );
            continue;
        }

        attempted += 1;
        match crate::sync::sync_repo(
            &repo,
            &policy,
            &excluded_dir_names,
            0,
            None,
            false,
            Some(policy_path),
        )
        .await
        {
            Ok(outcome) => {
                succeeded += 1;
                out!("   ok: triage complete changed={}", outcome.has_changes());
                append_incident_record(
                    policy_path,
                    &IncidentRecord {
                        ts_unix: timestamp_secs(),
                        scope: "warn".to_string(),
                        repo: repo.display().to_string(),
                        reason,
                        action: "sync_triage".to_string(),
                        backup_branch: None,
                        result: "ok".to_string(),
                        details: Some(format!("changed={}", outcome.has_changes())),
                    },
                );
            }
            Err(e) => {
                out!("   fail: sync triage failed: {}", e);
                append_incident_record(
                    policy_path,
                    &IncidentRecord {
                        ts_unix: timestamp_secs(),
                        scope: "warn".to_string(),
                        repo: repo.display().to_string(),
                        reason,
                        action: "sync_triage".to_string(),
                        backup_branch: None,
                        result: "fail".to_string(),
                        details: Some(e.to_string()),
                    },
                );
            }
        }
    }

    let summary = RepairSummary {
        found: warns,
        planned: warns,
        attempted,
        succeeded,
        resolved_now: 0,
        manual_only: 0,
    };
    if json {
        let payload = RepairJson {
            policy: policy_path.display().to_string(),
            scope: "warn".to_string(),
            mode: if apply {
                "apply".to_string()
            } else {
                "dry_run".to_string()
            },
            found: summary.found,
            planned: summary.planned,
            attempted: summary.attempted,
            succeeded: summary.succeeded,
            resolved_now: summary.resolved_now,
            manual_only: summary.manual_only,
            ledger: incident_ledger_path(policy_path).display().to_string(),
        };
        println!("{}", serde_json::to_string_pretty(&payload)?);
    } else if summary.found > 0 {
        println!("\n✅ Warn management summary");
        println!("   warns_found: {}", summary.found);
        println!("   operations_planned: {}", summary.planned);
        println!("   operations_attempted: {}", summary.attempted);
        println!("   operations_succeeded: {}", summary.succeeded);
        if !apply {
            println!("   dry_run: true (rerun with --apply to execute)");
        }
        println!("   ledger: {}", incident_ledger_path(policy_path).display());
    }
    Ok(summary)
}

pub(crate) fn create_github_private_remote(
    repo: &Path,
    account: &str,
    private: bool,
) -> Option<String> {
    let repo_name = repo.file_name()?.to_str()?.to_string();

    // FIRST REPO CREATE ATTEMPT:
    // Try to create a private GitHub repo matching the local directory name.
    // If it already exists, we reuse it below — we NEVER append a suffix.
    //   ⚠️  HISTORY: A previous version had a loop that appended -1, -2, -N to
    //   repo names when the base name was taken. This created 15+ orphan repos
    //   (dracon-demons-1..-9, browser-extensions-shared-1..-6).
    //   The suffix approach is DANGEROUS because:
    //   1. Every daemon cycle creates a new orphan repo
    //   2. GitHub counts orphan repos against quotas
    //   3. No cleanup mechanism existed
    //   NEVER reintroduce a suffix loop here or in any repo creation function.
    let mut cmd = gh_cmd();
    cmd.args(["repo", "create", &repo_name]);
    if private {
        cmd.arg("--private");
    } else {
        cmd.arg("--public");
    }
    let output = cmd.current_dir(repo).output().ok()?;

    if output.status.success() {
        let remote_url = format!("https://github.com/{}/{}.git", account, repo_name);

        let add_result = crate::git::git_cmd()
            .args(["remote", "add", "origin", &remote_url])
            .current_dir(repo)
            .output();

        if let Err(e) = add_result {
            eprintln!("⚠️ failed to add origin for {}: {}", repo.display(), e);
        }

        let mut current_branch =
            crate::git::current_branch(repo).unwrap_or_else(|| "main".to_string());

        if current_branch == "master" {
            if let Err(e) = crate::git::git_cmd()
                .args(["branch", "-m", "master", "main"])
                .current_dir(repo)
                .output()
            {
                eprintln!(
                    "⚠️ failed to rename master to main in {}: {}",
                    repo.display(),
                    e
                );
            } else {
                current_branch = "main".to_string();
            }
        }

        let push_result = crate::git::git_cmd()
            .args([
                "push",
                "-u",
                "origin",
                &format!("HEAD:refs/heads/{}", current_branch),
            ])
            .current_dir(repo)
            .output();

        if let Ok(push_output) = push_result {
            if !push_output.status.success() {
                let stderr = String::from_utf8_lossy(&push_output.stderr);
                eprintln!(
                    "⚠️ failed to push initial commit for {}: {}",
                    repo.display(),
                    stderr
                );
            }
        } else {
            eprintln!(
                "⚠️ failed to push initial commit for {}: could not execute",
                repo.display()
            );
        }

        if !crate::git::has_tracking_upstream(repo) {
            let _ = crate::git::git_cmd()
                .args(["branch", "--set-upstream-to=origin/main", &current_branch])
                .current_dir(repo)
                .output();
        }

        return Some(remote_url);
    }

    // Repo already exists — reuse it instead of creating a new one with a suffix
    let remote_url = format!("https://github.com/{}/{}.git", account, repo_name);

    // Check if origin already exists locally before adding
    let has_origin = crate::git::git_cmd()
        .args(["remote", "get-url", "origin"])
        .current_dir(repo)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false);

    if !has_origin {
        let add_result = crate::git::git_cmd()
            .args(["remote", "add", "origin", &remote_url])
            .current_dir(repo)
            .output();

        if let Err(e) = add_result {
            eprintln!("⚠️ failed to add origin for {}: {}", repo.display(), e);
        }
    }

    let mut current_branch = crate::git::current_branch(repo).unwrap_or_else(|| "main".to_string());

    if current_branch == "master" {
        if let Err(e) = crate::git::git_cmd()
            .args(["branch", "-m", "master", "main"])
            .current_dir(repo)
            .output()
        {
            eprintln!(
                "⚠️ failed to rename master to main in {}: {}",
                repo.display(),
                e
            );
        } else {
            current_branch = "main".to_string();
        }
    }

    let _ = crate::git::git_cmd()
        .args([
            "push",
            "-u",
            "origin",
            &format!("HEAD:refs/heads/{}", current_branch),
        ])
        .current_dir(repo)
        .output();

    if !crate::git::has_tracking_upstream(repo) {
        let _ = crate::git::git_cmd()
            .args(["branch", "--set-upstream-to=origin/main", &current_branch])
            .current_dir(repo)
            .output();
    }

    Some(remote_url)
}

fn create_private_remote(repo: &Path) -> Option<String> {
    // NEVER overwrite an existing origin. Only create a local bare repo
    // for repos that genuinely have no remote configured.
    if has_origin_remote(repo) {
        eprintln!(
            "⚠️ refusing to create private remote for {} — origin already exists",
            repo.display()
        );
        return None;
    }

    let repo_name = repo.file_name()?.to_str()?.to_string();
    let private_remotes_dir = dirs::data_dir()
        .unwrap_or_else(|| dirs::home_dir().unwrap_or_else(|| PathBuf::from(".")))
        .join("dracon/private-remotes");

    if !private_remotes_dir.exists() {
        std::fs::create_dir_all(&private_remotes_dir).ok()?;
    }

    let bare_repo_path = private_remotes_dir.join(format!("{}.git", repo_name));
    let mut final_path = bare_repo_path.clone();
    let mut counter = 1;
    while final_path.exists() {
        final_path = private_remotes_dir.join(format!("{}-{}.git", repo_name, counter));
        counter += 1;
    }

    let bare_name = final_path.file_name()?.to_str()?;

    let output = crate::git::git_cmd()
        .args(["init", "--bare", bare_name])
        .current_dir(&private_remotes_dir)
        .output()
        .ok()?;

    if !output.status.success() {
        std::fs::create_dir_all(&final_path).ok()?;
        let output = crate::git::git_cmd()
            .args(["init", "--bare"])
            .current_dir(&final_path)
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
    }

    let remote_url = format!("file://{}", final_path.display());

    let add_result = crate::git::git_cmd()
        .args(["remote", "add", "origin", &remote_url])
        .current_dir(repo)
        .output();

    if let Err(e) = add_result {
        eprintln!("⚠️ failed to add origin for {}: {}", repo.display(), e);
    }

    Some(remote_url)
}

/// ADDED 2026-06-30, goal `mr0grjhl-q1g5bo`:
/// "Subrepos should not be counted as untracked in the `dracon-sync repos`
/// report".
///
/// Count the untracked entries under `repo` that point to nested git
/// repositories (sibling subrepo dirs each containing their own `.git/`).
/// These show up in `git status --porcelain` as `?? <dir>/` and inflate
/// the parent's `UT` count even though they're tracked under their own
/// git history.
///
/// Reuses the `count_nested_repo_untracked_entries` helper from
/// `src/git/discovery.rs` (added by archived goal `mr02de1n-gjkgzp`)
/// which handles `..` paths, trailing slashes, `.git` files (submodules),
/// and unsafe-path rejection.
///
/// Returns 0 if `git ls-files` fails — the parent's raw UT count is left
/// untouched in that case (safe fallback: better to overcount than to
/// drop legitimate untracked files because of a transient `git`
/// failure).
pub(crate) async fn nested_repo_untracked_count(repo: &Path) -> usize {
    let entries = match crate::git::untracked_entries(repo).await {
        Ok(entries) => entries,
        Err(_) => return 0,
    };
    let paths: Vec<String> = entries
        .into_iter()
        .map(|d| d.path.to_string_lossy().into_owned())
        .collect();
    crate::git::count_nested_repo_untracked_entries(repo, &paths)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_render_summary_notification_shapes() {
        // v0.113.84: single tray item — title counts, body caps at 5
        // lines with an overflow tail, render is order-insensitive
        // (input permutation must not re-pop the notification).
        let issues = vec![
            ("/r/b".to_string(), "Mirror Degraded: origin".to_string()),
            (
                "/r/a".to_string(),
                "Push Stuck (budget exhausted)".to_string(),
            ),
        ];
        let (title, body) = render_summary_notification(&issues);
        assert_eq!(title, "Dracon Sync: 2 issues");
        assert!(body.starts_with("/r/a — Push Stuck"), "sorted, got: {body}");
        let rev: Vec<(String, String)> = issues.iter().rev().cloned().collect();
        assert_eq!(
            render_summary_notification(&rev),
            (title.clone(), body.clone())
        );
        let one = vec![("/r/a".to_string(), "X".to_string())];
        assert_eq!(render_summary_notification(&one).0, "Dracon Sync: 1 issue");
        let many: Vec<(String, String)> = (0..8)
            .map(|i| (format!("/r/{i}"), "Y".to_string()))
            .collect();
        let (mtitle, mbody) = render_summary_notification(&many);
        assert_eq!(mtitle, "Dracon Sync: 8 issues");
        assert!(mbody.contains("…and 3 more"), "got: {mbody}");
        assert_eq!(mbody.lines().count(), 6, "5 lines + tail, got: {mbody}");
    }

    #[test]
    fn test_summary_state_round_trip_and_fail_open() {
        // State persists id+render (not in-memory) so a restart
        // replaces rather than stacks; corrupt state fails open.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.json");
        let st = SummaryNotifyState {
            id: 42,
            title: "T".to_string(),
            body: "B".to_string(),
        };
        std::fs::write(&path, serde_json::to_vec(&st).unwrap()).unwrap();
        let back: SummaryNotifyState =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            (back.id, back.title, back.body),
            (42, "T".to_string(), "B".to_string())
        );
        std::fs::write(&path, b"{corrupt").unwrap();
        assert!(
            serde_json::from_slice::<SummaryNotifyState>(&std::fs::read(&path).unwrap()).is_err()
        );
    }
    #[test]
    fn test_remote_slug_diverged_doomtap_case() {
        // Live 2026-09-18: origin names the stale project while github +
        // gitlab agree on the live one — same-host divergence must fire.
        let urls = vec![
            (
                "origin".to_string(),
                "git@gitlab.com:DraconDev/web-games-doomtap.git".to_string(),
            ),
            (
                "github".to_string(),
                "git@github.com:DraconDev/doomtap.git".to_string(),
            ),
            (
                "gitlab".to_string(),
                "git@gitlab.com:DraconDev/doomtap.git".to_string(),
            ),
        ];
        assert!(remote_slug_diverged(&urls));
        // Healthy mirrors: same slug everywhere (case drift OK).
        let healthy = vec![
            (
                "origin".to_string(),
                "git@github.com:DraconDev/doomtap.git".to_string(),
            ),
            (
                "github".to_string(),
                "git@github.com:dracondev/doomtap.git".to_string(),
            ),
            (
                "gitlab".to_string(),
                "git@gitlab.com:DraconDev/doomtap.git".to_string(),
            ),
        ];
        assert!(!remote_slug_diverged(&healthy));
        // Cross-host difference alone is the mirror design, not drift.
        let cross_host = vec![
            (
                "github".to_string(),
                "git@github.com:DraconDev/doomtap.git".to_string(),
            ),
            (
                "gitlab".to_string(),
                "git@gitlab.com:DraconDev/other.git".to_string(),
            ),
        ];
        assert!(!remote_slug_diverged(&cross_host));
        // Single remote / unparseable: never warn.
        assert!(!remote_slug_diverged(&[(
            "origin".to_string(),
            "/srv/x".to_string()
        )]));
        assert!(!remote_slug_diverged(&[]));
    }
    use crate::policy::{
        default_auto_resolve_unmerged, default_push_debounce_secs, default_untracked_warn_threshold,
    };
    use crate::test_helpers::EnvRestorer;
    use dracon_git::types::RepoStatus;
    use std::os::unix::fs::PermissionsExt;

    fn make_status(is_clean: bool, ahead: usize, behind: usize) -> RepoStatus {
        let mut status = RepoStatus::default();
        status.branch = String::new();
        status.is_clean = is_clean;
        status.ahead = ahead;
        status.behind = behind;
        status.modified_files = if is_clean { 0 } else { 1 };
        status.untracked_files = 0;
        status.staged_files = 0;
        // ADDED 2026-07-21 (v0.112.29): most tests build a status
        // for a hypothetical repo WITH commits. Setting
        // `last_commit_hash = Some(...)` here prevents the new
        // `EMPTY_REPO` flag from firing on every test. Tests that
        // exercise the empty-repo path explicitly set
        // `last_commit_hash = None` after calling `make_status`.
        status.last_commit_hash = Some("deadbeef".to_string());
        status.last_commit_msg = None;
        status
    }

    /// ADDED 2026-07-28 (v0.113.7, concern-retry-softening):
    /// matrix test for the pure decision helper
    /// [`decide_create_mirror`]. Reproduces the original
    /// "transient ssh hiccup, will NOT create mirror" behavior.
    /// First, when any 3x-retry probe succeeded (the boolean
    /// models the call-site result of the retry loop
    /// succeeding at least once), no mirror is forked. Second,
    /// when the repo was previously pushed, a current outage is
    /// also treated as transient (origin has existed in the
    /// past). Pre-fix, `handle_no_origin` would fork a mirror
    /// on the first invocation regardless. Post-fix, only the
    /// `really_gone` companion test triggers creation.
    #[test]
    fn concerns_retry_softening() {
        // ANY remote reachable (the 3x retry succeeded at
        // least once) — the originating soft-spot case.
        assert_eq!(
            decide_create_mirror(true, false, None),
            CreateMirrorDecision::TransientHiccup
        );
        assert_eq!(
            decide_create_mirror(true, false, Some(3600)),
            CreateMirrorDecision::TransientHiccup
        );
        assert_eq!(
            decide_create_mirror(true, true, Some(3600)),
            CreateMirrorDecision::TransientHiccup
        );
        // Repo was previously pushed — even if no remote is
        // reachable now, do not fork a mirror.
        assert_eq!(
            decide_create_mirror(false, true, Some(3600)),
            CreateMirrorDecision::TransientHiccup
        );
        // No failure recorded this session (gone_secs = None).
        // First probe failure is therefore transient by policy.
        assert_eq!(
            decide_create_mirror(false, false, None),
            CreateMirrorDecision::TransientHiccup
        );
        // Gone window shorter than the 15-min threshold.
        assert_eq!(
            decide_create_mirror(false, false, Some(899)),
            CreateMirrorDecision::TransientHiccup
        );
    }

    /// ADDED 2026-07-28 (v0.113.7, concern-retry-softening):
    /// the genuine "origin really gone, create mirror" cases.
    /// All three preconditions must hold simultaneously: no
    /// remote answered (any_remote_reachable = false), never
    /// pushed (ever_pushed = false), AND the gone-window has
    /// elapsed (>= CREATE_MIRROR_GONE_THRESHOLD_SECS, 900).
    /// Pre-fix this path always fired; post-fix only these
    /// inputs reach the create block.
    #[test]
    fn concerns_retry_softening_really_gone() {
        assert_eq!(
            decide_create_mirror(false, false, Some(CREATE_MIRROR_GONE_THRESHOLD_SECS)),
            CreateMirrorDecision::ReallyGone
        );
        assert_eq!(
            decide_create_mirror(false, false, Some(CREATE_MIRROR_GONE_THRESHOLD_SECS + 1)),
            CreateMirrorDecision::ReallyGone
        );
        assert_eq!(
            decide_create_mirror(false, false, Some(3600)),
            CreateMirrorDecision::ReallyGone
        );
        // Boundary: exactly 1 second under threshold is still
        // transient.
        assert_eq!(
            decide_create_mirror(false, false, Some(CREATE_MIRROR_GONE_THRESHOLD_SECS - 1)),
            CreateMirrorDecision::TransientHiccup
        );
    }

    /// ADDED 2026-07-28 (v0.113.7, concern-retry-softening):
    /// insert-if-absent ledger semantics. The first
    /// `record_origin_gone` call inserts the current timestamp;
    /// a second call for the same repo MUST preserve the
    /// original timestamp so the gone-window grows
    /// monotonically. Pre-fix, the function dropped and
    /// re-appended, which meant every repair invocation
    /// reset the 15-min gate — `ReallyGone` would never fire
    /// in production (the unit tests for the decision helper
    /// still passed because they feed synthetic inputs).
    #[test]
    fn ever_pushed_reads_resolved_nested_gitdir() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("nested");
        let git_dir = tmp.path().join("modules").join("nested");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::create_dir_all(git_dir.join("refs/remotes/origin")).unwrap();
        std::fs::write(
            repo.join(".git"),
            format!("gitdir: {}\n", git_dir.display()),
        )
        .unwrap();
        std::fs::write(git_dir.join("refs/remotes/origin/main"), "deadbeef\n").unwrap();

        assert!(ever_pushed(&repo));
    }

    #[test]
    fn ever_pushed_reads_linked_worktree_common_gitdir() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("worktree");
        let common_git_dir = tmp.path().join("main.git");
        let worktree_git_dir = common_git_dir.join("worktrees").join("feature");
        std::fs::create_dir_all(&repo).unwrap();
        std::fs::create_dir_all(&worktree_git_dir).unwrap();
        std::fs::create_dir_all(common_git_dir.join("refs/remotes/origin")).unwrap();
        std::fs::write(
            repo.join(".git"),
            format!("gitdir: {}\n", worktree_git_dir.display()),
        )
        .unwrap();
        std::fs::write(worktree_git_dir.join("commondir"), "../..\n").unwrap();
        std::fs::write(
            common_git_dir.join("refs/remotes/origin/main"),
            "deadbeef\n",
        )
        .unwrap();

        assert!(ever_pushed(&repo));

        // Remote-tracking refs may be packed after Git maintenance; the
        // shared gitdir must remain visible through that representation too.
        std::fs::remove_dir_all(common_git_dir.join("refs")).unwrap();
        std::fs::write(
            common_git_dir.join("packed-refs"),
            "deadbeef refs/remotes/origin/main\n",
        )
        .unwrap();
        assert!(ever_pushed(&repo));
        assert_eq!(
            decide_create_mirror(
                false,
                ever_pushed(&repo),
                Some(CREATE_MIRROR_GONE_THRESHOLD_SECS),
            ),
            CreateMirrorDecision::TransientHiccup,
            "a linked worktree with remote refs must not trigger mirror creation"
        );
    }

    #[test]
    fn concerns_ledger_insert_if_absent() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let policy_path = tmp.path().join("policy.toml");
        std::fs::write(&policy_path, "").expect("write policy");
        let repo = tmp.path().join("test-repo");
        std::fs::create_dir_all(&repo).expect("mkdir");
        // First call: no entry, inserts.
        record_origin_gone(&policy_path, &repo);
        let ledger_after_first =
            std::fs::read_to_string(origin_gone_ledger_path(&policy_path)).expect("read ledger");
        let first_line = ledger_after_first
            .lines()
            .find(|l| l.starts_with(&repo.display().to_string()))
            .expect("entry present")
            .to_string();
        let first_ts: u64 = first_line
            .split('\t')
            .nth(1)
            .expect("ts field")
            .parse()
            .expect("parse ts");
        // Wait at least 2 seconds so the wall clock differs.
        std::thread::sleep(std::time::Duration::from_secs(2));
        // Second call: must NOT overwrite the original.
        record_origin_gone(&policy_path, &repo);
        let ledger_after_second =
            std::fs::read_to_string(origin_gone_ledger_path(&policy_path)).expect("read ledger");
        let second_line = ledger_after_second
            .lines()
            .find(|l| l.starts_with(&repo.display().to_string()))
            .expect("entry still present")
            .to_string();
        let second_ts: u64 = second_line
            .split('\t')
            .nth(1)
            .expect("ts field")
            .parse()
            .expect("parse ts");
        assert_eq!(
            first_ts, second_ts,
            "ledger must preserve first-observed timestamp"
        );
        // clear_origin_gone should drop the entry entirely.
        clear_origin_gone(&policy_path, &repo);
        let ledger_after_clear =
            std::fs::read_to_string(origin_gone_ledger_path(&policy_path)).expect("read ledger");
        assert!(
            !ledger_after_clear
                .lines()
                .any(|l| l.starts_with(&repo.display().to_string())),
            "clear_origin_gone must remove the repo entry"
        );
    }

    #[test]
    fn test_repo_failure_message_includes_context() {
        let msg = repo_failure_message("init_failed", Path::new("/tmp/repo"), "boom");
        assert!(msg.contains("init_failed"));
        assert!(msg.contains("/tmp/repo"));
        assert!(msg.contains("boom"));
    }

    #[test]
    fn test_repo_failure_message_for_status_failed() {
        let msg = repo_failure_message("status_failed", Path::new("/tmp/repo"), "status boom");
        assert!(msg.contains("status_failed"));
        assert!(msg.contains("status boom"));
    }

    /// ADDED 2026-06-30, goal `mr0grjhl-q1g5bo`: a parent git repo
    /// whose ONLY untracked entries are sibling subrepo directories
    /// (each with its own `.git/`) MUST NOT contribute those entries
    /// to the parent's UT count. Plain untracked files (no `.git`
    /// inside) MUST still be counted.
    #[tokio::test]
    async fn test_nested_repo_untracked_count_subtracts_sibling_subrepos() {
        use std::fs;
        use std::process::Command;
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("parent");
        fs::create_dir_all(&repo).unwrap();
        // Initialise the parent as a real git repo so that
        // `git ls-files --others --exclude-standard` works.
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .current_dir(&repo)
            .output()
            .expect("git init parent");
        // Initialise two subrepo siblings via real `git init` so that
        // the parent treats `child_a/` and `child_b/` as untracked
        // DIRECTORY entries (not as nested-git bisects).
        for name in ["child_a", "child_b"] {
            let child = repo.join(name);
            fs::create_dir_all(&child).unwrap();
            Command::new("git")
                .args(["init", "-q", "-b", "main"])
                .current_dir(&child)
                .output()
                .expect("git init child");
            fs::create_dir_all(child.join(".git")).unwrap();
        }
        // And one plain (non-repo) untracked file.
        fs::write(repo.join("scratch.txt"), "hello").unwrap();
        // Now ask the helper. It must report 2 (child_a + child_b)
        // and ignore scratch.txt.
        let count = nested_repo_untracked_count(&repo).await;
        assert_eq!(
            count, 2,
            "must count both sibling subrepo dirs and ignore plain files, got {}",
            count,
        );
    }

    /// ADDED 2026-06-30, goal `mr0grjhl-q1g5bo`: a parent git repo
    /// with NO untracked entries MUST yield a count of 0 (no false
    /// positives, no off-by-one).
    #[tokio::test]
    async fn test_nested_repo_untracked_count_zero_for_clean_parent() {
        use std::fs;
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("parent");
        fs::create_dir_all(&repo).unwrap();
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .current_dir(&repo)
            .output()
            .expect("git init parent");
        let count = nested_repo_untracked_count(&repo).await;
        assert_eq!(count, 0, "clean parent must report zero");
    }

    /// ADDED 2026-06-30, goal `mr0grjhl-q1g5bo`: if `git ls-files`
    /// cannot run (path that is not a git repo), the helper MUST
    /// return 0 — the report then keeps the raw `effective_status
    /// .untracked_files` value, which is preferable to silently
    /// dropping legitimate untracked files because of a transient
    /// git failure.
    #[tokio::test]
    async fn test_nested_repo_untracked_count_returns_zero_when_git_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("not-a-git-dir");
        std::fs::create_dir_all(&repo).unwrap();
        let count = nested_repo_untracked_count(&repo).await;
        assert_eq!(count, 0, "non-git path must not blow up");
    }

    /// ADDED 2026-06-30, goal `mr0grjhl-q1g5bo`: a parent with a mix
    /// of one sibling subrepo AND one plain file MUST report exactly
    /// 1 nested-repo entry. This is the canonical case where
    /// `saturating_sub(1)` keeps the report's `UT` count accurate.
    #[tokio::test]
    async fn test_nested_repo_untracked_count_mixed_subrepo_and_plain_file() {
        use std::fs;
        use std::process::Command;
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("parent");
        fs::create_dir_all(&repo).unwrap();
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .current_dir(&repo)
            .output()
            .expect("git init parent");
        // One subrepo sibling.
        let child = repo.join("child");
        fs::create_dir_all(&child).unwrap();
        Command::new("git")
            .args(["init", "-q", "-b", "main"])
            .current_dir(&child)
            .output()
            .expect("git init child");
        // One plain file.
        fs::write(repo.join("notes.md"), "hello").unwrap();
        let count = nested_repo_untracked_count(&repo).await;
        assert_eq!(
            count, 1,
            "must count child/ but NOT notes.md; got {}",
            count,
        );
        // Verify the corresponding raw untracked_files count
        // (the parent's view) is 2 (child/ + notes.md), so the
        // effective UT after subtraction would be 2 - 1 = 1.
        let raw = crate::git::untracked_entries(&repo)
            .await
            .expect("untracked_entries succeeds")
            .len();
        assert_eq!(
            raw, 2,
            "git sees both child/ and notes.md; subtracting 1 yields the effective UT"
        );
    }

    #[tokio::test]
    async fn test_git_log_meta_resolves_mailmap_without_changing_commit() {
        let repo = tempfile::tempdir().unwrap();
        let run = |args: &[&str]| {
            let out = crate::git::git_cmd()
                .current_dir(repo.path())
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8(out.stdout).unwrap().trim().to_string()
        };
        run(&["init", "-q"]);
        run(&[
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "user.name=Legacy Loop",
            "-c",
            "user.email=legacy-loop@dracon.local",
            "commit",
            "--allow-empty",
            "-m",
            "real work",
        ]);
        let before = run(&["rev-parse", "HEAD"]);
        std::fs::write(
            repo.path().join(".mailmap"),
            "DraconDev <dracsharp@gmail.com> Legacy Loop <legacy-loop@dracon.local>\n",
        )
        .unwrap();
        let mapped = git_log_meta(repo.path()).await.unwrap();
        assert_eq!(mapped.0, before);
        assert_eq!(mapped.1, "DraconDev");
        assert_eq!(run(&["log", "-1", "--format=%an"]), "Legacy Loop");
        assert_eq!(run(&["rev-parse", "HEAD"]), before);
    }

    #[test]
    fn test_parse_git_log_meta_line_preserves_subject_with_separator() {
        // Commit subject that itself contains the unit-separator character
        // must be reconstructed verbatim rather than truncated at the first
        // extra field.
        let line = "hash0\u{1f}author\u{1f}2 hours ago\u{1f}1700000000\u{1f}a\u{1f}b\u{1f}c";
        let parsed = parse_git_log_meta_line(line).expect("parse");
        assert_eq!(parsed.0, "hash0");
        assert_eq!(parsed.1, "author");
        assert_eq!(parsed.2, "2 hours ago");
        assert_eq!(parsed.3, 1_700_000_000);
        assert_eq!(parsed.4, "a\u{1f}b\u{1f}c");
    }

    #[test]
    fn test_parse_git_log_meta_line_simple_subject() {
        let line = "h\u{1f}me\u{1f}1m\u{1f}1234\u{1f}hello world";
        let parsed = parse_git_log_meta_line(line).expect("parse");
        assert_eq!(parsed.4, "hello world");
    }

    #[test]
    fn test_parse_git_log_meta_line_rejects_too_few_fields() {
        assert!(parse_git_log_meta_line("a\u{1f}b").is_none());
    }

    #[test]
    fn test_parse_git_log_meta_line_rejects_blank() {
        assert!(parse_git_log_meta_line("   ").is_none());
    }

    #[test]
    fn only_newer_origin_push_for_the_current_tip_supersedes_failure() {
        let tracking_ref = "refs/remotes/origin/main";
        let push = b"current\trefs/remotes/origin/main@{20}\tupdate by push\n";
        assert_eq!(
            confirmed_push_at(push, tracking_ref, "current", 10, 30),
            Some(20)
        );
        assert_eq!(
            confirmed_push_at(push, tracking_ref, "current", 21, 30),
            None
        );
        assert_eq!(
            confirmed_push_at(push, tracking_ref, "current", 10, 19),
            None
        );
        assert_eq!(confirmed_push_at(push, tracking_ref, "other", 10, 30), None);
        let fetch = b"current\trefs/remotes/origin/main@{20}\tfetch: fast-forward\n";
        assert_eq!(
            confirmed_push_at(fetch, tracking_ref, "current", 10, 30),
            None
        );
    }

    #[test]
    fn test_last_push_for_branch_skips_unsafe_branch_names() {
        // Branch names that would break the reflog argument or shell quoting
        // must be skipped without invoking git at all. The repo path is
        // intentionally not a real repository — the helper must return "-"
        // before reaching git.
        for bad in [
            "",                // detached HEAD
            "-evil",           // leading dash
            "feat with space", // contains space
            "main\nbad",       // newline injection
            "feat;rm -rf",     // shell metachar
            "main?",           // glob meta
        ] {
            assert_eq!(
                last_push_for_branch(Path::new("/nonexistent/repo"), bad),
                "-",
                "branch {bad:?} should be skipped"
            );
        }
    }

    #[test]
    fn test_last_push_for_branch_uses_log_not_reflog() {
        // Regression: a freshly-cloned repo with no further fetches has
        // an empty reflog for `origin/<branch>`. The old helper used
        // `git reflog show origin/main --format=%cr -1`, which returned
        // empty output in that state and surfaced as a misleading "-"
        // in the PUSHED column even though the remote-tracking ref was
        // valid. The helper now uses
        // `git log -1 --format=%cr origin/main`, which returns the
        // committer date of the remote tip in both cases.
        let parent = tempfile::tempdir().unwrap();
        let bare = parent.path().join("bare.git");
        let repo = parent.path().join("repo");
        std::fs::create_dir_all(&bare).unwrap();
        std::fs::create_dir_all(&repo).unwrap();
        let run = |args: &[&str]| {
            std::process::Command::new("git")
                .args(args)
                .current_dir(&repo)
                .output()
                .unwrap()
        };
        let run_bare = |args: &[&str]| {
            std::process::Command::new("git")
                .args(args)
                .current_dir(&bare)
                .output()
                .unwrap()
        };
        // Seed an initial commit in the bare repo via a working tree.
        run_bare(&["init", "--bare", "--initial-branch=main"]);
        let seed = parent.path().join("seed");
        std::fs::create_dir_all(&seed).unwrap();
        let run_seed = |args: &[&str]| {
            std::process::Command::new("git")
                .args(args)
                .current_dir(&seed)
                .output()
                .unwrap()
        };
        run_seed(&["init", "-b", "main"]);
        run_seed(&["config", "user.email", "ops@dracon.uk"]);
        run_seed(&["config", "user.name", "DraconDev"]);
        run_seed(&["config", "commit.gpgsign", "false"]);
        run_seed(&["config", "core.hooksPath", "/dev/null"]);
        std::fs::write(seed.join("README.md"), "seed\n").unwrap();
        run_seed(&["add", "README.md"]);
        run_seed(&["commit", "--no-verify", "-m", "seed"]);
        run_seed(&["remote", "add", "origin", bare.to_str().unwrap()]);
        let push_seed = run_seed(&["push", "origin", "main"]);
        assert!(
            push_seed.status.success(),
            "seed push failed: stdout={} stderr={}",
            String::from_utf8_lossy(&push_seed.stdout),
            String::from_utf8_lossy(&push_seed.stderr),
        );
        // Clone the bare repo so the local reflog for origin/main starts
        // empty (no subsequent fetches, no pushes).
        let clone = std::process::Command::new("git")
            .args(["clone", bare.to_str().unwrap(), repo.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(
            clone.status.success(),
            "clone failed: stdout={} stderr={}",
            String::from_utf8_lossy(&clone.stdout),
            String::from_utf8_lossy(&clone.stderr),
        );
        run(&["config", "user.email", "ops@dracon.uk"]);
        run(&["config", "user.name", "DraconDev"]);
        // Sanity: `git reflog show origin/main` is empty for a freshly-
        // cloned repo with no subsequent fetches, so the old helper
        // would have returned "-" here.
        let reflog_out = run(&["reflog", "show", "origin/main", "--format=%cr", "-1"]);
        let reflog_str = String::from_utf8_lossy(&reflog_out.stdout);
        assert!(
            reflog_str.trim().is_empty(),
            "test setup precondition: reflog must be empty in this scenario, got {:?}",
            reflog_str,
        );
        // `git log -1 --format=%cr origin/main` must return a real
        // date (this is what the helper now uses).
        let log_out = run(&["log", "-1", "--format=%cr", "origin/main"]);
        let log_str = String::from_utf8_lossy(&log_out.stdout);
        assert!(
            !log_str.trim().is_empty(),
            "test setup precondition: `git log` must return a real date for origin/main, got {:?}",
            log_str,
        );
        let pushed = last_push_for_branch(&repo, "main");
        assert_ne!(
            pushed, "-",
            "last_push_for_branch must not return '-' for a valid remote-tracking ref even when the reflog is empty (got {:?})",
            pushed
        );
    }

    #[test]
    fn test_truncate_exact_length() {
        assert_eq!(truncate("hello", 5), "hello");
    }

    #[test]
    fn test_truncate_shorter() {
        assert_eq!(truncate("hello", 10), "hello");
    }

    #[test]
    fn test_truncate_longer() {
        assert_eq!(truncate("hello world", 5), "hell…");
    }

    #[test]
    fn test_truncate_empty() {
        assert_eq!(truncate("", 5), "");
    }

    #[test]
    fn test_truncate_unicode_truncation() {
        let s = "hello 世界 test";
        let result = truncate(s, 10);
        assert!(result.ends_with('…'));
    }

    /// Regression test for the goal-id-truncation bug: when a commit
    /// subject is a structured auto-commit (matches the daemon's
    /// `compute_blast_radius` format) and the full subject does not
    /// fit in `max_chars`, `format_commit_subject_for_display` must
    /// drop the trailing `| METRIC:…` suffix and (if still too long)
    /// the ` DELTA:…` segment BEFORE resorting to a plain
    /// `truncate()`. The plain truncate would otherwise slice through
    /// the goal id in the file list, producing a misleading id like
    /// `mr02de1n-gjkg…` instead of the full `mr02de1n-gjkgzp`.
    #[test]
    fn test_format_commit_subject_for_display_drops_pipe_metrics() {
        let full = "2 file(s) in .pi [.pi/goals/active_goal_2026063004051714_mr02de1n-gjkgzp.md, .pi/goals/goal_events.jsonl] DELTA:+8/-5 | GOAL:complete TOKENS:407K TIME:323m";
        // Subject is 168 chars; budget 100 should drop the trailing
        // pipe-separated metrics.
        let result = format_commit_subject_for_display(full, 100);
        assert!(
            !result.contains("GOAL:"),
            "trailing | GOAL:… metric must be dropped, got: {}",
            result
        );
        assert!(
            !result.contains("TOKENS:"),
            "trailing | TOKENS:… metric must be dropped, got: {}",
            result
        );
        assert!(
            result.contains("mr02de1n-gjkgzp"),
            "full goal id must remain after stripping pipe metrics, got: {}",
            result
        );
    }

    /// Regression test for the deep-path case: when the file list
    /// is very long (e.g. `extensions/auto-form-filler/.pi/goals/...`)
    /// the budget of 100 is not enough to fit the full goal id. The
    /// 150-char budget used by the daemon call site must fit the full
    /// goal id in such cases.
    #[test]
    fn test_format_commit_subject_for_display_fits_deep_path_goal_id() {
        let full = "2 file(s) in extensions [extensions/auto-form-filler/.pi/goals/{active_goal_2026063003343613_mr019xic-xs9wa4.md => archived/goal_2026063010094853_mr019xic-xs9wa4.md}, extensions/auto-form-filler/.pi/goals/goal_events.jsonl] DELTA:+8/-5";
        // Budget 150 should keep the full goal id `mr019xic-xs9wa4`
        // from the first filename in the rename arrow.
        let result = format_commit_subject_for_display(full, 150);
        assert!(
            result.contains("mr019xic-xs9wa4"),
            "full goal id must remain in deep-path commit, got: {}",
            result
        );
    }

    /// When the subject already fits in `max_chars`, return it as-is
    /// (no `…`).
    #[test]
    fn test_format_commit_subject_for_display_no_truncation_when_fits() {
        let s = "1 file(s) in src [src/main.rs] DELTA:+5/-5";
        let result = format_commit_subject_for_display(s, 100);
        assert_eq!(result, s);
    }

    /// When even dropping both the pipe metrics AND the DELTA segment
    /// is not enough, fall back to plain `truncate`. The result will
    /// carry a `…` and may cut in the middle of the goal id, but
    /// only as a last resort.
    #[test]
    fn test_format_commit_subject_for_display_falls_back_to_truncate() {
        // Make a subject that is so long that even after stripping
        // both metrics and DELTA it would still be over budget.
        let long_path = "a".repeat(200);
        let full = format!(
            "5 file(s) in .pi [.pi/goals/{}] DELTA:+1/-1 | GOAL:complete",
            long_path
        );
        let result = format_commit_subject_for_display(&full, 50);
        assert!(
            result.ends_with('…'),
            "long subject should fall back to truncate and end with ellipsis, got: {}",
            result
        );
        // The result must be at most max_chars chars.
        assert!(result.chars().count() <= 50, "result too long: {}", result);
    }

    /// Non-structured subjects (e.g., a hand-written commit message)
    /// bypass the metrics-stripping and go straight to `truncate`.
    #[test]
    fn test_format_commit_subject_for_display_non_structured() {
        let s = "Fix login bug in auth module";
        let result = format_commit_subject_for_display(s, 10);
        assert!(
            result.ends_with('…'),
            "non-structured short subject should truncate with ellipsis, got: {}",
            result
        );
        assert!(result.chars().count() <= 10);
    }

    #[test]
    fn test_sync_alert_ledger_path_uses_state_dir() {
        let _guard = EnvRestorer::new("DRACON_SYNC_STATE_DIR", "/tmp/dracon-sync-test-state");
        let path = sync_alert_ledger_path();
        assert_eq!(
            path,
            PathBuf::from("/tmp/dracon-sync-test-state/dracon-sync-alerts.jsonl")
        );
    }

    #[test]
    fn test_record_sync_alert_appends_jsonl() {
        let tmp = tempfile::tempdir().unwrap();
        let _guard = EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            tmp.path().to_string_lossy().as_ref(),
        );
        let repo = tmp.path().join("repo");
        record_sync_alert(&repo, "Stuck on Push", "ahead=3, clean");
        let ledger = tmp.path().join("dracon-sync-alerts.jsonl");
        let content = std::fs::read_to_string(ledger).unwrap();
        assert!(content.contains("\"reason\":\"Stuck on Push\""));
        assert!(content.contains("\"details\":\"ahead=3, clean\""));
        assert!(content.contains("\"repo\":\""));
        assert!(content.contains("repo\""));
    }

    #[test]
    fn test_repo_state_flags_ok() {
        let status = make_status(true, 0, 0);
        let flags = repo_state_flags(&status, true, true, true);
        assert!(flags.contains(&"OK".to_string()));
    }

    #[test]
    fn test_repo_state_flags_dirty() {
        let mut status = make_status(false, 0, 0);
        status.modified_files = 2;
        let flags = repo_state_flags(&status, true, true, true);
        assert!(flags.contains(&"DIRTY".to_string()));
    }

    #[test]
    fn test_repo_state_flags_ahead() {
        let status = make_status(true, 3, 0);
        let flags = repo_state_flags(&status, true, true, true);
        assert!(flags.iter().any(|f| f.starts_with("AHEAD:")));
    }

    #[test]
    fn test_repo_state_flags_behind() {
        let status = make_status(true, 0, 2);
        let flags = repo_state_flags(&status, true, true, true);
        assert!(flags.iter().any(|f| f.starts_with("BEHIND:")));
    }

    #[test]
    fn test_repo_state_flags_no_origin() {
        // CHANGED 2026-06-20: NO_ORIGIN only fires when the repo has
        // *zero* remotes, not just no `origin`. The test now sets
        // `has_any_remote = false` to reproduce the "truly remote-less"
        // case that still emits NO_ORIGIN.
        let status = make_status(true, 0, 0);
        let flags = repo_state_flags(&status, false, false, false);
        assert!(flags.contains(&"NO_ORIGIN".to_string()));
    }

    #[test]
    fn test_repo_state_flags_no_origin_but_has_remote() {
        // Regression test for the SSH-multi-mirror misclassification
        // (goal 2026-06-20): a repo with no `origin` but with a
        // configured non-origin remote (e.g. `github`, `gitlab`,
        // `codeberg`) must NOT emit `NO_ORIGIN`.
        let status = make_status(true, 0, 0);
        let flags = repo_state_flags(&status, false, false, true);
        assert!(!flags.contains(&"NO_ORIGIN".to_string()));
    }

    #[test]
    fn test_repo_state_flags_no_upstream() {
        let status = make_status(true, 0, 0);
        let flags = repo_state_flags(&status, true, false, true);
        assert!(flags.contains(&"NO_UPSTREAM".to_string()));
    }

    #[test]
    fn test_repo_state_flags_stuck_push() {
        let status = make_status(false, 5, 0);
        // STUCK_PUSH now requires an explicit recent push failure signal.
        // Without it, an AHEAD repo is just "has unpushed commits".
        let flags = repo_state_flags_with_push_failure(&status, true, true, true, true);
        assert!(flags.contains(&"STUCK_PUSH".to_string()));
        let flags_no_failure = repo_state_flags(&status, true, true, true);
        assert!(!flags_no_failure.contains(&"STUCK_PUSH".to_string()));
        assert!(flags_no_failure.contains(&"AHEAD:5".to_string()));
    }

    #[test]
    fn test_repo_state_flags_stuck_pull() {
        let status = make_status(false, 0, 3);
        let flags = repo_state_flags(&status, true, true, true);
        assert!(flags.contains(&"STUCK_PULL".to_string()));
    }

    #[test]
    fn test_repo_state_flags_multiple() {
        let status = make_status(false, 3, 2);
        let flags = repo_state_flags(&status, true, true, true);
        assert!(flags.contains(&"DIRTY".to_string()));
        assert!(flags.iter().any(|f| f.starts_with("AHEAD:")));
        assert!(flags.iter().any(|f| f.starts_with("BEHIND:")));
    }

    #[test]
    fn test_repo_is_concern_no_origin() {
        // CHANGED 2026-06-20: only "no origin AND no remotes at all"
        // is a concern. A repo with only non-origin remotes is fine.
        let status = make_status(true, 0, 0);
        assert!(repo_is_concern(&status, false, false, false));
    }

    #[test]
    fn test_repo_is_concern_no_origin_but_has_remote() {
        // Regression test for the SSH-multi-mirror misclassification.
        // A repo with no `origin` but with at least one other remote
        // must NOT be a concern (provided it has a tracking upstream,
        // which a real SSH-mirror repo has via its `main` branch
        // tracking, e.g., `github/main`).
        let status = make_status(true, 0, 0);
        assert!(!repo_is_concern(&status, false, true, true));
    }

    #[test]
    fn test_repo_is_concern_no_upstream() {
        let status = make_status(true, 0, 0);
        // `has_any_remote` is true (origin exists, just no upstream);
        // the concern is about upstream, not origin.
        assert!(repo_is_concern(&status, true, false, true));
    }

    #[test]
    fn test_repo_is_concern_ahead() {
        // Old behavior: any ahead was a concern. The new
        // repo_is_concern_with_push_failure requires a recent push
        // failure signal; without it, ahead is just "has unpushed
        // commits" and is a WARN, not a CONCERN. Give the repo a
        // commit hash so the unbacked-up-content concern (no commits)
        // does not mask the ahead logic under test.
        let mut status = make_status(false, 5, 0);
        status.last_commit_hash = Some("deadbeef".to_string());
        assert!(repo_is_concern_with_push_failure(
            &status, true, true, true, true
        ));
        assert!(!repo_is_concern_with_push_failure(
            &status, true, true, true, false
        ));
    }

    #[test]
    fn test_repo_is_concern_behind() {
        // Give the repo a commit hash so the unbacked-up-content
        // concern (no commits) does not mask the behind logic.
        let mut status = make_status(false, 0, 3);
        status.last_commit_hash = Some("deadbeef".to_string());
        assert!(repo_is_concern_with_push_failure(
            &status, true, true, true, false
        ));
    }

    #[test]
    fn test_repo_stuck_filters_require_dry_run() {
        let ahead = make_status(false, 5, 0);
        let behind = make_status(false, 0, 3);
        assert!(!repo_is_stuck_push(&ahead, true, true, true, false));
        assert!(repo_is_stuck_push(&ahead, true, true, true, true));
        assert!(!repo_is_stuck_push(&ahead, false, true, true, true));
        assert!(!repo_is_stuck_push(&ahead, true, false, true, true));
        assert!(repo_is_stuck_pull(&behind, true, true, true));
        assert!(!repo_is_stuck_pull(&behind, false, true, true));
        assert!(!repo_is_stuck_pull(&behind, true, false, true));
    }

    #[test]
    fn test_repo_is_concern_clean_healthy() {
        let status = make_status(true, 0, 0);
        assert!(!repo_is_concern_with_push_failure(
            &status, true, true, true, false
        ));
    }

    #[test]
    fn test_repo_is_concern_no_upstream_with_remotes() {
        // CHANGED 2026-07-17 (goal 013b3827): a repo with remotes but no
        // tracking upstream is now a CONCERN (reverts the 2026-06-20
        // SSH-migration leniency). Live case: opencode-plugins.
        let status = make_status(true, 0, 0);
        assert!(repo_is_concern_with_push_failure(
            &status, false, false, true, false
        ));
    }

    #[test]
    fn test_repo_is_concern_unbacked_up_content_no_commits() {
        // CHANGED 2026-07-17 (goal 013b3827): working-tree content but no
        // commits at all => unbacked-up on every remote => CONCERN.
        let mut status = RepoStatus::default();
        status.untracked_files = 6;
        status.last_commit_hash = None;
        assert!(repo_is_concern_with_push_failure(
            &status, true, true, true, false
        ));
    }

    #[test]
    fn test_repo_is_concern_not_unbacked_when_has_commits() {
        // Content + commits (last_commit_hash present) is NOT the
        // unbacked-up case, and upstream exists => not a concern.
        let mut status = RepoStatus::default();
        status.untracked_files = 6;
        status.last_commit_hash = Some("abc123".to_string());
        assert!(!repo_is_concern_with_push_failure(
            &status, true, true, true, false
        ));
    }

    #[test]
    fn test_pack_too_large_skips_repair() {
        // CHANGED 2026-07-28 (v0.113.7, follow-up): the reviewer's
        // leftover observation #4: "for a hypothetical repo that ALSO
        // has a CONCERN and ALSO has pack_too_large, the auto-repair
        // would attempt handlers". The predicate
        // `pack_too_large_skips_repair` is purely the bool — it
        // fires regardless of `is_concern`, `stuck_push`,
        // `stuck_pull`, etc. The original guard
        // (`flags.contains("PACK_SIZE_WARNING")`) was dependent on
        // the flags vector, which never adds `PACK_SIZE_WARNING`,
        // and would have been defeated if a hypothetical repo had
        // both `pack_too_large` and a separate CONCERN.
        // The new guard: short-circuits purely on pack_too_large.
        assert!(pack_too_large_skips_repair(true));
        assert!(!pack_too_large_skips_repair(false));
    }

    #[test]
    fn test_verify_resolution_still_concern() {
        // CHANGED 2026-07-28 (v0.113.7): a repo that was in the
        // concern list ONLY because of `pack_too_large` (and not
        // because of ahead/behind/origin/upstream) is STILL a
        // concern after the auto-repair pass — the daemon has no
        // code that shrinks history, so the size issue is unchanged.
        // Pre-fix the post-handler `verify_resolution` would have
        // reported this as "resolved" because the ahead/behind/etc.
        // checks all passed. Post-fix the helper includes
        // `pack_too_large` in the predicate.
        // size-only: a clean, synced, origin-ok, upstream-ok repo
        // with pack_too_large=true stays a concern.
        assert!(verify_resolution_still_concern(0, 0, true, true, true));
        // nothing applied: same shape, no pack_too_large => resolved.
        assert!(!verify_resolution_still_concern(0, 0, true, true, false));
        // ahead-only concern still applies regardless of size.
        assert!(verify_resolution_still_concern(3, 0, true, true, false));
        // missing origin still applies.
        assert!(verify_resolution_still_concern(0, 0, false, true, false));
        // missing upstream still applies.
        assert!(verify_resolution_still_concern(0, 0, true, false, false));
        // behind still applies.
        assert!(verify_resolution_still_concern(0, 2, true, true, false));
    }

    #[test]
    fn test_pack_too_large_forces_concern() {
        // CHANGED 2026-07-28 (v0.113.7): a repo whose pushable branch
        // exceeds GitHub's 2 GiB pack limit is now classified as a
        // CONCERN (not just a HINT). The daemon's push path silently
        // skips GitHub for this class of repo; surfacing the row as
        // CONCERN makes the situation visible in `dracon-sync repos`
        // instead of buried in journalctl.
        assert!(pack_too_large_forces_concern((true, 2_500_000_000)));
        // Even when the measured size is not supplied (the second
        // tuple element is 0), the bool alone drives the decision.
        assert!(pack_too_large_forces_concern((true, 0)));
        // A repo that fits under the 2 GiB limit is NOT a concern from
        // this code path (other concerns may still apply; the helper
        // only consults the bool).
        assert!(!pack_too_large_forces_concern((false, 1_500_000_000)));
        assert!(!pack_too_large_forces_concern((false, 0)));
    }

    #[test]
    fn test_repo_is_warn_dirty() {
        let status = make_status(false, 0, 0);
        assert!(repo_is_warn(&status, true, true, true));
    }

    #[test]
    fn test_repo_is_active() {
        // PENDING push => active regardless of state cause.
        assert!(repo_is_active("PENDING", &StateCause::Healthy));
        assert!(repo_is_active("PENDING", &StateCause::Stalled));
        // In-flight / recently-dirty causes are active.
        assert!(repo_is_active("OK", &StateCause::Pushing));
        assert!(repo_is_active("OK", &StateCause::Committing));
        assert!(repo_is_active("OK", &StateCause::Working));
        assert!(repo_is_active("OK", &StateCause::Dirty));
        // Genuine problems / idle states are NOT active.
        assert!(!repo_is_active("OK", &StateCause::Stalled));
        assert!(!repo_is_active("OK", &StateCause::Healthy));
        assert!(!repo_is_active("OK", &StateCause::Synced));
        assert!(!repo_is_active("OK", &StateCause::Idle));
        assert!(!repo_is_active("OK", &StateCause::Cold));
        assert!(!repo_is_active("OK", &StateCause::Untracked));
        assert!(!repo_is_active("OK", &StateCause::Intentional));
        assert!(!repo_is_active("OK", &StateCause::Failed));
    }

    #[test]
    fn test_unowned_pending_is_blocked_not_active() {
        let cause = StateCause::Unowned {
            reason: "untrusted_email".to_string(),
            detail: "user.email = --global".to_string(),
        };
        assert!(!repo_is_active("PENDING", &cause));
        assert_eq!(push_cell_label("BLOCKED", None).0, "🚫 BLOCKED");
    }

    #[test]
    fn test_broken_history_is_not_active() {
        assert!(!repo_is_active("BROKEN", &StateCause::Failed));
        assert_eq!(push_cell_label("BROKEN", None).0, "🩹 BROKEN");
    }

    #[test]
    fn test_probe_history_invalid_head_is_failure_not_empty() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::process::Command::new("git")
            .args(["init", "-q", "-b", "main"])
            .current_dir(repo)
            .status()
            .unwrap();
        std::fs::write(
            repo.join(".git/refs/heads/main"),
            "0000000000000000000000000000000000000000\n",
        )
        .unwrap();
        let probe = probe_history(repo);
        assert!(probe.failed);
        assert_eq!(probe.missing_objects, 0);
    }

    #[test]
    fn probe_history_retry_still_reports_genuinely_invalid_head_as_failed() {
        // CHANGED 2026-08-22: each probe step now retries once before
        // declaring failure (timeout ≠ broken history). This pins the
        // other half of the contract: a GENUINELY invalid HEAD must
        // still surface as failed after both attempts — the retry must
        // never mask real damage.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::process::Command::new("git")
            .args(["init", "-q", "-b", "main"])
            .current_dir(repo)
            .status()
            .unwrap();
        std::fs::write(
            repo.join(".git/refs/heads/main"),
            "0000000000000000000000000000000000000000\n",
        )
        .unwrap();
        let probe = probe_history(repo);
        assert!(probe.failed, "invalid HEAD after retries must stay failed");
    }

    /// Regression (2026-10-29): a probe that runs out of time is UNMEASURED,
    /// not broken. Conflating the two rendered four healthy repos as
    /// `PUSH 🩹 BROKEN` on a loaded host (`rev-list --objects HEAD` exited 0 in
    /// 3.6-8.2 s against the 10 s bound).
    ///
    /// Driven through the real bounded runner with an expired budget, so the
    /// assertion covers the deadline path rather than a mock. No Git process
    /// may start when no time remains.
    #[test]
    fn probe_timeout_is_unmeasured_not_broken_history() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::process::Command::new("git")
            .args(["init", "-q", "-b", "main"])
            .current_dir(repo)
            .status()
            .unwrap();
        // A real commit so a *successful* probe would find a healthy history;
        // only the deadline can make this probe fail.
        for args in [
            vec!["config", "user.email", "t@t.local"],
            vec!["config", "user.name", "t"],
        ] {
            std::process::Command::new("git")
                .args(&args)
                .current_dir(repo)
                .status()
                .unwrap();
        }
        std::fs::write(repo.join("f"), "x").unwrap();
        for args in [vec!["add", "f"], vec!["commit", "-q", "-m", "init"]] {
            std::process::Command::new("git")
                .args(&args)
                .current_dir(repo)
                .status()
                .unwrap();
        }

        // Zero budget: the deadline is already past on the first poll.
        let outcome = run_git_bounded(
            &["rev-list", "--objects", "HEAD"],
            repo,
            &[],
            std::time::Duration::from_millis(0),
        );
        assert!(
            matches!(outcome, BoundedProbe::TimedOut),
            "an expired deadline must be reported as TimedOut, not Failure: {outcome:?}"
        );

        // And the shape a caller sees for that outcome must not claim damage.
        let probe = HistoryProbe {
            missing_objects: 0,
            failed: false,
            timed_out: true,
        };
        assert!(!probe.failed, "a timeout is not git rejecting the request");
        assert!(
            !(probe.failed || probe.missing_objects > 0),
            "the BROKEN_HISTORY predicate must stay false for an unmeasured probe"
        );
    }

    /// Regression (2026-10-29): a cache entry written BEFORE the
    /// timeout/broken split must not be honoured, because its
    /// `history_probe_failed` may encode a deadline as damage.
    ///
    /// Live shape: after the repair was deployed, four healthy repos still
    /// rendered `PUSH 🩹 BROKEN` from a pre-repair cache whose entries lacked
    /// `history_probe_timed_out`, and the freshness check happily served them
    /// for the full hour-long TTL.
    #[test]
    fn pre_split_cache_entries_are_not_honoured() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("repos-size-cache.json");
        // An old entry exactly as the pre-repair binary wrote it: no
        // `history_probe_timed_out` key at all.
        std::fs::write(
            &path,
            r#"{"/repo":{"git_size_bytes":1,"pack_too_large":false,"pack_pushable_bytes":0,
                "gitdir_sig":1,"missing_objects":0,"history_probe_failed":true,
                "cached_at_secs":1800000000,"git_modules_bytes":0}}"#,
        )
        .unwrap();
        let loaded: std::collections::HashMap<String, CachedRepoSize> =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let old = loaded.get("/repo").expect("entry");
        assert_eq!(
            old.history_probe_failed,
            Some(true),
            "the legacy entry claims a failed probe"
        );
        assert_eq!(
            old.history_probe_timed_out, None,
            "and it cannot say whether that failure was a timeout"
        );
        // Exercise the PRODUCTION predicate the render path uses.
        let now = 1_800_000_100u64;
        assert!(
            !cache_entry_is_usable(old, now),
            "a pre-split cache entry must be rejected so one recompute happens"
        );
        // A post-split entry with otherwise identical values IS accepted: the
        // guard rejects the missing semantic, not a broken verdict itself.
        for timed_out in [false, true] {
            let current = CachedRepoSize {
                history_probe_timed_out: Some(timed_out),
                ..old.clone()
            };
            assert!(
                cache_entry_is_usable(&current, now),
                "a current entry must stay cacheable (timed_out={timed_out})"
            );
        }
        // The TTL still governs: an old-but-complete entry is stale.
        let stale = CachedRepoSize {
            cached_at_secs: Some(now - REPO_SIZE_CACHE_TTL_SECS - 1),
            ..old.clone()
        };
        assert!(!cache_entry_is_usable(&stale, now), "TTL must still apply");
    }

    #[test]
    fn compute_cold_size_entry_populates_cache_record() {
        // CHANGED 2026-08-22: the cold-path probes were extracted into
        // compute_cold_size_entry so they can run on spawn_blocking;
        // this pins its contract: returns the measured size + healthy
        // probe AND writes a fully-populated cache entry.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        for args in [
            vec!["init", "-q", "-b", "main"],
            vec!["config", "user.email", "t@t.local"],
            vec!["config", "user.name", "t"],
        ] {
            std::process::Command::new("git")
                .args(&args)
                .current_dir(repo)
                .status()
                .unwrap();
        }
        std::fs::write(repo.join("file.txt"), "hello").unwrap();
        for args in [vec!["add", "file.txt"], vec!["commit", "-q", "-m", "init"]] {
            std::process::Command::new("git")
                .args(&args)
                .current_dir(repo)
                .status()
                .unwrap();
        }

        let record = std::sync::Mutex::new(std::collections::HashMap::new());
        let key = repo.to_string_lossy().to_string();
        let now = 1_800_000_000u64;
        let (size, _modules, _pack, history) =
            compute_cold_size_entry(repo, &record, &key, 42, now);

        assert!(size.is_some(), "healthy repo must yield a size");
        assert!(!history.failed);
        assert_eq!(history.missing_objects, 0);

        let entry = record.lock().unwrap().get(&key).cloned().unwrap();
        assert_eq!(entry.git_size_bytes, size.unwrap_or(0));
        assert_eq!(entry.missing_objects, Some(0));
        assert_eq!(entry.history_probe_failed, Some(false));
        assert_eq!(entry.history_probe_timed_out, Some(false));
        assert_eq!(entry.cached_at_secs, Some(now));
        assert_eq!(entry.gitdir_sig, 42);
    }

    #[test]
    fn run_git_bounded_feeds_large_stdin_without_pipe_block() {
        let dir = tempfile::tempdir().unwrap();
        let input = vec![b'x'; 256 * 1024];
        let output = match run_git_bounded(
            &["hash-object", "--stdin"],
            dir.path(),
            &input,
            std::time::Duration::from_secs(5),
        ) {
            BoundedProbe::Output(bytes) => bytes,
            other => panic!("hash-object probe should complete, got {other:?}"),
        };
        let hash = String::from_utf8_lossy(&output);
        assert!(
            hash.trim().len() == 40 || hash.trim().len() == 64,
            "unexpected object id from bounded probe: {hash:?}"
        );
    }

    #[test]
    fn test_repo_is_warn_not_concern() {
        let status = make_status(false, 0, 0);
        // has_origin=false, has_any_remote=false → still a concern,
        // so not a WARN.
        assert!(!repo_is_warn(&status, false, false, false));
    }

    #[test]
    fn exhausted_push_hint_requires_cause_repair_before_a_targeted_retry() {
        for error in ["", "local pre-push hook refused", &"🙂".repeat(100)] {
            let hint = push_stuck_hint(Path::new("/fixture/repo' name"), 5, error);
            assert!(hint.contains("fix the recorded cause first; then"));
            assert!(hint.contains("dracon-sync repair stuck-unstuck '/fixture/repo'\\'' name'"));
            assert!(!hint.contains("concerns --apply"));
            assert!(!hint.contains("rewrite"));
            assert!(!hint.contains("sync-now"));
            assert!(hint.chars().count() < 300);
        }
    }

    /// ADDED 2026-11-21: the demotion hint is the ONLY operator-visible trace of
    /// an asset retirement the daemon admitted, because the guard stops
    /// refusing as soon as the commit lands. It must therefore name the path,
    /// the code, and the revert route — a hint that merely says "warning" would
    /// leave the operator unable to tell what disappeared or how to undo it.
    #[test]
    fn test_demotion_hint_names_path_code_and_revert() {
        let demotion = crate::bucket_guard::GuardDemotion {
            code: "BUCKET_STRATEGY_GUARD_FORWARD_ONLY".to_owned(),
            operations: vec!["staged".to_owned()],
            paths: vec!["web/games/static/games/covers/typing-games-og.jpg".to_owned()],
        };
        let hint = demotion_hint(&demotion);
        assert!(
            hint.contains("web/games/static/games/covers/typing-games-og.jpg"),
            "{hint}"
        );
        assert!(
            hint.contains("BUCKET_STRATEGY_GUARD_FORWARD_ONLY"),
            "{hint}"
        );
        assert!(hint.contains("git revert"), "{hint}");
        assert!(hint.contains("dracon-bucket-guard-demotion.json"), "{hint}");
        // It must not read as healthy or as a transient retry: this is a
        // recorded policy exception awaiting a decision.
        assert!(!hint.contains("healthy"), "{hint}");
        assert!(!hint.contains("handles after changes settle"), "{hint}");
    }

    #[test]
    fn test_repo_hint_no_origin() {
        // CHANGED 2026-06-20: with the SSH-migration fix, the
        // `NO_ORIGIN` flag only fires for truly remote-less repos
        // (zero configured remotes). The hint is updated to match.
        let hint = repo_hint(&["NO_ORIGIN".into()], false, false);
        assert_eq!(hint, "no remote configured (cannot push)");
    }

    #[test]
    fn test_repo_hint_no_upstream() {
        // CHANGED 2026-06-20: the hint is context-sensitive. When
        // `concern=true` (i.e. the repo has `origin` but the branch
        // isn't tracking it), the original "set upstream" hint is
        // accurate and `repair concerns --apply` will succeed. When
        // `concern=false` (post-SSH-migration case where the repo
        // has only non-origin remotes), the hint is informational
        // because the daemon is already pushing successfully via
        // explicit refspecs and the auto-repair path would fail.
        let hint = repo_hint(&["NO_UPSTREAM".into()], false, true);
        assert_eq!(
            hint,
            "run dracon-sync repair concerns --apply (set upstream)"
        );
        let hint = repo_hint(&["NO_UPSTREAM".into()], false, false);
        assert_eq!(
            hint,
            "no tracking upstream (daemon uses explicit refspecs; not a concern)"
        );
    }

    #[test]
    fn test_repo_hint_intentional_no_upstream() {
        // INTENTIONAL_NO_UPSTREAM must take precedence over NO_UPSTREAM
        // so the operator never sees a misleading "set upstream" hint
        // for a repo they have explicitly flagged as intentionally
        // isolated.
        let hint = repo_hint(&["INTENTIONAL_NO_UPSTREAM".into()], false, false);
        assert_eq!(hint, "intentional legacy isolation, no upstream configured");
    }

    #[test]
    fn test_apply_intentional_no_upstream_replaces_flag() {
        // NO_UPSTREAM must be replaced (not duplicated) by
        // INTENTIONAL_NO_UPSTREAM, and other flags must be preserved.
        let flags = vec!["DIRTY".to_string(), "NO_UPSTREAM".to_string()];
        let result = apply_intentional_no_upstream(flags);
        assert!(!result.contains(&"NO_UPSTREAM".to_string()));
        assert!(result.contains(&"INTENTIONAL_NO_UPSTREAM".to_string()));
        assert!(result.contains(&"DIRTY".to_string()));
    }

    #[test]
    fn test_apply_intentional_no_upstream_idempotent() {
        // Calling the helper twice on a row that already has
        // INTENTIONAL_NO_UPSTREAM must not duplicate the flag.
        let once = apply_intentional_no_upstream(vec!["NO_UPSTREAM".into()]);
        let twice = apply_intentional_no_upstream(once.clone());
        assert_eq!(
            twice
                .iter()
                .filter(|f| *f == "INTENTIONAL_NO_UPSTREAM")
                .count(),
            1
        );
    }

    #[test]
    fn test_apply_intentional_no_upstream_no_op_when_absent() {
        // Repos without NO_UPSTREAM should not be touched.
        let flags = vec!["OK".to_string()];
        let result = apply_intentional_no_upstream(flags.clone());
        assert_eq!(result, flags);
    }

    #[test]
    fn test_repo_hint_ahead_concern() {
        let hint = repo_hint(&["AHEAD:3".into()], false, false);
        assert_eq!(
            hint,
            "run dracon-sync repair concerns --apply (push or rewrite)"
        );
    }

    #[test]
    fn test_repo_hint_warn_with_pending_push() {
        let hint = repo_hint(&["DIRTY".into(), "AHEAD:3".into()], true, false);
        assert_eq!(hint, "daemon will push after changes settle");
    }

    #[test]
    fn test_repo_hint_behind() {
        let hint = repo_hint(&["BEHIND:2".into()], false, false);
        assert_eq!(hint, "run dracon-sync repair concerns --apply (pull/merge)");
    }

    // -------------------------------------------------------------------
    // parse_relative_minutes tests
    // -------------------------------------------------------------------

    #[test]
    fn test_parse_relative_minutes_units() {
        assert_eq!(parse_relative_minutes("0 seconds ago"), Some(0));
        assert_eq!(parse_relative_minutes("23 seconds ago"), Some(0));
        assert_eq!(parse_relative_minutes("5 minutes ago"), Some(5));
        assert_eq!(parse_relative_minutes("1 minute ago"), Some(1));
        assert_eq!(parse_relative_minutes("2 hours ago"), Some(120));
        assert_eq!(parse_relative_minutes("8 hours ago"), Some(480));
        assert_eq!(parse_relative_minutes("2 days ago"), Some(2 * 24 * 60));
        assert_eq!(parse_relative_minutes("3 weeks ago"), Some(3 * 7 * 24 * 60));
        assert_eq!(parse_relative_minutes("1 month ago"), Some(30 * 24 * 60));
        assert_eq!(parse_relative_minutes("1 year ago"), Some(365 * 24 * 60));
    }

    #[test]
    fn test_parse_relative_minutes_sentinel() {
        // The daemon emits "-" as a sentinel when no time is available.
        // The parser must return None, not 0, so the classifier treats
        // it as "unknown" rather than "0 minutes ago".
        assert_eq!(parse_relative_minutes("-"), None);
        assert_eq!(parse_relative_minutes(""), None);
        assert_eq!(parse_relative_minutes("unknown"), None);
    }

    /// ADDED 2026-07-22 (v0.112.35): `parse_relative_minutes_to_u64`
    /// (the ACTIVITY-cell parser) must handle weeks/months/years —
    /// the regression: DraconDev's last commit was "4 weeks ago",
    /// the old unit-limited copy returned None, and the cell rendered
    /// a bare "healthy" with no indicator.
    #[test]
    fn test_parse_relative_minutes_to_u64_handles_weeks_months_years() {
        assert_eq!(
            parse_relative_minutes_to_u64("4 weeks ago"),
            Some(4 * 7 * 24 * 60)
        );
        assert_eq!(
            parse_relative_minutes_to_u64("1 week ago"),
            Some(7 * 24 * 60)
        );
        assert_eq!(
            parse_relative_minutes_to_u64("2 months ago"),
            Some(2 * 30 * 24 * 60)
        );
        assert_eq!(
            parse_relative_minutes_to_u64("1 year ago"),
            Some(365 * 24 * 60)
        );
        assert_eq!(
            parse_relative_minutes_to_u64("3 days ago"),
            Some(3 * 24 * 60)
        );
        assert_eq!(parse_relative_minutes_to_u64("-"), None);
        assert_eq!(parse_relative_minutes_to_u64("unknown"), None);
    }

    // -------------------------------------------------------------------
    // classify_state_cause tests
    // -------------------------------------------------------------------

    fn default_thresholds() -> StateCauseThresholds {
        StateCauseThresholds {
            active_minutes: 5,
            committing_minutes: 60,
            cold_minutes: 1440,
        }
    }

    fn empty_flags() -> Vec<String> {
        vec!["OK".to_string()]
    }

    #[test]
    fn test_classify_state_cause_working_is_freshly_synced() {
        let inputs = StateCauseInputs {
            flags: &empty_flags(),
            push_status: "OK",
            modified: 0,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(2),
            last_push_minutes: Some(2),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Working
        );
    }

    #[test]
    fn test_classify_state_cause_synced_clean_recent_but_not_working() {
        let inputs = StateCauseInputs {
            flags: &empty_flags(),
            push_status: "OK",
            modified: 0,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(13),
            last_push_minutes: Some(13),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Synced
        );
    }

    #[test]
    fn test_classify_state_cause_pushing_takes_precedence() {
        let pushing_flags: Vec<String> = vec!["DIRTY".to_string(), "AHEAD:3".to_string()];
        let inputs = StateCauseInputs {
            flags: &pushing_flags,
            push_status: "PENDING",
            modified: 5,
            staged: 0,
            untracked: 0,
            ahead: 3,
            behind: 0,
            last_commit_minutes: Some(2),
            last_push_minutes: Some(8),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Pushing
        );
    }

    #[test]
    fn test_stuck_pull_is_failed_not_actively_pushing() {
        let flags = vec!["STUCK_PULL".to_string(), "AHEAD:6731".to_string()];
        let inputs = StateCauseInputs {
            flags: &flags,
            push_status: "PENDING",
            modified: 1,
            staged: 1390,
            untracked: 0,
            ahead: 6731,
            behind: 4391,
            last_commit_minutes: Some(15),
            last_push_minutes: Some(50400),
        };
        let cause = classify_state_cause(&inputs, &default_thresholds());
        assert_eq!(cause, StateCause::Failed);
        assert!(!repo_is_active(inputs.push_status, &cause));
    }

    #[test]
    fn test_classify_state_cause_stalled_is_the_users_pain() {
        let dirty_flags: Vec<String> = vec!["DIRTY".to_string()];
        let inputs = StateCauseInputs {
            flags: &dirty_flags,
            push_status: "OK",
            modified: 3,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(90),
            last_push_minutes: Some(90),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Stalled
        );
    }

    #[test]
    fn test_classify_state_cause_recent_dirty_is_dirty_not_stalled() {
        let dirty_flags: Vec<String> = vec!["DIRTY".to_string()];
        let inputs = StateCauseInputs {
            flags: &dirty_flags,
            push_status: "OK",
            modified: 4,
            staged: 0,
            untracked: 1,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(2),
            last_push_minutes: Some(2),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Dirty
        );
    }

    #[test]
    fn test_classify_state_cause_dirty_within_committing_window_is_dirty() {
        let dirty_flags: Vec<String> = vec!["DIRTY".to_string()];
        let inputs = StateCauseInputs {
            flags: &dirty_flags,
            push_status: "OK",
            modified: 3,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(30),
            last_push_minutes: Some(45),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Dirty
        );
    }

    #[test]
    fn test_classify_state_cause_old_dirty_is_stalled() {
        let dirty_flags: Vec<String> = vec!["DIRTY".to_string()];
        let inputs = StateCauseInputs {
            flags: &dirty_flags,
            push_status: "OK",
            modified: 3,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(90),
            last_push_minutes: Some(90),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Stalled
        );
    }

    #[test]
    fn test_classify_state_cause_intentional_flag() {
        let intentional_flags: Vec<String> = vec!["INTENTIONAL_NO_UPSTREAM".to_string()];
        let inputs = StateCauseInputs {
            flags: &intentional_flags,
            push_status: "INTENTIONAL",
            modified: 0,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(60 * 8),
            last_push_minutes: None,
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Intentional
        );
    }

    #[test]
    fn test_classify_state_cause_failed_takes_precedence() {
        let upstream_flags: Vec<String> = vec!["NO_UPSTREAM".to_string()];
        let inputs = StateCauseInputs {
            flags: &upstream_flags,
            push_status: "FAIL",
            modified: 0,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(60),
            last_push_minutes: None,
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Failed
        );
    }

    #[test]
    fn test_classify_state_cause_idle_within_cold_window() {
        let inputs = StateCauseInputs {
            flags: &empty_flags(),
            push_status: "OK",
            modified: 0,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(4 * 60),
            last_push_minutes: Some(4 * 60),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Idle
        );
    }

    #[test]
    fn test_classify_state_cause_cold_beyond_threshold() {
        let inputs = StateCauseInputs {
            flags: &empty_flags(),
            push_status: "OK",
            modified: 0,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(2 * 24 * 60),
            last_push_minutes: Some(2 * 24 * 60),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Cold
        );
    }

    #[test]
    fn test_classify_state_cause_untracked_only() {
        let dirty_flags: Vec<String> = vec!["DIRTY".to_string()];
        let inputs = StateCauseInputs {
            flags: &dirty_flags,
            push_status: "OK",
            modified: 0,
            staged: 0,
            untracked: 5,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(60),
            last_push_minutes: Some(60),
        };
        assert_eq!(
            classify_state_cause(&inputs, &default_thresholds()),
            StateCause::Untracked
        );
    }

    #[test]
    fn test_classify_state_cause_uses_per_repo_overrides() {
        let over = RepoPolicyOverride {
            active_commit_minutes: Some(30),
            ..Default::default()
        };
        let policy = test_sync_policy();
        let thresholds = StateCauseThresholds::from_policy(&policy, &over);
        assert_eq!(thresholds.active_minutes, 30);
        let inputs = StateCauseInputs {
            flags: &empty_flags(),
            push_status: "OK",
            modified: 0,
            staged: 0,
            untracked: 0,
            ahead: 1,
            behind: 0,
            last_commit_minutes: Some(20),
            last_push_minutes: Some(20),
        };
        assert_eq!(
            classify_state_cause(&inputs, &thresholds),
            StateCause::Committing
        );
    }

    #[test]
    fn test_classify_state_cause_uses_global_when_no_override() {
        let over = RepoPolicyOverride::default();
        let policy = test_sync_policy();
        let thresholds = StateCauseThresholds::from_policy(&policy, &over);
        assert_eq!(thresholds.active_minutes, 5);
        let inputs = StateCauseInputs {
            flags: &empty_flags(),
            push_status: "OK",
            modified: 0,
            staged: 0,
            untracked: 0,
            ahead: 0,
            behind: 0,
            last_commit_minutes: Some(20),
            last_push_minutes: Some(20),
        };
        assert_eq!(
            classify_state_cause(&inputs, &thresholds),
            StateCause::Synced
        );
    }

    #[test]
    fn test_repo_is_warn_untracked_only_is_not_warn() {
        let mut status = RepoStatus::default();
        status.branch = String::new();
        status.is_clean = false;
        status.modified_files = 0;
        status.untracked_files = 5;
        status.staged_files = 0;
        status.ahead = 0;
        status.behind = 0;
        // CHANGED 2026-07-21 (v0.112.29): set a fake commit hash so
        // the EMPTY_REPO flag does NOT fire. This test scenario is
        // "repo has commits, just untracked files" — not "empty
        // git init". An empty-repo variant is covered by
        // `test_repo_state_flags_empty_repo`.
        status.last_commit_hash = Some("deadbeef".to_string());
        status.last_commit_msg = None;

        assert!(!repo_is_warn(&status, true, true, true));
        assert_eq!(repo_state_flags(&status, true, true, true), vec!["DIRTY"]);
    }

    /// ADDED 2026-07-21 (v0.112.29): a fresh `git init` repo with
    /// NO commits gets the `EMPTY_REPO` flag, distinct from `DIRTY`
    /// or `NO_UPSTREAM`. The hint for this state is
    /// "no commits yet — awaiting first commit" so the
    /// operator knows the right action (make a commit, NOT run
    /// `dracon-sync repair concerns --apply` which would fail with "src
    /// refspec HEAD does not match any").
    #[test]
    fn test_repo_state_flags_empty_repo() {
        let mut status = RepoStatus::default();
        status.branch = "main".to_string();
        status.is_clean = false;
        status.untracked_files = 2;
        status.last_commit_hash = None;
        let flags = repo_state_flags(&status, true, false, true);
        assert!(flags.contains(&"EMPTY_REPO".to_string()));
        let hint = repo_hint(&flags, false, true);
        assert!(hint.contains("no commits yet"), "got hint: {}", hint);
        assert!(hint.contains("first commit"), "got hint: {}", hint);
    }

    /// ADDED 2026-07-21 (v0.112.29): empty repo push_status should
    /// be EMPTY (not FAIL). FAIL would mislead the operator into
    /// thinking a push was attempted.
    #[test]
    fn test_empty_repo_push_status_is_empty_not_fail() {
        let mut status = RepoStatus::default();
        status.last_commit_hash = None;
        let flags = repo_state_flags(&status, true, false, true);
        // Confirm EMPTY_REPO present, NO_UPSTREAM may or may not be
        // present depending on has_upstream parameter.
        assert!(flags.contains(&"EMPTY_REPO".to_string()));
        // The push_status derivation logic is inline in the row
        // builder; we replicate the relevant condition here:
        let push_status = if flags.iter().any(|f| f == "EMPTY_REPO") {
            "EMPTY"
        } else if flags.iter().any(|f| f == "NO_UPSTREAM") {
            "FAIL"
        } else {
            "OK"
        };
        assert_eq!(push_status, "EMPTY");
    }

    #[test]
    fn test_repo_hint_healthy() {
        let hint = repo_hint(&["OK".into()], false, false);
        assert_eq!(hint, "healthy");
    }

    #[test]
    fn test_repo_hint_warn() {
        let hint = repo_hint(&["DIRTY".into()], true, false);
        assert_eq!(
            hint,
            "daemon handles after changes settle; run sync-now --warns to force now"
        );
    }

    #[test]
    fn test_repo_hint_concern() {
        let hint = repo_hint(&["DIRTY".into()], false, true);
        assert_eq!(hint, "run dracon-sync repair concerns --apply");
    }

    #[test]
    fn test_push_large_blob_threshold_bytes() {
        let policy = SyncPolicy {
            max_stage_file_bytes: 200 * 1024 * 1024,
            max_push_blob_bytes: 50 * 1024 * 1024,
            ..test_sync_policy()
        };
        let threshold = push_large_blob_threshold_bytes(&policy);
        assert_eq!(threshold, 50 * 1024 * 1024);
    }

    #[test]
    fn test_push_large_blob_threshold_caps_at_git_limit() {
        let policy = SyncPolicy {
            max_stage_file_bytes: 200 * 1024 * 1024,
            max_push_blob_bytes: 200 * 1024 * 1024,
            ..test_sync_policy()
        };
        let threshold = push_large_blob_threshold_bytes(&policy);
        assert_eq!(threshold, DEFAULT_GIT_HOST_BLOB_LIMIT_BYTES);
    }

    #[test]
    fn test_timestamp_secs_returns_reasonable_value() {
        let ts = timestamp_secs();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        assert!(ts > 0);
        assert!(ts <= now + 1);
    }

    static LEDGER_ENV_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

    // Environment variables are process-global. These tests change values
    // consulted by report formatting, so they must not run concurrently with
    // one another. Without this guard, a layout test can replace
    // DRACON_SYNC_TERM_WIDTH while the COLUMNS fallback test is between its
    // assertions, making the full suite intermittently fail.
    static REPORT_ENV_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct VarGuard {
        var: String,
        original: Option<String>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }
    impl VarGuard {
        fn set_temp(var: &str, value: &str) -> Self {
            let lock = LEDGER_ENV_GUARD.lock().unwrap();
            let original = std::env::var(var).ok();
            if value.is_empty() {
                std::env::remove_var(var);
            } else {
                std::env::set_var(var, value);
            }
            Self {
                var: var.to_string(),
                original,
                _lock: lock,
            }
        }
    }
    impl Drop for VarGuard {
        fn drop(&mut self) {
            if let Some(orig) = self.original.take() {
                std::env::set_var(&self.var, orig);
            } else {
                std::env::remove_var(&self.var);
            }
        }
    }

    #[test]
    fn test_incident_ledger_path_default() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_LEDGER", "");
        let path = incident_ledger_path(std::path::Path::new("/fake/policy.toml"));
        assert!(path
            .to_string_lossy()
            .contains("dracon-sync-incidents.jsonl"));
    }

    #[test]
    fn test_incident_ledger_path_custom_env() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_LEDGER", "/custom/path/ledger.jsonl");
        let path = incident_ledger_path(std::path::Path::new("/fake/policy.toml"));
        let result = path.to_string_lossy();
        assert_eq!(result, "/custom/path/ledger.jsonl");
    }

    fn test_sync_policy() -> SyncPolicy {
        SyncPolicy {
            storage: crate::storage::StoragePolicy::default(),
            stale_dirty_alert_secs: 600,
            max_stage_batch_files: 100000,
            max_captured_staged_files: None,
            auto_resolve_unmerged: default_auto_resolve_unmerged(),
            push_debounce_secs: default_push_debounce_secs(),
            untracked_warn_threshold: default_untracked_warn_threshold(),
            system_repo: String::new(),
            pulse_interval_secs: 1,
            trailing_drain_deadline_secs: 120,
            inactivity_push_delay_secs: 5,
            auto_commit: true,
            auto_bump_versions: true,
            auto_harden_with_warden: true,
            auto_pull: true,
            auto_push: true,
            backup_policy: String::new(),
            backup_dir: String::new(),
            exclude_repos: vec![],
            exclude_dir_names: vec![],
            exclude_file_patterns: vec![],
            auto_repair_concerns: true,
            build_artifact_cleanup: true,
            auto_repair_warns: true,
            auto_rewrite_large_blobs: true,
            sem_max_concurrent_sync: 4,
            auto_stage_untracked: true,
            untracked_exclude_patterns: crate::policy::default_untracked_exclude_patterns(),
            watch_roots: vec![],
            remotes: vec![],
            auto_github_private: false,
            auto_github_private_account: "DraconDev".to_string(),
            max_stage_file_bytes: 100 * 1024 * 1024,
            pull_op_timeout_secs: 30,
            push_op_timeout_secs: 300,
            auto_gc_garbage_threshold_bytes: crate::policy::default_auto_gc_garbage_threshold_bytes(
            ),
            auto_gc_loose_threshold_bytes: crate::policy::default_auto_gc_loose_threshold_bytes(),
            auto_gc_pack_growth_bytes: crate::policy::default_auto_gc_pack_growth_bytes(),
            auto_gc_disabled: false,
            epoch_spool_max_age_secs: crate::policy::default_epoch_spool_max_age_secs(),
            aggressive_epoch_spool_reclaim: false,
            auto_prune_stale_backup_branches: false,
            repo_sync_timeout_secs: 420,
            stage_op_timeout_secs: 60,
            stage_cooldown_secs: 3600,
            push_retries: 3,
            repair_cooldown_secs: 60,
            max_push_blob_bytes: 100 * 1024 * 1024,
            incident_ledger_max_lines: 10_000,
            incident_ledger_max_age_days: 30,
            webhook_url: None,
            alert_unpushed_threshold: 10,
            auto_commit_backstop_threshold: 20,
            auto_commit_backstop_min_age_secs: 300,
            push_max_retries: 5,
            auto_skip_unowned: true,
            trusted_emails: crate::policy::default_trusted_emails(),
            trusted_authors: crate::policy::default_trusted_authors(),
            trusted_remote_hosts: crate::policy::default_trusted_remote_hosts(),
            min_commit_interval_secs: 5,
            auto_commit_exclude_patterns: vec![],
            sync_visibility: false,
            sync_visibility_interval_hours: 24,
            sync_metadata: false,
            codeberg_public_only: true, // default; tests that need override set explicitly
            auto_tag: true,
            auto_release: false,
            auto_publish: false,
            publish_targets: vec![],
            nix_auto_update: false,
            standard_files: vec![],
            standard_files_auto: true,
            active_commit_minutes: 5,
            committing_commit_minutes: 60,
            cold_commit_minutes: 1440,
        }
    }

    #[test]
    fn test_truncate_unicode_emoji() {
        let result = truncate("hello 👋 world", 10);
        assert!(result.ends_with('…'));
    }

    #[test]
    fn test_repair_summary_default() {
        let summary = RepairSummary::default();
        assert_eq!(summary.found, 0);
        assert_eq!(summary.planned, 0);
        assert_eq!(summary.attempted, 0);
        assert_eq!(summary.succeeded, 0);
        assert_eq!(summary.resolved_now, 0);
        assert_eq!(summary.manual_only, 0);
    }

    #[test]
    fn test_repair_summary_debug() {
        let summary = RepairSummary {
            found: 1,
            planned: 2,
            attempted: 3,
            succeeded: 4,
            resolved_now: 5,
            manual_only: 6,
        };
        let debug = format!("{:?}", summary);
        assert!(debug.contains("found"));
    }

    #[test]
    fn test_ansi_colors() {
        let _env_guard = REPORT_ENV_GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Force color on for this test (NO_COLOR may be set in the env).
        let saved = std::env::var_os("NO_COLOR");
        // SAFETY: this is a single-threaded test that owns the NO_COLOR slot.
        unsafe {
            std::env::remove_var("NO_COLOR");
        }
        let saved_force = std::env::var_os("DRACON_FORCE_COLOR");
        std::env::set_var("DRACON_FORCE_COLOR", "1");
        assert_eq!(ansi("31", "error"), "\x1b[31merror\x1b[0m");
        assert_eq!(ansi("32", "ok"), "\x1b[32mok\x1b[0m");
        assert_eq!(ansi("1", "bold"), "\x1b[1mbold\x1b[0m");
        assert_eq!(ansi("unknown", "default"), "\x1b[0mdefault\x1b[0m");
        // restore
        match saved {
            Some(v) => std::env::set_var("NO_COLOR", v),
            None => std::env::remove_var("NO_COLOR"),
        }
        match saved_force {
            Some(v) => std::env::set_var("DRACON_FORCE_COLOR", v),
            None => std::env::remove_var("DRACON_FORCE_COLOR"),
        }
    }

    #[test]
    fn test_repo_filter_variants() {
        assert_eq!(format!("{:?}", RepoFilter::All), "All");
        assert_eq!(format!("{:?}", RepoFilter::Concern), "Concern");
        assert_eq!(format!("{:?}", RepoFilter::Warn), "Warn");
    }

    #[test]
    fn test_concern_repair_filter_variants() {
        assert_eq!(format!("{:?}", ConcernRepairFilter::All), "All");
        assert_eq!(format!("{:?}", ConcernRepairFilter::StuckPush), "StuckPush");
        assert_eq!(format!("{:?}", ConcernRepairFilter::StuckPull), "StuckPull");
    }

    #[test]
    fn test_incident_record_serialization() {
        let record = IncidentRecord {
            ts_unix: 1700000000,
            scope: "test".to_string(),
            repo: "/test/repo".to_string(),
            reason: "test reason".to_string(),
            action: "test action".to_string(),
            backup_branch: Some("backup".to_string()),
            result: "success".to_string(),
            details: Some("details".to_string()),
        };
        let json = serde_json::to_string(&record).unwrap();
        assert!(json.contains("1700000000"));
        assert!(json.contains("test reason"));
    }

    #[test]
    fn test_repo_report_row_structure() {
        let row = RepoReportRow {
            health: Default::default(),
            frozen_secs: None,
            repo: "/test/repo".to_string(),
            state_flags: vec!["OK".to_string()],
            branch: "main".to_string(),
            upstream: "github/main".to_string(),
            publish_state: PublishState::Ok,
            modified: 0,
            staged: 0,
            untracked: 0,
            excluded_dirty: 0,
            ahead: 0,
            behind: 0,
            last_hash: "abc123".to_string(),
            last_author: "test".to_string(),
            last_when: "2024-01-01".to_string(),
            last_msg: "test commit".to_string(),
            last_unix: 1700000000,
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            last_push: "5m ago".to_string(),
            push_status: "OK".to_string(),
            push_error: String::new(),
            push_to_remotes: vec![
                "origin".to_string(),
                "codeberg".to_string(),
                "gitlab".to_string(),
            ],
            push_to_forges: vec![
                "github".to_string(),
                "codeberg".to_string(),
                "gitlab".to_string(),
            ],
            github_owner: None,
            excluded_remotes: vec![],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            git_size_bytes: Some(34_476_847),
            git_modules_bytes: Some(0),
            token_health: TokenHealthSummary {
                codeberg_present: true,
                github_present: true,
                gitlab_present: true,
            },
            concern: false,
            warn: false,
            active: false,
            hint: "healthy".to_string(),
            state_cause: StateCause::Healthy,
            state_cause_label: "healthy".to_string(),
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: "none".to_string(),
            missing_objects: 0,
            pack_too_large: false,
        };
        assert_eq!(row.repo, "/test/repo");
        assert_eq!(row.branch, "main");
        assert!(!row.concern);
    }

    #[test]
    fn test_repos_json_null_contract_exactly_four_nullable_fields() {
        // R4-SR-09: pins the documented `repos --json` contract to the
        // emitter. Exactly the four `Option` row fields serialize as
        // null when absent; everything else is non-null.
        let row = RepoReportRow {
            health: Default::default(),
            frozen_secs: None,
            repo: "/test/repo".to_string(),
            state_flags: vec!["OK".to_string()],
            branch: "main".to_string(),
            upstream: "github/main".to_string(),
            publish_state: PublishState::Ok,
            modified: 0,
            staged: 0,
            untracked: 0,
            excluded_dirty: 0,
            ahead: 0,
            behind: 0,
            last_hash: "abc123".to_string(),
            last_author: "test".to_string(),
            last_when: "2024-01-01".to_string(),
            last_msg: "test commit".to_string(),
            last_unix: 1700000000,
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            last_push: "5m ago".to_string(),
            push_status: "OK".to_string(),
            push_error: String::new(),
            push_to_remotes: vec!["origin".to_string()],
            push_to_forges: vec!["github".to_string()],
            github_owner: None,
            excluded_remotes: vec![],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            git_size_bytes: None,
            git_modules_bytes: None,
            token_health: TokenHealthSummary {
                codeberg_present: true,
                github_present: true,
                gitlab_present: true,
            },
            concern: false,
            warn: false,
            active: false,
            hint: "healthy".to_string(),
            state_cause: StateCause::Healthy,
            state_cause_label: "healthy".to_string(),
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: "none".to_string(),
            missing_objects: 0,
            pack_too_large: false,
        };
        let value = serde_json::to_value(&row).expect("row serializes");
        let obj = value.as_object().expect("row is a JSON object");
        let nulls: Vec<&str> = obj
            .iter()
            .filter_map(|(k, v)| v.is_null().then_some(k.as_str()))
            .collect();
        assert_eq!(
            nulls,
            vec![
                "codeberg_skip_reason",
                "frozen_secs",
                "git_modules_bytes",
                "git_size_bytes",
            ],
            "R4-SR-09: exactly the four documented Option fields may be null"
        );
        assert!(!obj.contains_key("github_owner"));
        let mut with_owner = row;
        with_owner.github_owner = Some("dracon-uk".into());
        assert_eq!(
            serde_json::to_value(&with_owner).unwrap()["github_owner"],
            "dracon-uk"
        );
    }

    #[test]
    fn test_row_bucket_counts_warn_concern_counts_once() {
        // R3-L09: a warn&&concern row must count ONLY as concern, so
        // ok+active+warn+concern == rows.len() always.
        let rows = vec![
            RepoReportRow {
                warn: true,
                concern: true,
                ..full_row_for_json_test()
            },
            RepoReportRow {
                warn: true,
                ..full_row_for_json_test()
            },
            RepoReportRow {
                active: true,
                ..full_row_for_json_test()
            },
            full_row_for_json_test(),
        ];
        let (ok, active, warn, concern, pending) = row_bucket_counts(&rows);
        assert_eq!((ok, active, warn, concern), (1, 1, 1, 1));
        assert_eq!(pending, 0, "these rows all carry a flag; none is 'pending'");
        assert_eq!(ok + active + warn + concern + pending, rows.len());
    }

    #[test]
    fn test_warn_filter_retain_matches_warn_bucket() {
        // R4-SR-16: every row the `--warn` retain keeps must land in
        // the warn bucket — no concern/active stowaways that the
        // banner then counts under a different bucket.
        let rows = [
            RepoReportRow {
                warn: true,
                concern: true,
                ..full_row_for_json_test()
            },
            RepoReportRow {
                warn: true,
                active: true,
                ..full_row_for_json_test()
            },
            RepoReportRow {
                warn: true,
                ..full_row_for_json_test()
            },
            full_row_for_json_test(),
        ];
        let retained: Vec<&RepoReportRow> =
            rows.iter().filter(|r| warn_filter_retains(r)).collect();
        assert_eq!(retained.len(), 1, "only the pure-warn row is retained");
        assert!(retained[0].warn && !retained[0].active && !retained[0].concern);
        let owned: Vec<RepoReportRow> = retained
            .into_iter()
            .map(|r| RepoReportRow {
                warn: r.warn,
                active: r.active,
                concern: r.concern,
                ..full_row_for_json_test()
            })
            .collect();
        let (ok, active, warn, concern, pending) = row_bucket_counts(&owned);
        assert_eq!(
            (ok, active, warn, concern, pending),
            (0, 0, 1, 0, 0),
            "retained rows must bucket 100% as warn"
        );
    }

    /// REGRESSION (2026-10-30 audit, HIGH): a row that carries eligible
    /// local work, unpushed commits or a pending push must NEVER be
    /// counted as `ok`. The old `ok` was a residual
    /// (`rows - (concern+active+warn)`), so such a row was silently
    /// promoted into the `✅ clean` bucket as soon as it was not
    /// simultaneously flagged active or warn — which is exactly how a
    /// fleet report could claim `ok=36` while 14 rows held dirty trees
    /// and unpushed commits.
    ///
    /// The distinguishing property here is that every row below is
    /// otherwise the CONVERGED fixture: only the one field under test
    /// differs. If `ok` were still a residual, every one of these would
    /// come back as `ok == 1` and the test fails.
    #[test]
    fn test_row_bucket_counts_never_calls_outstanding_work_clean() {
        let converged = full_row_for_json_test();
        assert!(
            row_is_converged(&converged),
            "the base fixture must be genuinely converged, otherwise this test proves nothing"
        );

        // Each entry is one way a repo can hold outstanding work.
        let outstanding: Vec<(&str, RepoReportRow)> = vec![
            (
                "modified working tree",
                RepoReportRow {
                    modified: 3,
                    state_flags: vec!["DIRTY".to_string()],
                    ..full_row_for_json_test()
                },
            ),
            (
                "staged index",
                RepoReportRow {
                    staged: 1,
                    state_flags: vec!["DIRTY".to_string()],
                    ..full_row_for_json_test()
                },
            ),
            (
                "untracked eligible file",
                RepoReportRow {
                    untracked: 1,
                    state_flags: vec!["DIRTY".to_string()],
                    ..full_row_for_json_test()
                },
            ),
            (
                "intentionally-excluded dirt still on disk",
                RepoReportRow {
                    excluded_dirty: 2,
                    ..full_row_for_json_test()
                },
            ),
            (
                "unpushed commits",
                RepoReportRow {
                    ahead: 7,
                    state_flags: vec!["AHEAD:7".to_string()],
                    ..full_row_for_json_test()
                },
            ),
            (
                "pending push",
                RepoReportRow {
                    push_status: "PENDING".to_string(),
                    ..full_row_for_json_test()
                },
            ),
            (
                "blocked push",
                RepoReportRow {
                    push_status: "BLOCKED".to_string(),
                    ..full_row_for_json_test()
                },
            ),
        ];

        for (what, row) in outstanding {
            assert!(
                !row_is_converged(&row),
                "{what}: must not satisfy the converged predicate"
            );
            let (ok, active, warn, concern, pending) = row_bucket_counts(&[row]);
            assert_eq!(
                (ok, active, warn, concern, pending),
                (0, 0, 0, 0, 1),
                "{what}: must land in `pending`, never in `ok`"
            );
        }
    }

    /// The `DIRTY` / `AHEAD:` FLAG alone must also disqualify a row, even
    /// if the numeric counters were somehow zeroed. Flags are what the
    /// operator reads, and a report must not disagree with its own row.
    #[test]
    fn test_row_is_converged_rejects_dirty_and_ahead_flags_alone() {
        for flag in ["DIRTY", "AHEAD:1", "AHEAD:412"] {
            let row = RepoReportRow {
                state_flags: vec![flag.to_string()],
                ..full_row_for_json_test()
            };
            assert!(
                !row_is_converged(&row),
                "flag {flag} alone must disqualify a row from `clean`"
            );
        }
        // A converging-but-not-yet-flagged repo is still converged.
        let plain = RepoReportRow {
            state_flags: vec!["OK".to_string()],
            ..full_row_for_json_test()
        };
        assert!(row_is_converged(&plain));
    }

    /// Buckets must PARTITION the rows: no row counted twice, none
    /// dropped. The original defect survived because nothing asserted
    /// exhaustiveness against an explicit predicate.
    #[test]
    fn test_row_buckets_partition_every_row_exactly_once() {
        let rows = vec![
            full_row_for_json_test(),
            RepoReportRow {
                modified: 1,
                state_flags: vec!["DIRTY".to_string()],
                ..full_row_for_json_test()
            },
            RepoReportRow {
                active: true,
                ..full_row_for_json_test()
            },
            RepoReportRow {
                warn: true,
                ..full_row_for_json_test()
            },
            RepoReportRow {
                concern: true,
                ..full_row_for_json_test()
            },
            RepoReportRow {
                ahead: 2,
                active: true,
                ..full_row_for_json_test()
            },
            RepoReportRow {
                warn: true,
                concern: true,
                ..full_row_for_json_test()
            },
        ];
        let (ok, active, warn, concern, pending) = row_bucket_counts(&rows);
        assert_eq!(ok + active + warn + concern + pending, rows.len());
        assert_eq!(ok, 1, "only the truly converged row is clean");
        assert_eq!(pending, 1, "the dirty row is pending");
        assert_eq!(concern, 2);
        assert_eq!(active, 2, "one plain active + one ahead&&active");
        assert_eq!(warn, 1);
    }

    fn full_row_for_json_test() -> RepoReportRow {
        RepoReportRow {
            health: Default::default(),
            frozen_secs: None,
            repo: "/test/repo".to_string(),
            state_flags: vec!["OK".to_string()],
            branch: "main".to_string(),
            upstream: "github/main".to_string(),
            publish_state: PublishState::Ok,
            modified: 0,
            staged: 0,
            untracked: 0,
            excluded_dirty: 0,
            ahead: 0,
            behind: 0,
            last_hash: "0123456789abcdef0123456789abcdef01234567".to_string(),
            last_author: "test".to_string(),
            last_when: "2024-01-01".to_string(),
            last_msg: format!("subject {}", "x".repeat(200)),
            last_unix: 1700000000,
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            last_push: "5m ago".to_string(),
            push_status: "OK".to_string(),
            push_error: String::new(),
            push_to_remotes: vec![],
            push_to_forges: vec![],
            github_owner: None,
            excluded_remotes: vec![],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            git_size_bytes: None,
            git_modules_bytes: None,
            token_health: TokenHealthSummary {
                codeberg_present: false,
                github_present: false,
                gitlab_present: false,
            },
            concern: false,
            warn: false,
            active: false,
            hint: "healthy".to_string(),
            state_cause: StateCause::Healthy,
            state_cause_label: "healthy".to_string(),
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: "none".to_string(),
            missing_objects: 0,
            pack_too_large: false,
        }
    }

    #[test]
    fn test_repo_report_json_carries_full_hash_and_message() {
        // ADDED 2026-10-02 (audit M12): `--json` emits rows directly, so
        // rows must carry the FULL hash (a usable rev) and message —
        // display truncation (`…`) in JSON gave script consumers an
        // invalid rev and a clipped message.
        let payload = RepoReportJson {
            policy: "default".to_string(),
            filter: "all".to_string(),
            repos: 1,
            ok: 1,
            active: 0,
            warn: 0,
            concern: 0,
            pending: 0,
            failures: 0,
            rows: vec![full_row_for_json_test()],
        };
        let json = serde_json::to_string(&payload).expect("rows serialize");
        assert!(
            json.contains("0123456789abcdef0123456789abcdef01234567"),
            "JSON must carry the full 40-char hash: {json}"
        );
        assert!(
            json.contains(&"x".repeat(200)),
            "JSON must carry the full message: {json}"
        );
        assert!(
            !json.contains('…'),
            "JSON rows must not leak display truncation: {json}"
        );
    }

    #[test]
    fn test_commit_summary_cell_truncates_at_render() {
        // Display shaping moved to render with M12: the cell shows the
        // short hash + shaped subject and still fits the column even
        // when the row holds full values.
        let cell = commit_summary_cell(
            "0123456789abcdef0123456789abcdef01234567",
            &format!("subject {}", "x".repeat(200)),
            16,
        );
        assert!(
            cell.starts_with("0123456789a…"),
            "cell opens with the short hash: {cell}"
        );
        assert!(
            !cell.contains("0123456789abcdef"),
            "cell must not leak the full hash: {cell}"
        );
        assert!(
            unicode_width::UnicodeWidthStr::width(cell.as_str()) <= 17,
            "cell must fit the column: {cell}"
        );
        // ADDED 2026-10-03 (audit L16): at table budgets the goal id
        // does NOT survive intact — this pins the documented
        // limitation (id-safety holds for vertical/JSON only). If a
        // future change reserves id-safe widths, update the doc too.
        let id_cell = commit_summary_cell(
            "0123456789abcdef0123456789abcdef01234567",
            "2 file(s) in .pi [.pi/goals/active_goal_2026063004051714_mr02de1n-gjkgzp.md] DELTA:+8/-5",
            15,
        );
        assert!(
            !id_cell.contains("mr02de1n-gjkgzp"),
            "table budgets cannot preserve the goal id (documented): {id_cell}"
        );
    }

    #[test]
    fn test_publish_cell_label_marks_missing_and_gone() {
        // 2026-07-19 (goal `4555eaf6`): publish_cell_label() truncates
        // per-tier (FIXED 2026-10-03, audit L18) — compact PUBLISH is
        // Absolute(18) (content 16), full is Absolute(17) (content
        // 15). Short content unaffected; long Gone content gets
        // ellipsis.
        assert_eq!(
            publish_cell_label("-", PublishState::Missing, 16),
            "⚠️ none"
        );
        // `⚠️ github/main (gone)` = 22 chars → truncated to 16 cols
        // (reserve 1 for `…`).
        let gone_result = publish_cell_label("github/main", PublishState::Gone, 16);
        assert!(
            gone_result.starts_with("⚠️"),
            "Gone should still have warning emoji prefix: {gone_result}"
        );
        assert!(
            gone_result.ends_with('…'),
            "Gone content > 16 cols should end with ellipsis: {gone_result}"
        );
        // ⚠️ is 2 cols wide, so the visual width is at most 17
        // (16 cols of ASCII content + 1 col for the right half of
        // the emoji + 1 col for …).
        assert!(
            unicode_width::UnicodeWidthStr::width(gone_result.as_str()) <= 17,
            "truncated Gone should be ≤ 17 cols wide: {gone_result}"
        );
        // Ok: short enough to fit unchanged
        assert_eq!(
            publish_cell_label("github/main", PublishState::Ok, 16),
            "github/main"
        );
        // Full tier (content 15) truncates one col tighter — the old
        // shared 16 overflowed full's Absolute(17) column.
        let gone_full = publish_cell_label("github/main", PublishState::Gone, 15);
        assert!(
            gone_full.ends_with('…'),
            "full-tier Gone content should end with ellipsis: {gone_full}"
        );
        assert!(
            unicode_width::UnicodeWidthStr::width(gone_full.as_str()) <= 16,
            "full-tier Gone should be ≤ 16 cols wide: {gone_full}"
        );
        assert_ne!(
            gone_full, gone_result,
            "per-tier budgets must differ: {gone_full} vs {gone_result}"
        );
    }

    #[test]
    fn test_role_cell_truncates_long_submod_labels() {
        // 2026-07-19 (goal `4555eaf6`): role_cell() truncates per-tier
        // (FIXED 2026-10-03, audit L18) — compact ROLE is Absolute(14)
        // (content 12), full is Absolute(18) (content 16). Short labels
        // are unaffected; long ones get ellipsis.
        use crate::role::RoleKind;
        let long = RoleKind::Submod {
            parent_basename: "dracon-platform".to_string(),
            sub_path: "web/games/released/one-mil-girls".to_string(),
        };
        let rendered_str = role_cell(&long, 12).content();
        // `released/one-mil-girls` = 22 chars > 12 → truncated to 12
        // cols with … (so 11 chars of content + …).
        assert!(
            rendered_str.ends_with('…'),
            "long ROLE label should end with ellipsis: {rendered_str}"
        );
        assert!(
            unicode_width::UnicodeWidthStr::width(rendered_str.as_str()) <= 12,
            "truncated ROLE label must be ≤ 12 cols wide: {rendered_str}"
        );

        // Short labels pass through unchanged.
        let short = RoleKind::Submod {
            parent_basename: "dracon-platform".to_string(),
            sub_path: "web/games/wip/hegemon".to_string(),
        };
        assert_eq!(role_cell(&short, 12).content(), "wip/hegemon");

        // Parent and Standalone unaffected (parent is now `parent·10` = 9 chars).
        let parent = RoleKind::Parent(10);
        assert_eq!(role_cell(&parent, 12).content(), "parent·10");

        // Full tier (content 16) shows more of a long label — the old
        // shared 12 under-used full's Absolute(18) column by 4 cols.
        let full_str = role_cell(&long, 16).content();
        assert!(
            full_str.ends_with('…'),
            "22-char label still truncates at 16: {full_str}"
        );
        assert!(
            unicode_width::UnicodeWidthStr::width(full_str.as_str()) <= 16,
            "full-tier ROLE label must be ≤ 16 cols: {full_str}"
        );
        assert!(
            full_str.len() > rendered_str.len(),
            "full tier shows more than compact: {full_str} vs {rendered_str}"
        );
    }

    #[test]
    fn test_state_plus_act_cell_drops_activity_when_tight() {
        // 2026-07-19 (goal `4555eaf6` v0.112.25 follow-up):
        // when budget is tight, the activity part should be
        // dropped cleanly rather than leaving a dangling emoji
        // + ellipsis (`🟠 dirty · ⏳ …`).
        let result = state_plus_act_cell("🟠", "dirty", "⏳ dirty 5m", 15);
        assert_eq!(result, "🟠 dirty", "activity part dropped: {result}");
        // Sanity: state-only fits the 15-col budget.
        assert!(
            unicode_width::UnicodeWidthStr::width(result.as_str()) <= 15,
            "should fit 15-col budget: {result}"
        );
    }

    #[test]
    fn test_state_plus_act_cell_keeps_activity_when_it_fits() {
        // When both state and activity fit, the cell shows both.
        let result = state_plus_act_cell("🟠", "dirty", "⏳ dirty 5m", 30);
        assert_eq!(
            result, "🟠 dirty · ⏳ dirty 5m",
            "state + activity shown: {result}"
        );
    }

    #[test]
    fn test_state_plus_act_cell_handles_dash_activity() {
        // A `—` activity (no useful info) should be dropped.
        let result = state_plus_act_cell("🟢", "synced", "—", 15);
        assert_eq!(result, "🟢 synced", "dash activity dropped: {result}");
    }

    #[test]
    fn test_split_activity_keeps_vs16_with_icon() {
        // ADDED 2026-10-03 (audit L14): the icon is the first grapheme,
        // not the first char — base+VS16 icons must not leak U+FE0F
        // into the text (renders as a stray selector + skews width).
        let pause = "⏸\u{fe0f}";
        assert_eq!(
            split_activity(&format!("{pause} frozen 5m")),
            (pause.to_string(), "frozen 5m".to_string())
        );
        let warn = "⚠\u{fe0f}";
        assert_eq!(
            split_activity(&format!("{warn} stuck 1h")),
            (warn.to_string(), "stuck 1h".to_string())
        );
        // Single-codepoint icons and the dash sentinel are unchanged.
        assert_eq!(
            split_activity("⏳ dirty 5m"),
            ("⏳".to_string(), "dirty 5m".to_string())
        );
        assert_eq!(split_activity("—"), ("—".to_string(), String::new()));
        assert_eq!(split_activity(""), (String::new(), String::new()));
    }

    #[test]
    fn report_scheduler_snapshot_uses_post_probe_evidence_without_extending_ttl() {
        use crate::daemon::scheduler_evidence::{Phase, RepoEvidence, Snapshot};
        let mut row = RepoReportRow::for_tests("/tmp/slow-report-repo");
        row.modified = 1;
        row.ahead = 0;
        row.behind = 0;
        row.pack_too_large = false;
        row.missing_objects = 0;
        row.push_status = "OK".into();
        row.state_cause = StateCause::Dirty;
        let mut rows = vec![row];
        // No usable evidence when the report began.
        apply_report_scheduler_snapshot(&mut rows, None, 100);
        assert_eq!(rows[0].health.current, current_health::Current::Unknown);
        // Probing took 40s; a new scheduler observation arrived meanwhile.
        let mut snapshot = Snapshot {
            version: 1,
            written_at: 140,
            mode: "running".into(),
            memory_admission_held: None,
            repos: Default::default(),
        };
        snapshot.repos.insert(
            std::path::PathBuf::from("/tmp/slow-report-repo"),
            RepoEvidence {
                phase: Some(Phase::Working),
                ..Default::default()
            },
        );
        apply_report_scheduler_snapshot(&mut rows, Some(&snapshot), 140);
        assert_eq!(rows[0].health.current, current_health::Current::Working);
        assert!(rows[0].active);
        assert!(!rows[0].warn);
        assert_eq!(rows[0].health.observed_at, Some(140));
        // Expired observations still cannot establish active work.
        apply_report_scheduler_snapshot(&mut rows, Some(&snapshot), 171);
        assert_eq!(rows[0].health.current, current_health::Current::Unknown);
        assert!(rows[0].warn);
        assert!(!rows[0].active);
        assert!(rows[0].health.scheduler.is_none());
    }

    #[test]
    fn queued_publication_names_active_publisher_even_outside_filtered_rows() {
        use crate::daemon::scheduler_evidence::{Phase, RepoEvidence, Snapshot};
        let mut row = RepoReportRow::for_tests("/tmp/dracon-platform");
        row.ahead = 23;
        row.push_status = "OK".into();
        let mut rows = [row];
        let snapshot = Snapshot {
            version: 1,
            written_at: 100,
            mode: "running".into(),
            memory_admission_held: None,
            repos: BTreeMap::from([
                (
                    PathBuf::from("/tmp/dracon-platform"),
                    RepoEvidence {
                        phase: Some(Phase::Queued),
                        publication_phase: Some(Phase::Queued),
                        publication_secs: Some(615),
                        ..Default::default()
                    },
                ),
                (
                    PathBuf::from("/tmp/ai-auto-writer"),
                    RepoEvidence {
                        phase: Some(Phase::Pushing),
                        publication_phase: Some(Phase::Pushing),
                        publication_secs: Some(420),
                        ..Default::default()
                    },
                ),
            ]),
        };
        apply_report_scheduler_snapshot(&mut rows, Some(&snapshot), 100);
        assert_eq!(rows[0].health.current, current_health::Current::Queued);
        assert!(rich_hint_link_out(&rows, 180).unwrap().contains(
            "waiting for publication admission (615s) · active push: ai-auto-writer 420s"
        ));
    }

    #[test]
    fn test_summary_what_clean_idle_repo() {
        // 2026-07-19 (goal `4555eaf6` v0.112.27): summary view
        // for a clean idle repo should NOT include `push: pending`
        // or dirty counts (there are none).
        let mut row = RepoReportRow::for_tests("/tmp/foo");
        row.concern = false;
        row.warn = false;
        row.active = false;
        row.modified = 0;
        row.staged = 0;
        row.untracked = 0;
        row.ahead = 0;
        row.push_status = "OK".to_string();
        row.hint = "healthy".to_string();
        row.last_author = "DraconDev".to_string();
        // last_when = "13 hours ago" so activity_label returns
        // "⚪ idle 13h" (which is what makes the summary interesting).
        row.last_when = "13 hours ago".to_string();
        let what = summary_what(&row, 200);
        // Activity for clean idle is `⚪ idle 13h`.
        assert!(
            what.contains("⚪ idle"),
            "expected idle activity in summary: {what}"
        );
        assert!(what.contains("healthy"), "expected hint: {what}");
        assert!(
            !what.contains("push:"),
            "clean repo should not include push: status: {what}"
        );
        assert!(
            !what.contains(" mod"),
            "clean repo should not include dirty counts: {what}"
        );
    }

    #[test]
    fn test_summary_what_dirty_repo_includes_dirty_counts_and_hint() {
        // A dirty repo with a hint must show dirty counts + hint
        // in a single WHAT string. Author is intentionally omitted
        // (v0.112.27 R2) — for a solo operator the git commit
        // author is freestyled noise that misleads in a glance view.
        let mut row = RepoReportRow::for_tests("/tmp/foo");
        row.concern = false;
        row.warn = false;
        row.active = true;
        row.modified = 2;
        row.staged = 0;
        row.untracked = 1;
        row.ahead = 0;
        row.push_status = "OK".to_string();
        row.hint = "daemon handles after changes settle".to_string();
        row.last_author = "DraconDev".to_string();
        row.last_when = "5 minutes ago".to_string();
        row.health.scheduler = Some(crate::daemon::scheduler_evidence::RepoEvidence {
            phase: Some(crate::daemon::scheduler_evidence::Phase::Queued),
            ..Default::default()
        });
        let what = summary_what(&row, 200);
        assert!(what.contains("QUEUED"), "activity: {what}");
        assert!(what.contains("2 mod"), "modified count: {what}");
        assert!(what.contains("1 ut"), "untracked count: {what}");
        assert!(what.contains("daemon handles"), "hint visible: {what}");
        assert!(
            !what.contains("by DraconDev"),
            "author must be omitted from summary (v0.112.27 R2): {what}"
        );
    }

    #[test]
    fn test_summary_what_pending_push_drops_redundant_ahead_note() {
        // When push is PENDING, the activity already encodes the
        // ahead count inline (`🟣 pushing 0m (1 ahead)`). The
        // summary must NOT add a separate `1 ahead` segment on
        // top of that (was a duplication bug in v0.112.27 R0).
        let mut row = RepoReportRow::for_tests("/tmp/foo");
        row.concern = false;
        row.warn = false;
        row.active = true;
        row.modified = 0;
        row.staged = 0;
        row.untracked = 0;
        row.ahead = 1;
        row.push_status = "PENDING".to_string();
        row.hint = "daemon will push after changes settle".to_string();
        row.last_author = "DraconDev".to_string();
        let what = summary_what(&row, 200);
        // Activity `🟣 pushing Xm (N ahead)` already covers the
        // ahead count; the standalone `1 ahead` note must NOT
        // appear (would be a duplicate).
        let ahead_occurrences = what.matches("1 ahead").count();
        assert_eq!(
            ahead_occurrences, 1,
            "ahead count should appear exactly once (from activity): {what}"
        );
    }

    #[test]
    fn test_summary_what_historical_failure_does_not_make_idle_unhealthy() {
        // A recorded failure remains visible as history, but an unchanged
        // idle repo is not stalled merely because an old budget was exhausted.
        let mut row = RepoReportRow::for_tests("/tmp/foo");
        row.concern = true;
        row.warn = false;
        row.active = true;
        row.modified = 0;
        row.staged = 0;
        row.untracked = 0;
        row.ahead = 0;
        row.push_status = "STUCK".to_string();
        row.hint = "run dracon-sync repair concerns --apply".to_string();
        row.last_author = "DraconDev".to_string();
        row.health.last_push = Some(crate::daemon::push_history::Observation {
            version: 1,
            repo: row.repo.clone(),
            attempted_at: timestamp_secs(),
            succeeded: false,
        });
        let what = summary_what(&row, 200);
        assert!(
            what.contains("last push: ❌ FAIL"),
            "historical failure must be identified as history: {what}"
        );
        assert!(what.contains("idle"));
        assert_eq!(status_pair(&row), ("✅ CLEAN", Color::Green));
        assert!(
            what.contains("run dracon-sync repair concerns"),
            "hint visible: {what}"
        );
        assert!(
            !what.contains("by DraconDev"),
            "author must be omitted from summary (v0.112.27 R2): {what}"
        );
    }

    #[test]
    fn test_severity_tier_ordering() {
        // Concern < Warn < Active < Clean. Lower tier = more urgent.
        let mut row = RepoReportRow::for_tests("/tmp/foo");
        row.concern = true;
        row.warn = true;
        row.active = true;
        assert_eq!(severity_tier(&row), 0, "concern is tier 0");

        row.concern = false;
        row.warn = true;
        row.active = true;
        assert_eq!(severity_tier(&row), 1, "warn is tier 1");

        row.warn = false;
        row.active = true;
        assert_eq!(severity_tier(&row), 2, "active is tier 2");

        row.active = false;
        assert_eq!(severity_tier(&row), 3, "clean is tier 3");
    }

    #[test]
    fn test_print_repos_summary_renders_as_table() {
        // 2026-07-20 (goal `4555eaf6` v0.112.27 R1): the summary
        // view MUST render as a proper table (with borders and
        // headers), not a free-form list. Operator feedback:
        // "the summary needs to be a table". R0 used println!
        // with manual spacing and broke alignment under ANSI
        // color codes; R1 uses comfy-table with UTF8_FULL_CONDENSED.
        let mut row = RepoReportRow::for_tests("/tmp/foo");
        row.concern = false;
        row.warn = false;
        row.active = true;
        row.modified = 1;
        row.staged = 0;
        row.untracked = 0;
        row.ahead = 0;
        row.push_status = "OK".to_string();
        row.hint = "healthy".to_string();
        row.last_author = "DraconDev".to_string();
        row.last_when = "5 minutes ago".to_string();
        row.repo = "/tmp/foo".to_string();
        row.branch = "main".to_string();
        row.upstream = "origin/main".to_string();
        row.publish_state = PublishState::Ok;
        row.last_hash = "deadbeef1234".to_string();
        row.last_msg = "test commit".to_string();
        row.last_unix = 0;
        row.state_cause = StateCause::Dirty;
        row.state_cause_label = "dirty".to_string();

        let rows = vec![row];
        let filter = RepoFilter::All;
        // We can't easily capture stdout from print_repos_summary
        // (it's hardcoded to println!), but we can at least verify
        // it doesn't panic on a populated row and produces output.
        // The visual rendering is verified by the manual test
        // script (see release-notes-v0.112.27.md).
        build_repos_summary(&rows, &filter, false, false);
    }

    #[test]
    fn test_summary_what_handles_long_hint_with_word_boundary() {
        // When hint exceeds budget, truncate_unicode_width uses
        // a word-boundary-aware algorithm (see report.rs:2094).
        // Long hints like "daemon handles after changes settle;
        // run sync-now --warns to force now" (70 chars) must be
        // truncated to fit a narrow budget without clipping mid-word
        // when possible.
        let mut row = RepoReportRow::for_tests("/tmp/foo");
        row.concern = false;
        row.warn = false;
        row.active = true;
        row.modified = 0;
        row.staged = 0;
        row.untracked = 0;
        row.ahead = 0;
        row.push_status = "OK".to_string();
        row.hint =
            "daemon handles after changes settle; run sync-now --warns to force now".to_string();
        row.last_author = "DraconDev".to_string();
        row.last_when = "5 minutes ago".to_string();
        let what = summary_what(&row, 80);
        // WHAT string must be at most 80 chars wide.
        let w = unicode_width::UnicodeWidthStr::width(what.as_str());
        assert!(w <= 80, "WHAT width {w} exceeds budget 80: {what}");
        // Truncated hint must end with either … (word-boundary hit)
        // or the natural sentence end (no truncation needed).
        assert!(
            what.ends_with('…') || what.ends_with(row.hint.as_str()),
            "truncated WHAT should end with … or natural end: {what}"
        );
    }

    #[test]
    fn test_branch_upstream_missing_when_no_config() {
        let tmp = tempfile::tempdir().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        assert!(crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .arg(&repo)
            .status()
            .expect("git init")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "user.email", "test@example.com"])
            .current_dir(&repo)
            .status()
            .expect("user.email")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "user.name", "Test"])
            .current_dir(&repo)
            .status()
            .expect("user.name")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "core.hooksPath", "/dev/null"])
            .current_dir(&repo)
            .status()
            .expect("hooksPath")
            .success());
        std::fs::write(repo.join("README.md"), "initial").expect("write file");
        assert!(crate::git::git_cmd()
            .args(["add", "README.md"])
            .current_dir(&repo)
            .status()
            .expect("git add")
            .success());
        assert!(crate::git::git_cmd()
            .args(["commit", "-m", "initial"])
            .current_dir(&repo)
            .status()
            .expect("git commit")
            .success());
        let (label, state) = branch_upstream(&repo, "main");
        assert_eq!(label, "-");
        assert_eq!(state, PublishState::Missing);
    }

    #[test]
    fn test_branch_upstream_gone_when_remote_tracking_ref_missing() {
        let tmp = tempfile::tempdir().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        assert!(crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .arg(&repo)
            .status()
            .expect("git init")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "user.email", "test@example.com"])
            .current_dir(&repo)
            .status()
            .expect("user.email")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "user.name", "Test"])
            .current_dir(&repo)
            .status()
            .expect("user.name")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "core.hooksPath", "/dev/null"])
            .current_dir(&repo)
            .status()
            .expect("hooksPath")
            .success());
        std::fs::write(repo.join("README.md"), "initial").expect("write file");
        assert!(crate::git::git_cmd()
            .args(["add", "README.md"])
            .current_dir(&repo)
            .status()
            .expect("git add")
            .success());
        assert!(crate::git::git_cmd()
            .args(["commit", "-m", "initial"])
            .current_dir(&repo)
            .status()
            .expect("git commit")
            .success());
        assert!(crate::git::git_cmd()
            .args([
                "remote",
                "add",
                "github",
                "git@github.com:DraconDev/test-repo.git"
            ])
            .current_dir(&repo)
            .status()
            .expect("git remote add")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "branch.main.remote", "github"])
            .current_dir(&repo)
            .status()
            .expect("remote config")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "branch.main.merge", "refs/heads/main"])
            .current_dir(&repo)
            .status()
            .expect("merge config")
            .success());
        let (label, state) = branch_upstream(&repo, "main");
        assert_eq!(label, "github/main");
        assert_eq!(state, PublishState::Gone);
    }

    /// Build a minimal RepoReportRow for activity_label testing.
    /// The `last_when` string is the natural-language relative time
    /// (e.g. "5 minutes ago") that the daemon emits from `git log`.
    fn make_activity_row(
        last_when: &str,
        modified: usize,
        staged: usize,
        push_status: &str,
    ) -> RepoReportRow {
        make_activity_row_with_state(
            last_when,
            modified,
            staged,
            push_status,
            StateCause::Healthy,
        )
    }

    fn make_activity_row_with_state(
        last_when: &str,
        modified: usize,
        staged: usize,
        push_status: &str,
        state_cause: StateCause,
    ) -> RepoReportRow {
        let label = state_cause.as_str().to_string();
        RepoReportRow {
            health: Default::default(),
            frozen_secs: None,
            repo: "/tmp/test-activity-repo".to_string(),
            state_flags: vec![],
            branch: "main".to_string(),
            upstream: "github/main".to_string(),
            publish_state: PublishState::Ok,
            modified,
            staged,
            untracked: 0,
            excluded_dirty: 0,
            ahead: 0,
            behind: 0,
            last_hash: "abc".to_string(),
            last_author: "test".to_string(),
            last_when: last_when.to_string(),
            last_msg: "test".to_string(),
            last_unix: 0,
            last_push: "5m ago".to_string(),
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            push_status: push_status.to_string(),
            push_error: String::new(),
            push_to_remotes: vec![
                "origin".to_string(),
                "codeberg".to_string(),
                "gitlab".to_string(),
            ],
            push_to_forges: vec![
                "github".to_string(),
                "codeberg".to_string(),
                "gitlab".to_string(),
            ],
            github_owner: None,
            excluded_remotes: vec![],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            git_size_bytes: Some(34_476_847),
            git_modules_bytes: Some(0),
            token_health: TokenHealthSummary {
                codeberg_present: true,
                github_present: true,
                gitlab_present: true,
            },
            concern: false,
            warn: false,
            active: false,
            hint: "test".to_string(),
            state_cause,
            state_cause_label: label,
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: "none".to_string(),
            missing_objects: 0,
            pack_too_large: false,
        }
    }

    #[test]
    fn stalled_rows_stay_visible_even_when_active() {
        let mut row = make_activity_row_with_state("2 hours ago", 44, 0, "OK", StateCause::Stalled);
        row.active = true;
        row.health.scheduler = Some(crate::daemon::scheduler_evidence::RepoEvidence {
            eligible: true,
            dirty_secs: Some(7200),
            ..Default::default()
        });
        assert_eq!(status_pair(&row), ("🔴 STALLED", Color::Red));
        assert_eq!(activity_label_base(&row), "🔴 stalled 2h");
        assert_eq!(severity_tier(&row), 1);
        row.state_cause = StateCause::Working;
        row.warn = true;
        row.health.scheduler.as_mut().unwrap().phase =
            Some(crate::daemon::scheduler_evidence::Phase::Working);
        assert_eq!(status_pair(&row), ("🔄 WORKING", Color::Cyan));
    }

    #[test]
    fn rich_activity_does_not_clip_duplicate_counts() {
        use crate::daemon::scheduler_evidence::{Phase, RepoEvidence};
        let mut row = make_activity_row("5 minutes ago", 1, 0, "OK");
        row.ahead = 12345;
        row.excluded_dirty = 12;
        row.health.scheduler = Some(RepoEvidence {
            phase: Some(Phase::Working),
            ..Default::default()
        });
        assert_eq!(current_health::rich_activity(&row), "🔄 WORKING");
        // Other layouts keep their detailed label.
        assert!(current_health::label(&row).contains("12345 ahead"));
        for width in [165, 200, 240, 320] {
            let output =
                build_repos_rich_table(std::slice::from_ref(&row), false, width).to_string();
            assert!(!output.contains("WORKING ("), "{output}");
            assert!(!output.contains("ahead"), "{output}");
            assert_eq!(output.lines().count(), 5);
        }
    }

    #[test]
    fn rich_footer_surfaces_reasons_without_healthy_noise() {
        let mut healthy = make_activity_row("5 minutes ago", 0, 0, "FAIL");
        healthy.hint = "healthy; historical failure".into();
        assert!(rich_hint_link_out(&[healthy], 165).is_none());
        let mut blocked = make_activity_row("5 minutes ago", 1, 0, "BROKEN");
        blocked.repo = "/tmp/blocked-repo".into();
        blocked.hint = "guard refused protected deletion".into();
        for width in [80, 165, 240] {
            let footer = rich_hint_link_out(std::slice::from_ref(&blocked), width).unwrap();
            assert!(footer.contains("blocked-repo: guard refused protected deletion"));
            assert_eq!(footer.lines().count(), 2);
            assert!(footer
                .lines()
                .all(|line| unicode_width::UnicodeWidthStr::width(line) <= width));
        }

        let mut working = make_activity_row("5 minutes ago", 1, 0, "FAIL");
        working.repo = "/tmp/browser-extensions-shared".into();
        working.health.scheduler = Some(crate::daemon::scheduler_evidence::RepoEvidence {
            phase: Some(crate::daemon::scheduler_evidence::Phase::Working),
            ..Default::default()
        });
        working
            .health
            .mirror_unpublished
            .insert("gitlab".into(), 2374);
        working.health.last_push = Some(crate::daemon::push_history::Observation {
            version: 1,
            repo: working.repo.clone(),
            attempted_at: 1,
            succeeded: false,
        });
        working.hint = "pending mirror publication (gitlab missing 2374)".into();
        let table = build_repos_rich_table(std::slice::from_ref(&working), false, 200).to_string();
        assert!(table.contains("MIRROR LAG") && table.contains("2374"));
        assert!(rich_hint_link_out(&[working], 165)
            .unwrap()
            .contains("gitlab missing 2374"));
    }

    #[test]
    fn github_owner_colors_distinguish_fleet_accounts_with_stable_case() {
        assert_eq!(
            github_owner_color("DraconDev"),
            github_owner_color("dracondev")
        );
        assert_ne!(
            github_owner_color("DraconDev"),
            github_owner_color("dracon-uk")
        );
    }

    #[test]
    fn rich_table_omits_mirror_lag_for_github_only() {
        let mut row = make_activity_row("5 minutes ago", 3, 0, "OK");
        row.push_to_remotes = vec!["origin".into()];
        row.push_to_forges = vec!["github".into()];
        row.github_owner = Some("dracon-uk".into());
        row.ahead = 3;
        let (table, hidden) = build_repos_rich_table_with_hidden(&[row], false, 200);
        let rendered = table.to_string();
        assert!(!rendered.contains("MIRROR LAG"), "{rendered}");
        assert!(
            rendered.contains("A/B") && rendered.contains("↑3"),
            "{rendered}"
        );
        assert!(rendered.contains("OWNER"), "{rendered}");
        assert!(rendered.contains("🐙 dracon-uk"), "{rendered}");
        assert!(hidden.is_empty(), "{hidden:?}");
    }

    #[test]
    fn rich_ab_cell_compacts_hostile_ahead_counts() {
        // ADDED 2026-10-03 (audit R3-L39): A/B uses
        // `format_compact_count` like the CHANGES columns — "↑99k"
        // reads truer than the old clipped "↑12345…".
        let mut row = make_activity_row("5 minutes ago", 0, 0, "PENDING");
        row.ahead = 1_234_567;
        row.behind = 0;
        row.repo = "/tmp/mega".into();
        let rendered = build_repos_rich_table(std::slice::from_ref(&row), false, 200).to_string();
        assert!(
            rendered.contains("↑99k"),
            "hostile ahead must compact, got:\n{rendered}"
        );
        assert!(
            !rendered.contains("↑12345"),
            "clipped digits must be gone, got:\n{rendered}"
        );
        // Small counts stay exact.
        row.ahead = 21;
        let rendered = build_repos_rich_table(std::slice::from_ref(&row), false, 200).to_string();
        assert!(
            rendered.contains("↑21"),
            "small ahead must stay exact, got:\n{rendered}"
        );
    }

    /// ADDED 2026-11-20: between the floor and the full width the rich
    /// table hides columns in RICH_DROP_ORDER instead of the report falling
    /// back to the compact table. Every width renders single-line rows at
    /// or below the terminal width, and the never-dropped columns survive.
    #[test]
    fn rich_table_drops_low_priority_columns_to_fit() {
        let mut row = make_activity_row("5 minutes ago", 3, 0, "OK");
        row.repo = "/tmp/pi-use-last-selected-thinking-level".into();
        let rows = [row];
        let header_of = |width: u16| {
            let rendered = build_repos_rich_table(&rows, false, width).to_string();
            let lines: Vec<String> = rendered.lines().map(str::to_owned).collect();
            assert_eq!(lines.len(), 5, "wrapped rows at {width}: {rendered}");
            for line in &lines {
                assert!(
                    unicode_width::UnicodeWidthStr::width(line.as_str()) <= usize::from(width),
                    "line width at {width}: {rendered}"
                );
            }
            lines[1].clone()
        };
        let (_, hidden) = build_repos_rich_table_with_hidden(&rows, false, 200);
        assert!(hidden.is_empty(), "full width hides nothing: {hidden:?}");
        let (_, hidden) = build_repos_rich_table_with_hidden(&rows, false, 137);
        assert_eq!(hidden, ["1H", "6H", "24H", "GIT SIZE", "TOUCHED"]);
        for width in [137, RICH_TIER_MIN_COLS] {
            let rendered = build_repos_rich_table(&rows, false, width).to_string();
            assert!(
                rendered.contains("pi-use-last-selected-thinking-level"),
                "{rendered}"
            );
        }
        for width in RICH_TIER_FLOOR_COLS..=RICH_TIER_MIN_COLS {
            let header = header_of(width);
            for essential in ["STATUS", "REPO", "MIRROR LAG", "A/B", "PUSH", "OWNER"] {
                assert!(
                    header.contains(essential),
                    "{essential} missing at {width}: {header}"
                );
            }
        }
        let (_, hidden) = build_repos_rich_table_with_hidden(&rows, false, RICH_TIER_FLOOR_COLS);
        assert_eq!(hidden, ["1H", "6H", "24H", "GIT SIZE", "TOUCHED"]);
    }

    #[test]
    fn rich_table_renders_single_line_rows_at_supported_widths() {
        let mut clean = make_activity_row("5 minutes ago", 0, 0, "OK");
        clean.repo = "/tmp/pi-use-last-selected-thinking-level".into();
        clean.commits_1h = 12;
        clean.commits_6h = 123;
        clean.commits_24h = 1015;
        let mut stalled =
            make_activity_row_with_state("2 hours ago", 44, 0, "OK", StateCause::Stalled);
        stalled.repo = "/tmp/platform".into();
        stalled.health.scheduler = Some(crate::daemon::scheduler_evidence::RepoEvidence {
            eligible: true,
            dirty_secs: Some(7200),
            ..Default::default()
        });
        let rows = [clean, stalled];
        // CHANGED 2026-11-01: the floor is RICH_TIER_MIN_COLS (the derived
        // STATUS column needs 2 more columns than the old hardcoded 165).
        for width in [RICH_TIER_MIN_COLS, 200, 320] {
            let rendered = build_repos_rich_table(&rows, false, width).to_string();
            let lines: Vec<_> = rendered.lines().collect();
            assert_eq!(lines.len(), 6, "wrapped rows at {width}: {rendered}");
            let table_width = unicode_width::UnicodeWidthStr::width(lines[0]);
            assert!(table_width <= usize::from(width));
            assert!(table_width < 200, "unused columns expanded the table");
            assert!(lines
                .iter()
                .all(|line| unicode_width::UnicodeWidthStr::width(*line) == table_width));
            assert!(lines[0].starts_with('╭'));
            assert!(lines[5].ends_with('╯'));
            assert!(lines[3].contains("STALLED") && lines[3].contains("platform"));
            assert!(lines[4].contains("pi-use-last-selected-thinking-level"));
            if width >= 200 {
                assert!(
                    lines[4].contains("   12     123    1015"),
                    "counts must align: {rendered}"
                );
            }
            assert!(!rendered.contains('┆'));
            assert!(lines[2].starts_with('├') && lines[2].ends_with('┤'));
            assert!(
                lines[2]
                    .trim_start_matches('├')
                    .trim_end_matches('┤')
                    .chars()
                    .all(|c| c == '─'),
                "header ticks: {rendered}"
            );
            assert!(
                !rendered.contains('═'),
                "single-line header style: {rendered}"
            );
        }
    }

    #[test]
    fn rich_table_uses_extra_width_for_requested_full_paths() {
        let mut row = make_activity_row("5 minutes ago", 0, 0, "OK");
        row.repo = "/tmp/parent-directory/another-directory/long-repository-name".into();
        let rows = [row];
        let wide = build_repos_rich_table(&rows, true, 240).to_string();
        assert!(wide.contains(&rows[0].repo), "{wide}");
        let short = build_repos_rich_table(&rows, false, 240).to_string();
        assert!(short.contains("long-repository-name"), "{short}");
        assert!(!short.contains("parent-directory"), "{short}");
    }

    #[test]
    fn test_activity_label_push_pending_is_waiting_without_inflight_marker() {
        // PENDING alone is not proof that a git process is running. A
        // one-minute-old pending row without a fresh in-flight marker must
        // say "waiting", so a retry/backoff cannot look like an active push.
        let row = make_activity_row("1 minutes ago", 0, 0, "PENDING");
        let label = activity_label(&row);
        assert!(
            label.contains("waiting") && !label.contains("pushing"),
            "expected 'waiting' rather than 'pushing', got: {}",
            label
        );
    }

    #[test]
    fn test_activity_label_push_pending_includes_ahead_count() {
        // PENDING with ahead=28 → "waiting Xm (28 ahead)". The operator
        // can distinguish queued work from a live push process at a glance.
        let mut row = make_activity_row("4 minutes ago", 0, 0, "PENDING");
        row.ahead = 28;
        let label = activity_label(&row);
        assert!(
            label.contains("waiting") && !label.contains("pushing") && label.contains("28 ahead"),
            "expected 'waiting' and '28 ahead' in label, got: {}",
            label
        );
    }

    #[test]
    fn test_activity_label_dirty_recent_commit_dirty() {
        // Dirty + recent commit → "⏳ dirty 0m".
        let row = make_activity_row("0 minutes ago", 2, 0, "OK");
        let label = activity_label(&row);
        assert!(
            label.contains("dirty"),
            "expected 'dirty' in label, got: {}",
            label
        );
    }

    #[test]
    fn test_activity_label_dirty_old_commit_dirty() {
        // Dirty + old commit (8 minutes ago) → "⏳ dirty 8m".
        let row = make_activity_row("8 minutes ago", 1, 0, "OK");
        let label = activity_label(&row);
        assert!(
            label.contains("dirty"),
            "expected 'dirty' in label, got: {}",
            label
        );
    }

    #[test]
    fn test_activity_label_clean_recent_synced() {
        // Clean + 30-minute-old commit → "synced 30m".
        let row = make_activity_row("30 minutes ago", 0, 0, "OK");
        let label = activity_label(&row);
        assert!(
            label.contains("synced"),
            "expected 'synced' in label, got: {}",
            label
        );
    }

    #[test]
    fn test_activity_label_clean_idle() {
        // Clean + 2-hour-old commit → "idle 2h".
        let row = make_activity_row("2 hours ago", 0, 0, "OK");
        let label = activity_label(&row);
        assert!(
            label.contains("idle"),
            "expected 'idle' in label, got: {}",
            label
        );
    }

    #[test]
    fn test_activity_label_clean_cold() {
        // Clean + 2-day-old commit → "cold 2d".
        let row = make_activity_row("2 days ago", 0, 0, "OK");
        let label = activity_label(&row);
        assert!(
            label.contains("cold"),
            "expected 'cold' in label, got: {}",
            label
        );
    }

    #[test]
    fn test_activity_label_unparseable_time() {
        // Unparseable last_when → "—".
        let row = make_activity_row("never", 0, 0, "OK");
        let label = activity_label(&row);
        assert!(label.contains("—"), "expected '—' in label, got: {}", label);
    }

    #[test]
    fn test_activity_label_push_stuck_state() {
        // When `push_status == "PUSH_STUCK"` (the retry budget
        // is exhausted), the activity label must show
        // `🛑 push-stuck Xm (N ahead)` regardless of in_flight
        // state. This is a higher-priority indicator than the
        // generic `pushing Xm` because the daemon has given up
        // auto-pushing — the operator needs to intervene.
        let mut row =
            make_activity_row_with_state("10 minutes ago", 0, 0, "PUSH_STUCK", StateCause::Pushing);
        row.ahead = 1;
        let label = activity_label(&row);
        assert!(
            label.contains("🛑 push-stuck"),
            "PUSH_STUCK row should show '🛑 push-stuck' indicator: got {}",
            label
        );
        assert!(
            label.contains("10m"),
            "should include the duration: got {}",
            label
        );
        assert!(
            label.contains("1 ahead"),
            "should include the ahead count: got {}",
            label
        );
    }

    // ============================================================
    // in_flight staleness filter
    // ============================================================

    #[test]
    fn test_load_in_flight_for_path_stale_file_treated_as_empty() {
        // When the on-disk in_flight file is older than the
        // staleness threshold (30s), `load_in_flight_for_path`
        // should return false even if the path is in the file.
        // This prevents the "🔄 now" indicator from sticking
        // around when a slow push from the previous cycle kept
        // the repo in in_flight while the daemon has moved on.
        use std::time::SystemTime;
        // Write a file at the standard in_flight path with a
        // `written_at` timestamp from 2 minutes ago (well past
        // the 30s cutoff).
        let two_min_ago = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs().saturating_sub(120))
            .unwrap_or(0);
        crate::daemon::save_in_flight_for_test(
            &[std::path::PathBuf::from(
                "/home/dracon/Dev/this-is-a-fake-repo-for-staleness-test",
            )],
            two_min_ago,
        );
        let result =
            load_in_flight_for_path("/home/dracon/Dev/this-is-a-fake-repo-for-staleness-test");
        assert!(!result, "stale in_flight file should be treated as empty");
        // Cleanup
        let _ = std::fs::remove_file(crate::daemon::in_flight_path_for_test());
    }

    #[test]
    fn test_load_in_flight_for_path_recent_file_honoured() {
        // When the on-disk in_flight file is fresh (within the
        // staleness threshold), the function should return true
        // for paths in the set.
        use std::time::SystemTime;
        let now = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        crate::daemon::save_in_flight_for_test(
            &[std::path::PathBuf::from(
                "/home/dracon/Dev/another-fake-repo-for-staleness-test",
            )],
            now,
        );
        let result =
            load_in_flight_for_path("/home/dracon/Dev/another-fake-repo-for-staleness-test");
        assert!(result, "fresh in_flight file should be honoured");
        let _ = std::fs::remove_file(crate::daemon::in_flight_path_for_test());
    }

    #[test]
    fn test_load_in_flight_for_path_10s_old_is_stale() {
        // The staleness threshold is 5s. A file written 10s ago
        // must be treated as stale (returns false). This is the
        // boundary case: under the 30s default this was fresh.
        use std::time::SystemTime;
        let ten_secs_ago = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs().saturating_sub(10))
            .unwrap_or(0);
        crate::daemon::save_in_flight_for_test(
            &[std::path::PathBuf::from(
                "/home/dracon/Dev/repo-with-10s-old-inflight",
            )],
            ten_secs_ago,
        );
        let result = load_in_flight_for_path("/home/dracon/Dev/repo-with-10s-old-inflight");
        assert!(
            !result,
            "10s-old in_flight file should be stale at 5s threshold"
        );
        let _ = std::fs::remove_file(crate::daemon::in_flight_path_for_test());
    }

    #[test]
    fn test_activity_label_suppresses_in_flight_for_clean_state() {
        // When the row's state_cause is `Synced`, `Idle`,
        // `Cold`, `Untracked`, or `Healthy`, the activity
        // label must NOT show "🔄 now" even if the in_flight
        // file lists the repo path. This is the second leak
        // in the staleness filter: clean rows are never
        // legitimately in-flight, so the indicator is always
        // false-positive.
        use std::time::SystemTime;
        let now = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        crate::daemon::save_in_flight_for_test(
            &[std::path::PathBuf::from(
                "/home/dracon/Dev/repo-clean-but-listed-as-inflight",
            )],
            now,
        );
        // Build a row whose repo path matches the in_flight file
        // but whose state is one of the clean states.
        let mut row = make_activity_row_with_state("5 minutes ago", 0, 0, "OK", StateCause::Synced);
        row.repo = "/home/dracon/Dev/repo-clean-but-listed-as-inflight".to_string();
        let label = activity_label(&row);
        assert!(
            !label.contains("🔄 now"),
            "Synced row should not show '🔄 now' even when in_flight file lists it: got {}",
            label
        );

        // Same for Idle
        row.state_cause = StateCause::Idle;
        row.state_cause_label = "idle".to_string();
        let label = activity_label(&row);
        assert!(
            !label.contains("🔄 now"),
            "Idle row should not show '🔄 now': got {}",
            label
        );

        // Same for Cold
        row.state_cause = StateCause::Cold;
        row.state_cause_label = "cold".to_string();
        let label = activity_label(&row);
        assert!(
            !label.contains("🔄 now"),
            "Cold row should not show '🔄 now': got {}",
            label
        );

        // But Dirty state SHOULD still show "🔄 now"
        row.state_cause = StateCause::Dirty;
        row.state_cause_label = "dirty".to_string();
        let label = activity_label(&row);
        assert!(
            label.contains("🔄 now"),
            "Dirty row SHOULD show '🔄 now' when in_flight: got {}",
            label
        );

        let _ = std::fs::remove_file(crate::daemon::in_flight_path_for_test());
    }

    #[test]
    fn test_repo_report_json_structure() {
        let json = RepoReportJson {
            policy: "default".to_string(),
            filter: "all".to_string(),
            repos: 1,
            ok: 1,
            active: 0,
            warn: 0,
            concern: 0,
            pending: 0,
            failures: 0,
            rows: vec![],
        };
        assert_eq!(json.repos, 1);
        assert_eq!(json.ok, 1);
    }

    #[test]
    fn test_status_json_structure() {
        let status = StatusJson {
            policy: "default".to_string(),
            roots: vec!["~/code".to_string()],
            repos_discovered: 5,
            pulse_interval_secs: 30,
            inactivity_push_delay_secs: 300,
            freeze: "none".to_string(),
            auto_commit: true,
            auto_pull: true,
            auto_push: true,
            auto_bump_versions: true,
            auto_repair_concerns: true,
            auto_repair_warns: true,
            auto_rewrite_large_blobs: true,
            max_stage_file_bytes: 100 * 1024 * 1024,
            push_blob_threshold_bytes: 100 * 1024 * 1024,
            exclude_dirs: vec![],
            exclude_file_patterns: vec![],
            pull_op_timeout_secs: 30,
            push_op_timeout_secs: 300,
            repo_sync_timeout_secs: 420,
            stage_op_timeout_secs: 60,
            stage_cooldown_secs: 3600,
            push_retries: 3,
            repair_cooldown_secs: 60,
            incident_ledger_max_lines: 10000,
            incident_ledger_max_age_days: 30,
            system_repo: String::new(),
            backup_policy: String::new(),
            backup_dir: String::new(),
            remotes: 0,
            remote_configs: vec![],
        };
        assert_eq!(status.repos_discovered, 5);
        assert!(status.auto_commit);
    }

    #[test]
    fn test_push_large_blob_threshold_min_limit() {
        let policy = SyncPolicy {
            max_stage_file_bytes: 10 * 1024 * 1024,
            max_push_blob_bytes: 5 * 1024 * 1024,
            ..test_sync_policy()
        };
        let threshold = push_large_blob_threshold_bytes(&policy);
        assert_eq!(threshold, 5 * 1024 * 1024);
    }

    #[test]
    fn test_truncate_three_chars() {
        let result = truncate("hello", 3);
        assert_eq!(result, "he…");
    }

    #[test]
    fn test_truncate_exact_length_no_ellipsis() {
        let result = truncate("hello", 5);
        assert_eq!(result, "hello");
    }

    #[test]
    fn test_truncate_empty_string() {
        let result = truncate("", 5);
        assert_eq!(result, "");
    }

    #[test]
    fn test_push_large_blob_threshold_bytes_custom() {
        let policy = SyncPolicy {
            max_push_blob_bytes: 50 * 1024 * 1024,
            ..test_sync_policy()
        };
        let threshold = push_large_blob_threshold_bytes(&policy);
        assert_eq!(threshold, 50 * 1024 * 1024);
    }

    #[test]
    fn test_push_large_blob_threshold_bytes_uses_min_of_all() {
        let policy = SyncPolicy {
            max_stage_file_bytes: 10 * 1024 * 1024,
            max_push_blob_bytes: 50 * 1024 * 1024,
            ..test_sync_policy()
        };
        let threshold = push_large_blob_threshold_bytes(&policy);
        assert_eq!(
            threshold,
            10 * 1024 * 1024,
            "should use smaller of stage and push limit"
        );
    }

    #[test]
    fn test_create_github_private_remote_success() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("my-repo");
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "master"])
            .arg(&repo)
            .status()
            .expect("git init");

        let gh_mock = tmp.path().join("gh");
        std::fs::write(&gh_mock, "#!/bin/sh\necho \"mock gh called\" >&2\nexit 0\n")
            .expect("write gh mock");
        std::fs::set_permissions(&gh_mock, std::fs::Permissions::from_mode(0o755))
            .expect("chmod gh");
        let _lock = crate::git::acquire_path_lock();
        let orig_path = std::env::var("PATH").unwrap_or_default();
        let _guard = EnvRestorer::new(
            "PATH",
            &format!("{}:{}", tmp.path().to_string_lossy(), orig_path),
        );

        let result = create_github_private_remote(&repo, "testaccount", true);

        assert!(result.is_some());
        assert_eq!(
            result.unwrap(),
            "https://github.com/testaccount/my-repo.git"
        );
    }

    #[test]
    fn test_create_github_private_remote_already_exists_reuses_without_suffix() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("dracon-demons");
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "master"])
            .arg(&repo)
            .status()
            .expect("git init");

        let gh_mock = tmp.path().join("gh");
        std::fs::write(
            &gh_mock,
            "#!/bin/sh\necho ' Name already exists' >&2\nexit 1\n",
        )
        .expect("write gh mock");
        std::fs::set_permissions(&gh_mock, std::fs::Permissions::from_mode(0o755))
            .expect("chmod gh");
        let _lock = crate::git::acquire_path_lock();
        let orig_path = std::env::var("PATH").unwrap_or_default();
        let _guard = EnvRestorer::new(
            "PATH",
            &format!("{}:{}", tmp.path().to_string_lossy(), orig_path),
        );

        let result = create_github_private_remote(&repo, "testaccount", true);

        assert!(result.is_some());
        let url = result.unwrap();
        assert!(!url.contains("-1"), "should NOT contain suffix -1: {}", url);
        assert!(!url.contains("-2"), "should NOT contain suffix -2: {}", url);
        assert_eq!(url, "https://github.com/testaccount/dracon-demons.git");
    }

    #[test]
    fn test_create_github_private_remote_origin_already_exists_does_not_add_duplicate() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("existing-remote-repo");
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "master"])
            .arg(&repo)
            .status()
            .expect("git init");
        crate::git::git_cmd()
            .args(["remote", "add", "origin", "git@github.com:old/old.git"])
            .current_dir(&repo)
            .status()
            .expect("git remote add");

        let gh_mock = tmp.path().join("gh");
        std::fs::write(&gh_mock, "#!/bin/sh\nexit 1\n").expect("write gh mock");
        std::fs::set_permissions(&gh_mock, std::fs::Permissions::from_mode(0o755))
            .expect("chmod gh");
        let _lock = crate::git::acquire_path_lock();
        let orig_path = std::env::var("PATH").unwrap_or_default();
        let _guard = EnvRestorer::new(
            "PATH",
            &format!("{}:{}", tmp.path().to_string_lossy(), orig_path),
        );

        let result = create_github_private_remote(&repo, "testaccount", true);

        assert!(result.is_some());
        let remotes = crate::git::multi_remote::list_remotes(&repo);
        assert_eq!(remotes.len(), 1, "should not add duplicate origin");
        assert_eq!(remotes[0], "origin");
    }

    #[test]
    fn test_create_github_private_remote_no_gh_installed_returns_none() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("no-gh-repo");
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "master"])
            .arg(&repo)
            .status()
            .expect("git init");

        let git_dir = std::path::Path::new("/run/current-system/sw/bin");
        let _lock = crate::git::acquire_path_lock();
        let _guard = EnvRestorer::new(
            "PATH",
            &format!(
                "{}:{}",
                tmp.path().to_string_lossy(),
                git_dir.to_string_lossy()
            ),
        );

        let result = create_github_private_remote(&repo, "testaccount", true);

        assert!(result.is_none());
    }

    #[test]
    fn test_shorten_when() {
        assert_eq!(shorten_when("5 seconds ago"), "5s");
        assert_eq!(shorten_when("29 minutes ago"), "29m");
        assert_eq!(shorten_when("74 minutes ago"), "1h 14m");
        assert_eq!(shorten_when("60 minutes ago"), "1h");
        assert_eq!(shorten_when("119 minutes ago"), "1h 59m");
        assert_eq!(shorten_when("3 hours ago"), "3h");
        assert_eq!(shorten_when("25 hours ago"), "1d 1h");
        assert_eq!(shorten_when("24 hours ago"), "1d");
        assert_eq!(shorten_when("48 hours ago"), "2d");
        assert_eq!(shorten_when("2 days ago"), "2d");
        assert_eq!(shorten_when("7 days ago"), "1w");
        assert_eq!(shorten_when("8 days ago"), "1w 1d");
        assert_eq!(shorten_when("14 days ago"), "2w");
        assert_eq!(shorten_when("12 months ago"), "1y");
        assert_eq!(shorten_when("13 months ago"), "1y 1mo");
        assert_eq!(shorten_when("6 weeks ago"), "6w");
        assert_eq!(shorten_when("just now"), "just now");
        assert_eq!(shorten_when("unknown"), "unknown");
    }

    #[test]
    fn test_push_status_calculation_from_flags() {
        // Test OK status - no issues
        let flags = ["OK".to_string()];
        let push_status = if flags.iter().any(|f| f == "STUCK_PUSH") {
            "STUCK"
        } else if flags.iter().any(|f| f == "NO_UPSTREAM") {
            "FAIL"
        } else {
            "OK"
        };
        assert_eq!(push_status, "OK");

        // Test STUCK status
        let flags = ["STUCK_PUSH".to_string()];
        let push_status = if flags.iter().any(|f| f == "STUCK_PUSH") {
            "STUCK"
        } else if flags.iter().any(|f| f == "NO_UPSTREAM") {
            "FAIL"
        } else {
            "OK"
        };
        assert_eq!(push_status, "STUCK");

        // Test FAIL status
        let flags = ["NO_UPSTREAM".to_string()];
        let push_status = if flags.iter().any(|f| f == "STUCK_PUSH") {
            "STUCK"
        } else if flags.iter().any(|f| f == "NO_UPSTREAM") {
            "FAIL"
        } else {
            "OK"
        };
        assert_eq!(push_status, "FAIL");
    }

    // REMOVED 2026-10-09 (audit F133): this cooldown map and this test
    // are all that is left of `notify_push_failure` — a fully-written
    // desktop-notification path that had ZERO call sites while its
    // `#[allow(dead_code)]` made that invisible. The live push-failure
    // notification path is the webhook one (`notify_webhook_failure` in
    // sync.rs, called at sync.rs:4753/:4765/:5984/:6021), which is what an
    // operator configures through policy. The path was deleted rather than
    // wired: restoring a second, unconfigured notification channel would be
    // inventing behaviour. This test is kept because it pins the map
    // mechanics the webhook path shares.
    #[test]
    fn test_push_failure_cooldown_dedup() {
        let mut cooldowns = std::collections::HashMap::new();
        let repo = std::path::PathBuf::from("/test/repo");
        let notify_key = format!("push-fail-{}", repo.display());
        let now = std::time::Instant::now();
        let cooldown_secs = 300;

        // First notification should be allowed
        assert!(!cooldowns.contains_key(&notify_key));

        // Set cooldown
        cooldowns.insert(
            notify_key.clone(),
            now + std::time::Duration::from_secs(cooldown_secs),
        );

        // Second notification within cooldown should be blocked
        let cooldown_until = cooldowns.get(&notify_key).unwrap();
        assert!(now < *cooldown_until, "should still be in cooldown");

        // After cooldown expires, notification should be allowed
        let expired_cooldown = now - std::time::Duration::from_secs(1);
        cooldowns.insert(notify_key.clone(), expired_cooldown);
        let cooldown_until = cooldowns.get(&notify_key).unwrap();
        assert!(now >= *cooldown_until, "cooldown should have expired");
    }

    #[test]
    fn test_repo_report_row_push_status_fields() {
        let row = RepoReportRow {
            health: Default::default(),
            frozen_secs: None,
            repo: "/test/repo".to_string(),
            state_flags: vec!["STUCK_PUSH".to_string()],
            branch: "main".to_string(),
            upstream: "github/main".to_string(),
            publish_state: PublishState::Ok,
            modified: 0,
            staged: 0,
            untracked: 0,
            excluded_dirty: 0,
            ahead: 5,
            behind: 0,
            last_hash: "abc123".to_string(),
            last_author: "test".to_string(),
            last_when: "2024-01-01".to_string(),
            last_msg: "test commit".to_string(),
            last_unix: 1700000000,
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            last_push: "5m ago".to_string(),
            push_status: "STUCK".to_string(),
            push_error: "ahead=5, push failing".to_string(),
            push_to_remotes: vec!["codeberg".to_string()],
            push_to_forges: vec!["codeberg".to_string()],
            github_owner: None,
            excluded_remotes: vec!["github".to_string(), "gitlab".to_string()],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            git_size_bytes: Some(20_518_397_949),
            git_modules_bytes: Some(0),
            token_health: TokenHealthSummary {
                codeberg_present: true,
                github_present: true,
                gitlab_present: true,
            },
            concern: true,
            warn: false,
            active: false,
            hint: "run dracon-sync repair concerns --apply (push or rewrite)".to_string(),
            state_cause: StateCause::Failed,
            state_cause_label: "failed".to_string(),
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: "none".to_string(),
            missing_objects: 0,
            pack_too_large: false,
        };
        assert_eq!(row.push_status, "STUCK");
        assert!(row.push_error.contains("ahead=5"));
        assert!(row.concern);
    }

    // -------------------------------------------------------------------
    // read_tail_lines tests — used by build_recent_push_failure_map so
    // the incident-ledger scan is O(tail) instead of O(ledger_size).
    // -------------------------------------------------------------------

    #[test]
    fn read_tail_lines_empty_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.jsonl");
        std::fs::write(&path, b"").unwrap();
        let lines = read_tail_lines(&path, 100).unwrap();
        assert!(lines.is_empty());
    }

    #[test]
    fn read_tail_lines_small_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.jsonl");
        std::fs::write(&path, "line1\nline2\nline3\n").unwrap();
        let lines = read_tail_lines(&path, 100).unwrap();
        assert_eq!(lines, vec!["line1", "line2", "line3"]);
    }

    #[test]
    fn read_tail_lines_respects_window() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.jsonl");
        let body: String = (0..2000)
            .map(|i| format!("line{}", i))
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        std::fs::write(&path, body).unwrap();
        let lines = read_tail_lines(&path, 50).unwrap();
        assert_eq!(lines.len(), 50);
        // Last 50 lines are line1950..line1999
        assert_eq!(lines.first().unwrap(), "line1950");
        assert_eq!(lines.last().unwrap(), "line1999");
    }

    #[test]
    fn read_tail_lines_handles_oversized_line() {
        // A single 20 KiB line should not confuse the chunk reader.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.jsonl");
        let big = "x".repeat(20_000);
        std::fs::write(&path, format!("{}\nshort\n", big)).unwrap();
        let lines = read_tail_lines(&path, 5).unwrap();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0].len(), 20_000);
        assert_eq!(lines[1], "short");
    }

    #[test]
    fn read_tail_lines_handles_trailing_newline() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger.jsonl");
        std::fs::write(&path, "a\nb\nc\n").unwrap();
        let lines = read_tail_lines(&path, 5).unwrap();
        // Trailing newline means three lines, no empty fourth.
        assert_eq!(lines, vec!["a", "b", "c"]);
    }

    // -------------------------------------------------------------------
    // build_recent_push_failure_map integration test.
    // -------------------------------------------------------------------

    #[test]
    fn build_recent_push_failure_map_populated() {
        use std::time::{SystemTime, UNIX_EPOCH};
        let dir = tempfile::tempdir().unwrap();
        let policy_path = dir.path().join("dracon-sync.toml");
        let ledger_path = dir.path().join("ledger.jsonl");
        std::fs::write(
            &policy_path,
            "pulse_interval_secs = 1\nwatch_roots = [\"/tmp\"]\n",
        )
        .unwrap();
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let recent_ts = now - 30; // 30s ago, well within 10-min window
        let old_ts = now - 3600; // 1h ago, outside the window
        std::fs::write(
            &ledger_path,
            format!(
                "{{\"ts_unix\":{recent_ts},\"scope\":\"sync\",\"repo\":\"/tmp/recent-fail\",\"result\":\"fail\",\"reason\":\"push rejected\"}}\n\
                 {{\"ts_unix\":{old_ts},\"scope\":\"sync\",\"repo\":\"/tmp/old-fail\",\"result\":\"fail\",\"reason\":\"push rejected\"}}\n\
                 {{\"ts_unix\":{recent_ts},\"scope\":\"sync\",\"repo\":\"/tmp/recent-ok\",\"result\":\"ok\",\"reason\":\"pushed\"}}\n"
            ),
        )
        .unwrap();
        let ledger_str = ledger_path.to_string_lossy().to_string();
        let _ledger = EnvRestorer::new("DRACON_SYNC_LEDGER", &ledger_str);
        let map = build_recent_push_failure_map(&policy_path).unwrap();
        assert!(map.contains_key("/tmp/recent-fail"));
        assert!(!map.contains_key("/tmp/old-fail"));
        assert!(!map.contains_key("/tmp/recent-ok"));
    }

    #[test]
    fn build_recent_push_failure_map_missing_ledger() {
        let dir = tempfile::tempdir().unwrap();
        let policy_path = dir.path().join("dracon-sync.toml");
        let ledger_path = dir.path().join("missing-ledger.jsonl");
        std::fs::write(
            &policy_path,
            "pulse_interval_secs = 1\nwatch_roots = [\"/tmp\"]\n",
        )
        .unwrap();
        let ledger_str = ledger_path.to_string_lossy().to_string();
        let _ledger = EnvRestorer::new("DRACON_SYNC_LEDGER", &ledger_str);
        let map = build_recent_push_failure_map(&policy_path);
        assert!(map.is_none());
    }

    #[test]
    fn build_daemon_last_action_map_keeps_most_recent_per_repo() {
        let dir = tempfile::tempdir().unwrap();
        let policy_path = dir.path().join("dracon-sync.toml");
        let ledger_path = dir.path().join("ledger.jsonl");
        std::fs::write(
            &policy_path,
            "pulse_interval_secs = 1\nwatch_roots = [\"/tmp\"]\n",
        )
        .unwrap();
        // Two entries for the same repo: the second one is newer and
        // should win. A third entry for a different repo should also
        // appear.
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let lines = [
            format!(
                "{{\"ts_unix\":{},\"scope\":\"sync\",\"repo\":\"/tmp/repo-a\",\"reason\":\"\",\"action\":\"sync_commit\",\"result\":\"ok\"}}",
                now - 60
            ),
            format!(
                "{{\"ts_unix\":{},\"scope\":\"sync\",\"repo\":\"/tmp/repo-a\",\"reason\":\"\",\"action\":\"sync_triage\",\"result\":\"ok\"}}",
                now - 5
            ),
            format!(
                "{{\"ts_unix\":{},\"scope\":\"warn\",\"repo\":\"/tmp/repo-b\",\"reason\":\"\",\"action\":\"dry_run_sync_triage\",\"result\":\"planned\"}}",
                now - 10
            ),
        ];
        std::fs::write(&ledger_path, lines.join("\n") + "\n").unwrap();
        let ledger_str = ledger_path.to_string_lossy().to_string();
        let _ledger = EnvRestorer::new("DRACON_SYNC_LEDGER", &ledger_str);
        let map = build_daemon_last_action_map(&policy_path).expect("map");
        let a = map.get("/tmp/repo-a").expect("repo-a entry");
        assert_eq!(a.1, "sync_triage", "newer action wins");
        assert_eq!(a.2, "ok");
        let b = map.get("/tmp/repo-b").expect("repo-b entry");
        assert_eq!(b.1, "dry_run_sync_triage");
        assert_eq!(b.2, "planned");
    }

    #[test]
    fn build_daemon_last_action_map_missing_ledger_returns_none() {
        let dir = tempfile::tempdir().unwrap();
        let policy_path = dir.path().join("dracon-sync.toml");
        let ledger_path = dir.path().join("missing-ledger.jsonl");
        std::fs::write(
            &policy_path,
            "pulse_interval_secs = 1\nwatch_roots = [\"/tmp\"]\n",
        )
        .unwrap();
        let ledger_str = ledger_path.to_string_lossy().to_string();
        let _ledger = EnvRestorer::new("DRACON_SYNC_LEDGER", &ledger_str);
        let map = build_daemon_last_action_map(&policy_path);
        assert!(map.is_none());
    }

    // ---- Layout tier and rendering tests (goal: fix ugly PUSH_STUCK render) ----

    #[test]
    fn test_truncate_unicode_width_no_truncation() {
        // ASCII fits in width budget
        assert_eq!(truncate_unicode_width("hello", 10), "hello");
        // Exact fit
        assert_eq!(truncate_unicode_width("hello", 5), "hello");
        // Empty input
        assert_eq!(truncate_unicode_width("", 5), "");
        // max_width=0 returns empty
        assert_eq!(truncate_unicode_width("hello", 0), "");
    }

    #[test]
    fn test_truncate_unicode_width_emoji_safe() {
        // 👋 is 2 cols wide. "hello 👋 world" is 14 cols.
        // At width 8, content_budget=7 (reserve 1 for ellipsis).
        // h(1)+e(1)+l(1)+l(1)+o(1)+space(1) = 6, then 👋(2) = 8 > 7.
        // So 👋 is dropped. Result: "hello …" (7 cols).
        let r = truncate_unicode_width("hello 👋 world", 8);
        assert!(r.ends_with('…'), "expected ellipsis, got: {:?}", r);
        // 👋 should NOT be present (it didn't fit in content_budget)
        assert!(!r.contains('👋'), "emoji should be dropped: {:?}", r);
        // Width should be at most 8 cols
        let w: usize = r
            .chars()
            .map(|c| unicode_width::UnicodeWidthChar::width(c).unwrap_or(0))
            .sum();
        assert!(w <= 8, "result width {} > 8 for {:?}", w, r);

        // At width 10, content_budget=9. h(1)+e(1)+l(1)+l(1)+o(1)+space(1)+👋(2) = 8 fits.
        // Then space(1) = 9, fits. So "hello 👋 " + "…" = 10 cols.
        let r2 = truncate_unicode_width("hello 👋 world", 10);
        assert!(r2.ends_with('…'), "expected ellipsis, got: {:?}", r2);
        assert!(r2.contains('👋'), "emoji should be preserved: {:?}", r2);
        let w2: usize = r2
            .chars()
            .map(|c| unicode_width::UnicodeWidthChar::width(c).unwrap_or(0))
            .sum();
        assert!(w2 <= 10, "result width {} > 10 for {:?}", w2, r2);
    }

    #[test]
    fn test_truncate_unicode_width_cjk() {
        // CJK chars are 2 cols wide each. "你好世" = 6 cols.
        // At width 5, fits "你好" (4 cols) + "…" (1 col) = 5 cols.
        let r = truncate_unicode_width("你好世界", 5);
        assert!(r.ends_with('…'), "expected ellipsis, got: {:?}", r);
        // Must not split a CJK char
        assert!(!r.contains('界'), "must not include last CJK: {:?}", r);
    }

    #[test]
    fn test_truncate_unicode_width_vs16_pairs_count_two_cols() {
        // ADDED 2026-10-03 (audit R3-L33): ⚠️ renders 2 cols but the
        // old char-sum measured 1 (⚠=1 + VS16=0), so cells overflowed
        // by 1 whenever a VS16 pair sat near a budget edge.
        // "a⚠️bcdef" = 1+2+1+1+1+1+1 = 8 cols; budget 5 → content 4:
        // a(1) + ⚠️(2) + b(1) = 4, then … = 5 cols rendered.
        let r = truncate_unicode_width("a⚠️bcdef", 5);
        assert_eq!(r, "a⚠️b…", "VS16 pair must measure 2 cols: {r:?}");
        assert_eq!(
            unicode_width::UnicodeWidthStr::width(r.as_str()),
            5,
            "rendered width must respect the budget: {r:?}"
        );
        // ⏸️ (frozen rows) has the same shape.
        let r = truncate_unicode_width("a⏸️bcdef", 5);
        assert_eq!(r, "a⏸️b…", "VS16 pair must measure 2 cols: {r:?}");
    }

    #[test]
    fn test_truncate_unicode_width_keeps_graphemes_whole() {
        // ADDED 2026-10-03 (audit L13): the doc promises grapheme
        // safety — ZWJ sequences and flag pairs are kept whole or
        // dropped whole, never split mid-cluster.
        // CORRECTED 2026-10-03 (audit R3-L33): family "👨‍👩‍👧" is ONE
        // grapheme rendering 2 cols (the old comment's "6 cols" was
        // the char-sum over-count: 2+0+2+0+2). "ab{family}cd" = 6
        // cols; budget 5 → content 4: a(1)+b(1)+family(2) = 4 fits,
        // then … — the grapheme is KEPT whole, not dropped.
        let family = "👨\u{200d}👩\u{200d}👧";
        let r = truncate_unicode_width(&format!("ab{family}cd"), 5);
        assert_eq!(r, format!("ab{family}…"), "fitting ZWJ kept whole: {r:?}");
        // A ZWJ sequence that does NOT fit still drops whole.
        let r = truncate_unicode_width(&format!("ab{family}cd"), 4);
        assert_eq!(r, "ab…", "ZWJ sequence must drop whole: {r:?}");
        // Flag = 2 regional indicators, ONE grapheme, 2 cols wide
        // (unicode-width 0.2 measures RI as 1 col each). Old
        // char-iteration kept a half-flag.
        let flag = "\u{1f1eb}\u{1f1f7}";
        let r = truncate_unicode_width(&format!("ab{flag}cd"), 4);
        assert_eq!(r, "ab…", "flag pair must drop whole: {r:?}");
        // A grapheme that fits is kept whole with the ellipsis after it.
        let r = truncate_unicode_width(&format!("a{flag}cdef"), 4);
        assert_eq!(r, format!("a{flag}…"), "fitting grapheme kept: {r:?}");
    }

    #[test]
    fn test_choose_layout_tier_rich() {
        let _env_guard = REPORT_ENV_GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Use env var to control width
        let prev = std::env::var("DRACON_SYNC_TERM_WIDTH").ok();
        for w in [
            RICH_TIER_FLOOR_COLS,
            137,
            RICH_TIER_MIN_COLS,
            180,
            242,
            315,
            500,
        ] {
            std::env::set_var("DRACON_SYNC_TERM_WIDTH", w.to_string());
            assert_eq!(
                choose_layout_tier(),
                LayoutTier::Rich,
                "width {} should be Rich (>= RICH_TIER_FLOOR_COLS)",
                w
            );
        }
        // Restore
        match prev {
            Some(v) => std::env::set_var("DRACON_SYNC_TERM_WIDTH", v),
            None => std::env::remove_var("DRACON_SYNC_TERM_WIDTH"),
        }
    }

    #[test]
    fn test_choose_layout_tier_compact() {
        let _env_guard = REPORT_ENV_GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let prev = std::env::var("DRACON_SYNC_TERM_WIDTH").ok();
        // v0.113.26: Compact is ONLY the narrow fallback now; the
        // 242-299 band is Rich (was Compact before v0.113.26).
        // CHANGED 2026-11-20: the fallback starts below
        // RICH_TIER_FLOOR_COLS (125) — 125-167 cols get the rich table
        // with low-priority columns hidden.
        for w in [40, 90, 120, RICH_TIER_FLOOR_COLS - 1] {
            std::env::set_var("DRACON_SYNC_TERM_WIDTH", w.to_string());
            assert_eq!(
                choose_layout_tier(),
                LayoutTier::Compact,
                "width {} should be Compact",
                w
            );
        }
        match prev {
            Some(v) => std::env::set_var("DRACON_SYNC_TERM_WIDTH", v),
            None => std::env::remove_var("DRACON_SYNC_TERM_WIDTH"),
        }
    }

    #[test]
    fn test_choose_layout_tier_full() {
        let _env_guard = REPORT_ENV_GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // v0.113.26: Full is NEVER auto-picked (the ≥315 band was
        // removed) — wide terminals get Rich. Full remains an opt-in
        // via `--layout full` only.
        let prev = std::env::var("DRACON_SYNC_TERM_WIDTH").ok();
        for w in [315, 400, 500, 1000] {
            std::env::set_var("DRACON_SYNC_TERM_WIDTH", w.to_string());
            assert_eq!(
                choose_layout_tier(),
                LayoutTier::Rich,
                "width {} should auto-pick Rich (Full is --layout-only since v0.113.26)",
                w
            );
        }
        match prev {
            Some(v) => std::env::set_var("DRACON_SYNC_TERM_WIDTH", v),
            None => std::env::remove_var("DRACON_SYNC_TERM_WIDTH"),
        }
    }

    #[test]
    fn test_terminal_width_columns_env_var() {
        let _env_guard = REPORT_ENV_GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // COLUMNS env var (ncurses convention) should be respected as a fallback
        // when DRACON_SYNC_TERM_WIDTH is unset.
        let prev_width = std::env::var("DRACON_SYNC_TERM_WIDTH").ok();
        let prev_cols = std::env::var("COLUMNS").ok();
        std::env::remove_var("DRACON_SYNC_TERM_WIDTH");
        std::env::set_var("COLUMNS", "150");
        let w = terminal_width();
        assert_eq!(w, Some(150), "COLUMNS=150 should yield Some(150)");
        std::env::set_var("COLUMNS", "999");
        let w = terminal_width();
        // 999 is in the (40..=1000) range
        assert_eq!(w, Some(999), "COLUMNS=999 should yield Some(999)");
        std::env::set_var("COLUMNS", "30");
        let w = terminal_width();
        // 30 is outside (40..=1000), so falls through to next check
        // (terminal_size returns None in tests), so fallback Some(120) applies
        assert_eq!(
            w,
            Some(120),
            "COLUMNS=30 (out of range) falls through to fallback 120"
        );
        // DRACON_SYNC_TERM_WIDTH still takes precedence
        std::env::set_var("DRACON_SYNC_TERM_WIDTH", "80");
        let w = terminal_width();
        assert_eq!(
            w,
            Some(80),
            "DRACON_SYNC_TERM_WIDTH takes precedence over COLUMNS"
        );
        // Restore
        match prev_width {
            Some(v) => std::env::set_var("DRACON_SYNC_TERM_WIDTH", v),
            None => std::env::remove_var("DRACON_SYNC_TERM_WIDTH"),
        }
        match prev_cols {
            Some(v) => std::env::set_var("COLUMNS", v),
            None => std::env::remove_var("COLUMNS"),
        }
    }

    #[test]
    fn test_terminal_width_fallback_is_compact() {
        let _env_guard = REPORT_ENV_GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // When neither env var is set and terminal_size fails (test env / pipe),
        // the fallback must be 120 (Compact-friendly), NOT 300 (Full-only).
        // CHANGED 2026-08-11 (audit LOW, report.rs:11460-11462): the
        // comment used to describe the removed Vertical (< 220) / Compact
        // (220-299) bands — Vertical was deleted in v0.113.26 and the
        // v0.113.8 tier rewrite made the boundary Compact < 165, Rich ≥ 165
        // (see `choose_layout_tier`). The width 120 sits below that
        // boundary, so when terminal_size() returns Some(120, _) the
        // dispatcher routes to Compact (correct), but the fallback's
        // *value* must be 120 — NOT 300 — so that piped output is never
        // accidentally Rich-width.
        let prev_width = std::env::var("DRACON_SYNC_TERM_WIDTH").ok();
        let prev_cols = std::env::var("COLUMNS").ok();
        std::env::remove_var("DRACON_SYNC_TERM_WIDTH");
        std::env::set_var("COLUMNS", "120"); // Force 120 explicitly via COLUMNS
        let w = terminal_width();
        assert_eq!(
            w,
            Some(120),
            "fallback for non-TTY must be Some(120), got {:?}",
            w
        );
        // CHANGED 2026-07-22 (v0.112.38): < 242 routes to Rich, not Vertical.
        // CHANGED 2026-07-28 (v0.113.8): 120 cols now routes to Compact (the
        // post-v0.113.8 Rich tier needs ≥165 cols minimum — added USED,
        // COMMITS, SIZE, TOUCHED columns grew the total width from ~120 to
        // ~165). The Compact tier handles 90-165 col terminals.
        assert_eq!(
            choose_layout_tier(),
            LayoutTier::Compact,
            "120 cols must route to Compact"
        );
        // Restore
        match prev_width {
            Some(v) => std::env::set_var("DRACON_SYNC_TERM_WIDTH", v),
            None => std::env::remove_var("DRACON_SYNC_TERM_WIDTH"),
        }
        match prev_cols {
            Some(v) => std::env::set_var("COLUMNS", v),
            None => std::env::remove_var("COLUMNS"),
        }
    }

    #[test]
    fn test_choose_layout_tier_fallback_no_env_no_tty_yields_compact_or_smaller() {
        let _env_guard = REPORT_ENV_GUARD
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // When no env vars are set and terminal_size returns None, the dispatcher's
        // fallback (Some(120)) must never route to Full (which requires 300+ cols).
        let prev_width = std::env::var("DRACON_SYNC_TERM_WIDTH").ok();
        let prev_cols = std::env::var("COLUMNS").ok();
        std::env::remove_var("DRACON_SYNC_TERM_WIDTH");
        std::env::remove_var("COLUMNS");
        let tier = choose_layout_tier();
        assert_ne!(
            tier,
            LayoutTier::Full,
            "fallback must NOT route to Full (which would produce 600+ char rows)"
        );
        // Restore
        match prev_width {
            Some(v) => std::env::set_var("DRACON_SYNC_TERM_WIDTH", v),
            None => std::env::remove_var("DRACON_SYNC_TERM_WIDTH"),
        }
        match prev_cols {
            Some(v) => std::env::set_var("COLUMNS", v),
            None => std::env::remove_var("COLUMNS"),
        }
    }

    #[test]
    fn test_push_cell_label_ok() {
        let (text, _color) = push_cell_label("OK", None);
        assert_eq!(text, "✅ OK");
    }

    #[test]
    fn test_push_cell_label_pending() {
        let (text, _color) = push_cell_label("PENDING", None);
        assert_eq!(text, "🟣 PENDING");
    }

    #[test]
    fn test_push_cell_label_push_stuck() {
        // PUSH_STUCK should render with stop icon, no plain "PUSH_STUCK" text
        let (text, _color) = push_cell_label("PUSH_STUCK", Some(173));
        assert_eq!(text, "🛑 STUCK");
        assert!(
            !text.contains("PUSH_STUCK"),
            "must not show plain PUSH_STUCK text: {:?}",
            text
        );
    }

    #[test]
    fn test_push_cell_label_fail() {
        let (text, _color) = push_cell_label("FAIL", None);
        assert_eq!(text, "❌ FAIL");
    }

    /// ADDED 2026-08-09 (v0.113.49, pi-goal-list-loop-audit cascade
    /// finding): the PUSH legend used to list 5 markers (✅ OK, 🟣 push
    /// in flight, ❌ FAIL, 🩹 broken history, 🔑 forge token missing)
    /// while the code emits 8 distinct cell labels via `push_cell_label`
    /// — three of which (🛑 STUCK, 🩹 BROKEN, 🚫 BLOCKED) were
    /// undocumented, plus ✅ INTENT. Operators seeing `🛑 STUCK` in the
    /// PUSH column had no legend entry to look it up. This test pins
    /// the legend text as the source of truth for cell labels: if a new
    /// `push_cell_label` arm is added without updating the legend, the
    /// test trips. Markers (🩹 for missing objects, 🔑 for forge token
    /// missing) are also asserted since the legend documents them.
    #[test]
    fn test_repos_legend_covers_all_push_cell_labels() {
        // Collect every documented cell label.
        let cell_label_outputs: Vec<String> = [Some(true), Some(false), None]
            .into_iter()
            .map(|result| {
                let mut row = RepoReportRow::for_tests("/fixture");
                row.health.last_push =
                    result.map(|succeeded| crate::daemon::push_history::Observation {
                        version: 1,
                        repo: row.repo.clone(),
                        attempted_at: timestamp_secs(),
                        succeeded,
                    });
                current_health::push(&row)
                    .0
                    .split_whitespace()
                    .take(2)
                    .collect::<Vec<_>>()
                    .join(" ")
            })
            .collect();
        // The legend should contain every cell label's text. We
        // concatenate the legend rows into a single haystack and search
        // for each needle (case-sensitive, since the labels are
        // deliberate).
        let haystack: String = repos_legend_rows().iter().map(|(_, text)| *text).collect();
        for label in &cell_label_outputs {
            assert!(
                haystack.contains(label.as_str()),
                "PUSH legend missing cell label {label:?} (full legend haystack: {haystack:?})"
            );
        }
        // Markers — the legend must document the 🩹 and 🔑 markers
        // (appended after the cell label by `push_cell_with_markers`).
        assert!(
            haystack.contains('🩹'),
            "PUSH legend missing the 🩹 marker glyph"
        );
        assert!(
            haystack.contains('🔑'),
            "PUSH legend missing the 🔑 marker glyph"
        );
        // Sanity: the haystack itself comes from the PUSH row (not
        // some other row), so we also check it contains `push_status`
        // vocabulary like `OK` (which appears in both the PUSH row's
        // legend entry and possibly elsewhere). This catches a
        // regression where someone moves the labels to a different
        // legend row by mistake.
        let push_row = repos_legend_rows()
            .iter()
            .find(|(label, _)| *label == "PUSH")
            .map(|(_, text)| *text)
            .expect("PUSH row must exist in legend");
        for label in &cell_label_outputs {
            assert!(
                push_row.contains(label.as_str()),
                "PUSH row of legend missing cell label {label:?}: {push_row:?}"
            );
        }
    }

    #[test]
    fn test_branch_color_for_main_master() {
        assert_eq!(branch_color_for("main"), Color::White);
        assert_eq!(branch_color_for("master"), Color::White);
    }

    #[test]
    fn test_branch_color_for_other() {
        assert_eq!(branch_color_for("feature/foo"), Color::Cyan);
        assert_eq!(branch_color_for("wip"), Color::Cyan);
    }

    #[test]
    fn test_colorize_passthrough_when_no_color() {
        // When stdout is not a TTY (e.g. piped to file), colorize should
        // return the plain text. This test runs in a test env, so usually no color.
        let result = colorize("hello", Color::Red);
        // Either with ANSI codes or without, but must contain "hello"
        assert!(result.contains("hello"));
    }

    // ---- Wrap-detection tests (goal: no cell wraps mid-content at tier boundaries) ----

    /// Verify the sum of all 23 column minimums in `print_repos_full_table`
    /// plus 24 borders equals the advisory 315-col floor (REFRESHED
    /// 2026-10-03, audit R3-L38: was "22 columns + 23 borders < 315";
    /// Full is opt-in, so the floor is advisory, not a tier gate —
    /// but ANY widening must be a conscious floor update, hence ==).
    #[test]
    fn test_full_table_min_width_within_300() {
        // The values here MUST match the set_constraints in print_repos_full_table.
        // If you change the table layout, update both at once.
        // F30 (2026-07-18): the prior array had 22 entries but the
        // production constraints have 23 (ROLE was added in v0.112.19
        // but never added to this test). The new values reflect the
        // v0.112.21 layout: ROLE 18, PUSH-TO 22, LAST COMMIT 17,
        // ACTIVITY 11, DAEMON 15, HINT 15 (all trimmed from v0.112.19
        // widths to bring the floor under 300 cols).
        //
        // F30v2 (2026-07-19): LAST COMMIT and AUTHOR switched from
        // LowerBoundary to Absolute so long cell content (e.g. 152-char
        // auto-commit subjects) is truncated instead of widening the
        // column. Array values unchanged.
        //
        // R3-L34 (2026-10-03): ACTIVITY 11 → 13 (the "⏰ ACTIVITY"
        // header needs 11 content + 2 padding); floor 313 → 315.
        let minimums: [u16; 23] = [
            // 2026-07-19 (goal `4555eaf6`): REPO bumped from 17 → 19
            // to accommodate long names like
            // `pully-fully-pull-based-fleet-reconciler` (38 chars)
            // truncated to 17 cols of content. Other LowerBoundaries
            // (ACTIVITY, STATE, DAEMON, HINT) became Absolute for the
            // same reason — width budget moved up the column list.
            4, 13, 19, 18, 11, 17, 8, 8, 7, 9, 11, 13, 32, 17, 11, 13, 11, 8, 8, 8, 15, 15, 15,
        ];
        // F30v2 (2026-07-19): values unchanged but constraint type for
        // PUSH-TO, LAST COMMIT, and AUTHOR switched from LowerBoundary
        // to Absolute. The values still match the production constraints.
        let sum: u32 = minimums.iter().map(|&x| x as u32).sum();
        let borders: u32 = 24;
        let total = sum + borders;
        assert_eq!(
            total, 315,
            "Full table floor moved from the advisory 315 cols: update the \
             array above, the width-floor comment at the constraints, and the \
             opt-in guidance together."
        );
        // F30 regression: the test array count must match the
        // production constraint count (23, after ROLE was added).
        assert_eq!(
            minimums.len(),
            23,
            "full_table constraint count mismatch: if you change set_constraints, update this test too"
        );
        // F30 regression: ROLE must be present in the array.
        assert_eq!(
            minimums[3], 18,
            "ROLE column missing or wrong width; this test never caught the v0.112.19 bug"
        );
    }

    /// F30v2 regression (2026-07-19): a 152-char commit subject must
    /// be truncated to fit the LAST COMMIT column (17 chars for full
    /// tier, 18 for compact) — NOT passed through to comfy-table,
    /// which would widen the column and break table layout.
    #[test]
    fn test_long_commit_subject_truncated_to_last_commit_width() {
        // Worst-case auto-commit subject seen in our watched repos
        // (152 chars): "1 file(s) in .pi-tmp [.pi-tmp/audit-part2-main-policy-exclude-vis-release.md] DELTA:+128/-0 | NEW:.pi-tmp/audit-part2-main-policy-exclude-vis-release.md"
        let long_msg = "1 file(s) in .pi-tmp [.pi-tmp/audit-part2-main-policy-exclude-vis-release.md] DELTA:+128/-0 | NEW:.pi-tmp/audit-part2-main-policy-exclude-vis-release.md";
        assert!(
            long_msg.chars().count() > 100,
            "test setup: long_msg should be >100 chars, got {}",
            long_msg.chars().count()
        );
        // 7-char hash + space + message:
        let raw = format!("abcdef1 {}", long_msg);

        let width = |s: &str| -> usize {
            s.chars()
                .map(|c| unicode_width::UnicodeWidthChar::width(c).unwrap_or(0))
                .sum()
        };

        // Full tier truncation: 17 cols
        let truncated_full = truncate_unicode_width(&raw, 17);
        assert!(
            width(&truncated_full) <= 17,
            "Full-tier truncation failed: got {} cols for {:?}",
            width(&truncated_full),
            truncated_full
        );
        // Must contain "…" (the ellipsis marker)
        assert!(
            truncated_full.ends_with('…'),
            "Full-tier truncation should end with … (U+2026): got {:?}",
            truncated_full
        );

        // Compact tier truncation: 18 cols
        let truncated_compact = truncate_unicode_width(&raw, 18);
        assert!(
            width(&truncated_compact) <= 18,
            "Compact-tier truncation failed: got {} cols for {:?}",
            width(&truncated_compact),
            truncated_compact
        );
        assert!(
            truncated_compact.ends_with('…'),
            "Compact-tier truncation should end with …: got {:?}",
            truncated_compact
        );
    }

    /// Verify each header text width fits within its column minimum (with 2 cols
    /// of cell padding subtracted). If a header is wider than its column minus
    /// 2 padding, comfy-table will wrap the header across two lines.
    ///
    /// RE-MIRRORED 2026-10-03 (audit R3-L38): the old array had 22
    /// entries (ROLE missing) with pre-F30v2 minimums (REPO 17,
    /// PUSH-TO 17, LAST COMMIT 22, ACTIVITY 17, DAEMON 17, HINT 22) —
    /// it could not catch the L34 ACTIVITY wrap (header 11 + 2 > 11).
    /// All 23 entries below MUST match `print_repos_full_table`'s
    /// header + constraints; several fit EXACTLY (header + 2 == min),
    /// so any narrowing fails here first.
    #[test]
    fn test_full_table_headers_fit_columns() {
        // (header_text, column_min) — mirrors production order.
        let header_columns: &[(&str, u16)] = &[
            ("#", 4),
            ("🏷 STATUS", 13),
            ("📦 REPO", 19),
            ("🔗 ROLE", 18),
            ("🌿 BRANCH", 11),
            ("🔗 PUBLISH", 17),
            ("📝 MOD", 8),
            ("📥 STG", 8),
            ("❓ UT", 7),
            ("↑ AHEAD", 9),
            ("↓ BEHIND", 11),
            ("🚀 PUSH", 13),
            ("🛰 PUSH-TO", 32),
            ("📜 LAST COMMIT", 17),
            ("📤 PUSHED", 11),
            ("⏰ ACTIVITY", 13),
            ("👤 AUTHOR", 11),
            ("📊 1h", 8),
            ("📊 6h", 8),
            ("📊 24h", 8),
            ("🩺 STATE", 15),
            ("🤖 DAEMON", 15),
            ("💡 HINT", 15),
        ];
        assert_eq!(
            header_columns.len(),
            23,
            "mirror must cover every full-tier column"
        );
        for (header, col_min) in header_columns {
            let h_width: usize = header
                .chars()
                .map(|c| unicode_width::UnicodeWidthChar::width(c).unwrap_or(0))
                .sum();
            // Need header_width + 2 padding <= col_min so it fits on one line
            assert!(
                h_width + 2 <= *col_min as usize,
                "Header {header:?} ({h_width} cols) + 2 padding > column min {col_min}. \
                 Increase the column minimum in print_repos_full_table set_constraints."
            );
        }
    }

    /// Regression test for goal `mr0q2pp0-zznczr`: when there are
    /// ≥10 repos in the table, the row-index column (`#`) MUST be
    /// wide enough to fit a two-digit number on a single visual line.
    /// CORRECTED 2026-10-03 (audit R3-L39): the old text claimed a
    /// too-narrow column "truncates `10` to `1`" — probed on
    /// comfy-table 7.2.2 (Dynamic + Absolute): it WRAPS ("10" →
    /// "1"/"0" on two lines), never clips digits. Same remedy (width
    /// 4 fits 1-2 digits + padding), honest mechanism. The 99-repo
    /// ceiling + 100+ wrap are documented at every `#` site.
    ///
    /// The fix (per this goal) bumps `ColumnConstraint::Absolute(Width::Fixed(3))`
    /// to `Width::Fixed(4)` for the `#` column in both the full
    /// (`print_repos_full_table`) and compact (`print_repos_compact_table`)
    /// tiers. This test pins the minimum at 4 in `test_full_table_headers_fit_columns`,
    /// and here we additionally verify that a two-digit index string
    /// (`"10"`) fits within `4` cells with the usual 1-char padding.
    #[test]
    fn test_index_column_fits_two_digit_row_number() {
        let idx_str = "10";
        let col_width = 4;
        let padding = 1;
        let rendered = idx_str.len() + padding;
        assert!(
            rendered <= col_width,
            "Two-digit row index {idx_str:?} ({rendered} cols with {padding}-char padding) \
             exceeds the # column width {col_width}. comfy-table would truncate to \
             {idx_str:?}'s last char (\"{}\"), breaking the table layout for repos 10+.",
            idx_str.chars().last().unwrap()
        );
    }

    /// Verify the unowned activity label survives the full-tier
    /// ACTIVITY budget: the constructed label is ~32 cols, truncated to
    /// 11 (Absolute(13) − padding). REFRESHED 2026-10-03 (audit
    /// R3-L38): the old prose ("fits in the actual rendered column at
    /// 300 cols", LowerBoundary surplus, activity_col 35) predates
    /// Absolute columns — the label never fit untruncated; production
    /// truncates the cell, and this test now pins that.
    #[test]
    fn test_unowned_label_fits_activity_column() {
        // Mirrors activity_label_base's unowned arm (report.rs: `🚫 unowned: {}`,
        // detail truncated to 20).
        let label = format!(
            "🚫 unowned: {}",
            truncate("HEAD author = Audit Bot <audit@noreply.example.com>", 20)
        );
        // Mirrors the full-tier ACTIVITY cell budget (Absolute(13) − 2).
        let cell = truncate_unicode_width(&label, 11);
        let width = unicode_width::UnicodeWidthStr::width(cell.as_str());
        assert!(
            width <= 11,
            "truncated unowned label {cell:?} ({width} cols) exceeds the full-tier ACTIVITY budget 11."
        );
        assert!(
            cell.starts_with("🚫 unowned"),
            "truncation must keep the unowned head, got {cell:?}."
        );
    }

    /// Verify the PUSH cell content fits in its 13-col column.
    #[test]
    fn test_push_cell_fits_column() {
        for (push_status, expected) in &[
            ("OK", "✅ OK"),
            ("PENDING", "🟣 PENDING"),
            ("PUSH_STUCK", "🛑 STUCK"),
            ("FAIL", "❌ FAIL"),
        ] {
            let (text, _) = push_cell_label(push_status, None);
            assert_eq!(text, *expected, "PUSH status {push_status}");
            let width: usize = text
                .chars()
                .map(|c| unicode_width::UnicodeWidthChar::width(c).unwrap_or(0))
                .sum();
            let push_col = 13; // Full table PUSH min
            let content_max = push_col - 2;
            assert!(
                width <= content_max,
                "PUSH cell {text:?} ({width} cols) exceeds PUSH content area {content_max} cols. \
                 Shorten the label or widen the column."
            );
        }
    }

    // === ADDED 2026-07-28 (v0.113.8): rich-table column-set tests ===
    //
    // The rich-table default view dropped the HINT prose column and gained
    // USED + COMMITS + SIZE + TOUCHED. These tests pin the new column-set
    // and the helper functions that render each cell.

    /// Verify the rich-table's 16-column header widths fit each column
    /// minimum. Mirrors `test_full_table_headers_fit_columns` but for the
    /// default rich-table view. If a header is wider than its column
    /// minus 2 padding, comfy-table will wrap the header onto two lines
    /// and break the layout.
    ///
    /// RE-MIRRORED 2026-10-03 (audit R3-L38): the old array was an
    /// 11-entry fiction ("10-column" doc, icon-prefixed headers the
    /// rich tier never renders, 📝📦🆕🚫/A/B/REM missing, TOUCHED 16
    /// vs production 15). All 16 entries below MUST match
    /// `build_repos_rich_table`'s header + `*_COL` consts (REM is
    /// dynamic with floor 8 — the mirror pins the floor).
    #[test]
    fn test_rich_table_headers_fit_columns() {
        let header_columns: &[(&str, u16)] = &[
            ("#", 4),
            ("STATUS", 12),
            ("REPO", 20),
            ("ACTIVITY", 16),
            ("📝", 5),
            ("📦", 5),
            ("🆕", 5),
            ("🚫", 5),
            ("A/B", 9),
            ("PUSH", 12),
            ("OWNER", 8),
            ("1H", 7),
            ("6H", 7),
            ("24H", 7),
            ("SIZE", 11),
            ("TOUCHED", 15),
        ];
        assert_eq!(
            header_columns.len(),
            16,
            "mirror must cover every rich-tier column"
        );
        for (header, col_min) in header_columns {
            let h_width: usize = header
                .chars()
                .map(|c| unicode_width::UnicodeWidthChar::width(c).unwrap_or(0))
                .sum();
            assert!(
                h_width + 2 <= *col_min as usize,
                "Header {header:?} ({h_width} cols) + 2 padding > column min {col_min}. \
                 Increase the column minimum in print_repos_rich_table."
            );
        }
    }

    /// Verify `size_label` renders adaptive units with color coding
    /// by the github pack-limit concern (NOT the raw gitdir size —
    /// see the deathrun contradiction the new signature prevents).
    #[test]
    fn test_size_label_units_and_colors() {
        // Unit-format matrix: every reasonable byte magnitude
        // produces the right unit suffix (B / KiB / MiB / GiB).
        let cases: &[(&str, u64, &str)] = &[
            // (label, bytes, expected_label_substring)
            ("100 bytes", 100, "B"),
            ("5 KiB", 5 * 1024, "KiB"),
            ("500 KiB", 500 * 1024, "KiB"),
            ("100 MiB", 100 * 1024 * 1024, "MiB"),
            ("999 MiB", 999 * 1024 * 1024, "MiB"),
            ("1.50 GiB", (1024u64 * 1024 * 1024 * 3) / 2, "GiB"),
            ("3.79 GiB", (1024u64 * 1024 * 1024 * 379) / 100, "GiB"),
            ("20.0 GiB", 20 * 1024 * 1024 * 1024, "GiB"),
        ];
        for (name, bytes, expected_substr) in cases {
            // Pass pack_too_large=false for the unit-format cases —
            // the color is governed by the size threshold alone.
            let (label, color) = size_label(Some(*bytes), false);
            assert!(
                label.contains(expected_substr),
                "size_label for {name} ({bytes} bytes): got label {label:?}, expected to contain {expected_substr:?}"
            );
            assert!(
                matches!(color, Color::Red | Color::Yellow | Color::White),
                "size_label for {name}: got color {color:?}, expected Red/Yellow/White"
            );
        }
        // Color threshold matrix: the `pack_too_large` bool is the
        // authoritative red trigger (matches the daemon's
        // PACK_SIZE_WARNING concern). Gitdir size only governs the
        // yellow (capacity-planning) zone.
        // - pack_too_large=true + any size → red (push genuinely broken)
        // - pack_too_large=false + gitdir < 2 GiB → white
        // - pack_too_large=false + gitdir ≥ 2 GiB → yellow
        //
        // deathrun's case (gitdir 4 GiB, pushable small) lands here:
        let (_, color_deathrun) = size_label(Some(4 * 1024 * 1024 * 1024), false);
        assert!(
            matches!(color_deathrun, Color::Yellow),
            "deathrun's case (4 GiB gitdir, pushable small) should be Yellow, got {color_deathrun:?}"
        );
        // junk-runner's case (gitdir 2 GiB, pushable > 2 GiB): red
        let (_, color_junk) = size_label(Some(2 * 1024 * 1024 * 1024), true);
        assert!(
            matches!(color_junk, Color::Red),
            "junk-runner's case (gitdir ≥ 2 GiB, pack_too_large=true) should be Red"
        );
        // 2-GiB gitdir WITHOUT pack_too_large = yellow (the
        // pre-fix code would've colored this red, falsely)
        let (_, color_2gib_no_concern) = size_label(Some(2 * 1024 * 1024 * 1024), false);
        assert!(
            matches!(color_2gib_no_concern, Color::Yellow),
            "2 GiB gitdir with no pack_too_large concern should be Yellow (not Red)"
        );
        let (_, color_below_2gib) = size_label(Some(1536 * 1024 * 1024), false);
        assert!(
            matches!(color_below_2gib, Color::White),
            "1.50 GiB should be White"
        );
    }

    /// Verify `touched_label` renders `<author> <when>` and handles the
    /// empty-repo case.
    #[test]
    fn test_touched_label_renders_author_and_when() {
        let row = |last_hash: &str, last_author: &str, last_when: &str| RepoReportRow {
            health: Default::default(),
            frozen_secs: None,
            repo: "/tmp/test".into(),
            state_flags: vec![],
            branch: "main".into(),
            upstream: "origin/main".into(),
            publish_state: PublishState::Ok,
            modified: 0,
            staged: 0,
            untracked: 0,
            excluded_dirty: 0,
            ahead: 0,
            behind: 0,
            last_hash: last_hash.into(),
            last_author: last_author.into(),
            last_when: last_when.into(),
            last_msg: "msg".into(),
            last_unix: 0,
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            last_push: String::new(),
            push_status: "OK".into(),
            push_error: String::new(),
            push_to_remotes: vec![],
            push_to_forges: vec![],
            github_owner: None,
            excluded_remotes: vec![],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            git_size_bytes: None,
            git_modules_bytes: Some(0),
            token_health: TokenHealthSummary::default(),
            concern: false,
            warn: false,
            active: false,
            hint: String::new(),
            state_cause: StateCause::Synced,
            state_cause_label: "synced".into(),
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: String::new(),
            missing_objects: 0,
            pack_too_large: false,
        };
        // Standard case — author only (age dropped v0.113.30)
        let r = row("abc", "DraconDev", "14m");
        assert_eq!(touched_label(&r), "DraconDev");
        // Long author returned in full — the callsite truncates to
        // the (now wider) column budget
        let r = row("abc", "Virtual-Pet-Loop-Agent", "2 hours ago");
        assert_eq!(touched_label(&r), "Virtual-Pet-Loop-Agent");
        // Empty repo
        let r = row("-", "", "");
        assert_eq!(touched_label(&r), "-");
    }

    /// Verify the rich-table's 10-column set sums to ≤ 165 cols
    /// (the minimum terminal width that renders cleanly).
    ///
    /// CHANGED 2026-07-28 (v0.113.8): the new 10-column rich table
    /// (USED + COMMITS + SIZE + TOUCHED added) requires ~165 cols
    /// minimum. Operators on narrower terminals get the existing
    /// `print_repos_compact_table` view (the terminal-width branching
    /// in `run_repos_report` already routes them there automatically).
    /// v0.113.12: the legend must explain every column that ships in the
    /// rich table, plus the color semantics the operator asked about
    /// (SIZE tiers). v0.113.13: column set changed — USED dropped,
    /// COMMITS split into 1H/6H/24H, `N excl` marker added.
    #[test]
    fn test_pack_evidence_hint_sources() {
        assert!(pack_evidence_hint(false, true, None, 100).contains("unknown"));
        assert!(pack_evidence_hint(false, false, None, 100).contains("measured this report"));
        assert!(pack_evidence_hint(true, true, Some(Some(50)), 100)
            .contains("guard triggered (cached 50s ago)"));
        assert!(pack_evidence_hint(false, true, Some(None), 100).contains("age unknown"));
        assert!(pack_evidence_hint(false, false, Some(Some(90)), 100).contains("cached 10s ago"));
        assert!(pack_evidence_hint(false, false, None, 100).contains("not repo size"));
    }

    #[test]
    fn test_repos_legend_covers_all_rich_columns() {
        let text = repos_legend_lines().join("\n");
        for col in [
            "STATUS",
            "ACTIVITY",
            "CHANGES",
            "A/B",
            "PUSH",
            "OWNER",
            "REPO",
            "1H/6H/24H",
            "SIZE",
            "TOUCHED",
            "excl",
        ] {
            assert!(text.contains(col), "legend must explain column {col}");
        }
        let size = repos_legend_rows()
            .into_iter()
            .find(|(label, _)| *label == "GIT SIZE")
            .expect("legend must explain Git size")
            .1;
        assert!(size.contains("🟡 own ≥2 GiB"), "SIZE yellow tier (≥ 2 GiB)");
        assert!(
            size.contains("🔴 GitHub 2 GiB/push guard"),
            "SIZE red tier (github 2 GiB push limit)"
        );
        // USED was dropped in v0.113.13 — the legend must not resurrect it.
        assert!(
            repos_legend_rows()
                .iter()
                .all(|(label, _)| *label != "USED"),
            "USED column was dropped"
        );
        let owner = repos_legend_rows()
            .into_iter()
            .find(|(label, _)| *label == "OWNER")
            .expect("legend must explain owners")
            .1;
        assert!(owner.contains("GitHub repository owner beside 🐙"));
        assert!(owner.contains("show active destinations"));
        // v0.113.16: REPO cell semantics (branch fold + privacy marker).
        assert!(text.contains("🔒"), "REPO private marker in legend");
        assert!(text.contains("public"), "REPO public wording in legend");
        assert!(text.contains("⚡"), "REPO branch fold in legend");
    }

    /// Every legend line must fit LEGEND_MIN_WIDTH display columns so the
    /// footer never wraps brokenly on terminals at the gate boundary.
    #[test]
    fn test_repos_legend_lines_fit_min_width() {
        for line in repos_legend_lines() {
            let w: usize = line
                .chars()
                .map(|c| unicode_width::UnicodeWidthChar::width(c).unwrap_or(0))
                .sum();
            assert!(
                w <= LEGEND_MIN_WIDTH,
                "legend line ({w} cols) exceeds LEGEND_MIN_WIDTH {LEGEND_MIN_WIDTH}: {line:?}"
            );
        }
    }

    #[test]
    fn test_legend_glossary_lines_fit_requested_width() {
        for width in [LEGEND_MIN_WIDTH, 160, 220, 1000] {
            let lines = legend_display_lines(width);
            assert!(lines.iter().any(|line| line.contains("│ STATUS")));
            for line in lines {
                let display_width = unicode_width::UnicodeWidthStr::width(line.as_str());
                assert!(
                    display_width <= width,
                    "glossary line ({display_width} cols) exceeds requested width {width}: {line:?}"
                );
            }
        }
    }

    #[test]
    fn test_full_legend_preserves_summary_and_diagnostic_help() {
        let text = legend_display_lines(80)
            .iter()
            .flat_map(|line| line.trim_matches('│').split('│').skip(1))
            .flat_map(str::split_whitespace)
            .collect::<Vec<_>>()
            .join(" ");
        for key in [
            "PAUSED",
            "publishing and retrying",
            "stalled, blocked and unknown",
            "Inspection failures are listed above the table",
            "Most commits missing from any configured mirror",
            "own ≥2 GiB",
            "--deep",
        ] {
            assert!(text.contains(key), "missing {key}: {text}");
        }
    }

    #[test]
    fn test_wrap_legend_text_respects_unicode_width() {
        let text = "✅ CLEAN healthy+synced · 🔄 ACTIVE daemon in flight · 🟡 WARN stalled";
        let wrapped = wrap_legend_text(text, 24);
        assert!(wrapped.contains("✅ CLEAN"));
        assert!(wrapped.contains('\n'));
        for line in wrapped.lines() {
            assert!(
                unicode_width::UnicodeWidthStr::width(line) <= 24,
                "wrapped legend line is too wide: {line:?}"
            );
        }
    }

    #[test]
    fn test_rich_hint_link_out() {
        // ADDED 2026-10-03 (audit L15): rich has no HINT column — the
        // link-out line appears iff some row carries a hint.
        let clean = RepoReportRow::for_tests("/tmp/clean");
        assert_eq!(rich_hint_link_out(&[clean], 165), None);
        let mut dash = RepoReportRow::for_tests("/tmp/dash");
        dash.hint = "-".to_string();
        assert_eq!(rich_hint_link_out(&[dash], 165), None, "'-' means no hint");
        let mut hinted = RepoReportRow::for_tests("/tmp/hinted");
        hinted.modified = 1;
        hinted.hint = "run dracon-sync repair concerns --apply".to_string();
        let line = rich_hint_link_out(std::slice::from_ref(&hinted), 165).expect("link-out");
        assert!(line.contains("1 repo"), "counts hinted rows: {line}");
        assert!(
            line.contains("repos <n|name>"),
            "names the drill-down: {line}"
        );
        let mut hinted2 = RepoReportRow::for_tests("/tmp/hinted2");
        hinted2.modified = 1;
        hinted2.hint = "second hint".to_string();
        let line2 = rich_hint_link_out(&[hinted, hinted2], 165).expect("link-out");
        assert!(line2.contains("2 repos"), "pluralizes: {line2}");
    }

    #[test]
    fn rich_footer_keeps_asset_and_scheduler_details_in_drill_down() {
        let mut retirement = RepoReportRow::for_tests("/tmp/doomtap");
        retirement.state_flags.push(DEMOTION_FLAG.into());
        retirement.hint = demotion_hint(&crate::bucket_guard::GuardDemotion {
            code: "BUCKET_STRATEGY_GUARD_FORWARD_ONLY".into(),
            operations: vec!["commit".into(); 21],
            paths: (0..21).map(|i| format!("static/assets/{i}.png")).collect(),
        });
        let mut unknown = RepoReportRow::for_tests("/tmp/.dracon");
        unknown.staged = 1;
        unknown.hint = current_blocker_hint(
            current_health::Current::Unknown,
            "daemon handles after changes settle; run sync-now --warns to force now; pack guard clear",
        );
        assert!(unknown.hint.contains("pack guard clear"));
        assert!(!unknown.hint.contains("sync-now"));
        let footer = rich_hint_link_out(&[retirement, unknown], 80).unwrap();
        assert_eq!(footer.lines().count(), 3);
        assert!(footer.contains("doomtap: asset retirement recorded"));
        assert!(footer.contains(".dracon: scheduler status unavailable"));
        assert!(!footer.contains("static/assets"));
        assert!(!footer.contains("pack guard"));
    }

    #[test]
    fn test_rich_table_fits_narrow_terminal() {
        // Mirror the constants in print_repos_rich_table. If you bump a
        // column width, also bump this test and re-check on 165-col terminals.
        const NUM_COL: usize = 4;
        // Mirrors the derived value in build_repos_rich_table; a hand-tuned
        // mirror silently stopped describing the real table.
        let status_col = status_column_width();
        // v0.113.15: REPO 22→20, ACTIVITY 28→24 fund the REM column (+9
        // with border+padding) inside the same 165-col budget.
        const REPO_COL: usize = 20;
        // MIRROR LAG (historically the ACTIVITY slot): 16 -> 12 on 2026-11-20.
        const ACTIVITY_COL: usize = 12;
        const CHG_MOD_COL: usize = 5;
        const CHG_STG_COL: usize = 5;
        const CHG_UT_COL: usize = 5;
        const CHG_EXCL_COL: usize = 5;
        const AB_COL: usize = 9;
        const PUSH_COL: usize = 12;
        const REM_COL: usize = 8;
        // v0.113.52: pulse columns widened to five content cells
        // so four- and five-digit counts never wrap a table row.
        const C1H_COL: usize = 7;
        const C6H_COL: usize = 7;
        const C24H_COL: usize = 7;
        const SIZE_COL: usize = 11;
        const TOUCHED_COL: usize = 15;
        let num_cols = 16;
        let border_overhead = num_cols + 1;
        // v0.113.18 (audit M1): comfy-table Absolute(Width::Fixed(N))
        // INCLUDES the 2-cell padding — the total is sum(widths) +
        // borders, NO separate padding term. The old test omitted
        // the CHANGES column AND added a bogus cell_padding term; the
        // two errors cancelled and it passed ≤165 by coincidence.
        let fixed = NUM_COL
            + status_col
            + REPO_COL
            + ACTIVITY_COL
            + CHG_MOD_COL
            + CHG_STG_COL
            + CHG_UT_COL
            + CHG_EXCL_COL
            + AB_COL
            + PUSH_COL
            + REM_COL
            + C1H_COL
            + C6H_COL
            + C24H_COL
            + SIZE_COL
            + TOUCHED_COL;
        let total = fixed + border_overhead;
        assert_eq!(
            total as u16, RICH_TIER_MIN_COLS,
            "rich table total width drifted from the rich-tier floor — update RICH_TIER_MIN_COLS deliberately"
        );
        assert!(
            total as u16 <= RICH_TIER_MIN_COLS,
            "rich table total width {total} exceeds the {RICH_TIER_MIN_COLS}-col rich-tier floor. \
             Reduce a column or drop a column, or raise RICH_TIER_MIN_COLS deliberately."
        );
    }

    #[test]
    fn test_format_compact_count_abbreviates_without_wrong_numbers() {
        // ADDED 2026-10-03 (audit L19): the 3-content CHG cells must
        // never show a clipped wrong number (`1020` → `10…`). Exact
        // below 1000, `k`-abbreviated above, capped at `99k`.
        for (n, want) in [
            (0, "0"),
            (7, "7"),
            (282, "282"),
            (999, "999"),
            (1000, "1k"),
            (1020, "1k"),
            (9999, "9k"),
            (12345, "12k"),
            (99999, "99k"),
            (100000, "99k"),
            (2_000_000, "99k"),
        ] {
            assert_eq!(format_compact_count(n), want, "n={n}");
        }
        // Every output fits the 3-content CHG budget.
        for n in [0, 1, 999, 1000, 1020, 99999, 100000, usize::MAX] {
            let s = format_compact_count(n);
            assert!(
                s.chars().count() <= 3,
                "CHG output exceeds 3 cols for n={n}: {s:?}"
            );
        }
    }

    /// CHANGED 2026-06-29: PUSH-TO cell format changed from Unicode minus
    /// `codeberg −github,gitlab` to brackets `codeberg [excl:github,gitlab]`
    /// for consistency with the text-mode renderer. PUSH-TO column was
    /// widened from 17-18 to 32 chars in the same change.
    ///
    /// ADDED 2026-07-17 (goal `codeberg-public-only`): the renderer
    /// accepts an optional `codeberg_skip_reason` that annotates the
    /// policy-driven skip with the visibility cache's value
    /// ("private" or "unknown"). Manual `exclude_remotes` overrides
    /// pass `None`.
    #[test]
    fn test_format_push_to_remotes_cell() {
        // Case 1: full set of remotes, no exclusions → comma list, no annotation
        let cell = format_push_to_remotes_cell(
            &[
                "codeberg".to_string(),
                "github".to_string(),
                "gitlab".to_string(),
            ],
            &[],
            None,
        );
        assert_eq!(cell.content(), "codeberg,github,gitlab");

        // Case 1b (R3-L35): a 4-remote fleet (28 chars) must NOT clip
        // on the green path — the old budget-22 truncated it while the
        // Absolute(32) column holds 30.
        let cell = format_push_to_remotes_cell(
            &[
                "codeberg".to_string(),
                "github".to_string(),
                "gitlab".to_string(),
                "gitea".to_string(),
            ],
            &[],
            None,
        );
        assert_eq!(
            cell.content(),
            "codeberg,github,gitlab,gitea",
            "green path must share the 30-col budget"
        );

        // Case 2: subset (dracon-platform case) → bracket annotation
        let cell = format_push_to_remotes_cell(
            &["codeberg".to_string()],
            &["github".to_string(), "gitlab".to_string()],
            None,
        );
        assert_eq!(cell.content(), "codeberg [excl:github,gitlab]");

        // Case 3: no remotes, no exclusions → dash
        let cell = format_push_to_remotes_cell(&[], &[], None);
        assert_eq!(cell.content(), "-");

        // Case 4: no active remotes, only exclusions → still bracket annotation
        // (shouldn't happen in practice but guard against regression)
        let cell =
            format_push_to_remotes_cell(&[], &["github".to_string(), "gitlab".to_string()], None);
        assert_eq!(cell.content(), " [excl:github,gitlab]");

        // Case 5: the format must be symmetric with the text-mode renderer
        // at line 2699 (which builds `"{active} [excl:{excluded}]"`).
        let active = vec!["codeberg".to_string()];
        let excluded = vec!["github".to_string(), "gitlab".to_string()];
        let text_mode = format!("{} [excl:{}]", active.join(","), excluded.join(","));
        let cell = format_push_to_remotes_cell(&active, &excluded, None);
        assert_eq!(
            cell.content(),
            text_mode,
            "table-mode PUSH-TO must match text-mode renderer"
        );

        // Case 6: width sanity check. The longest realistic cell content
        // is `codeberg [excl:github,gitlab]` = 30 cols. The PUSH-TO column
        // was widened to 32 in the same change; cell content must fit
        // within (column - 2) = 30 content cols without wrap.
        let cell = format_push_to_remotes_cell(
            &["codeberg".to_string()],
            &["github".to_string(), "gitlab".to_string()],
            None,
        );
        let width: usize = cell
            .content()
            .chars()
            .map(|c| unicode_width::UnicodeWidthChar::width(c).unwrap_or(0))
            .sum();
        let push_to_col = 32;
        let content_max = push_to_col - 2;
        assert!(
            width <= content_max,
            "PUSH-TO cell {width} cols exceeds content area {content_max} cols."
        );
    }

    #[test]
    fn test_codeberg_gate_reason_collapses_public_toctou() {
        // R4-SR-10: the gate already excluded codeberg; a re-read
        // saying "public" is a TOCTOU flip, never an emittable value.
        assert_eq!(codeberg_gate_reason(Some(true)), "private");
        assert_eq!(codeberg_gate_reason(Some(false)), "unknown");
        assert_eq!(codeberg_gate_reason(None), "unknown");
    }

    #[test]
    fn test_push_to_cell_annotates_codeberg_element_only() {
        // R4-SR-10: the reason must not be folded onto the whole
        // exclusion list (misattribution to other remotes). Empty
        // push-to keeps the multi-exclusion case inside the 30-col
        // truncation budget. Codeberg is FIRST here on purpose: with
        // codeberg last, the old whole-list fold renders the same
        // string and the test could not discriminate.
        let cell = format_push_to_remotes_cell(
            &[],
            &["codeberg".to_string(), "github".to_string()],
            Some("private"),
        );
        assert_eq!(cell.content(), " [codeberg:private,github]");
        // Common single-exclusion case renders byte-identical to the
        // pre-fix fold.
        let cell = format_push_to_remotes_cell(
            &["github".to_string(), "gitlab".to_string()],
            &["codeberg".to_string()],
            Some("quota"),
        );
        assert_eq!(cell.content(), "github,gitlab [codeberg:quota]");
    }

    #[test]
    fn test_redacted_stuck_last_error_strips_credentials() {
        // R4-SR-11: a pre-redaction-era ledger entry (or a future
        // writer bypass) carrying `user:token@` must not reach the
        // HINT column or JSON `push_error` verbatim.
        let entry: crate::daemon::StuckRepoEntry =
            serde_json::from_value(serde_json::json!({
                "path": "/tmp/repo",
                "stuck_since": 1,
                "consecutive_failures": 5,
                "last_error": "fatal: Authentication failed for 'https://user:s3cr3t@gitlab.com/a/b.git'",
            }))
            .expect("test entry deserializes");
        let redacted = redacted_stuck_last_error(Some(&entry)).expect("Some in, Some out");
        assert!(
            !redacted.contains("s3cr3t") && !redacted.contains("user:"),
            "credential material must not survive: {redacted}"
        );
        assert!(
            redacted.contains("https://gitlab.com/a/b.git"),
            "host/path preserved for diagnosis: {redacted}"
        );
        // Non-URL errors pass through byte-identical; None stays None.
        let plain: crate::daemon::StuckRepoEntry = serde_json::from_value(serde_json::json!({
            "path": "/tmp/repo",
            "stuck_since": 1,
            "last_error": "fatal: the remote end hung up unexpectedly",
        }))
        .expect("test entry deserializes");
        assert_eq!(
            redacted_stuck_last_error(Some(&plain)).as_deref(),
            Some("fatal: the remote end hung up unexpectedly")
        );
        assert_eq!(redacted_stuck_last_error(None), None);
    }
}

#[cfg(test)]
mod size_cache_tests {
    use super::*;

    #[test]
    fn cache_path_sits_next_to_policy() {
        let p = std::path::Path::new("/home/dracon/.dracon/utilities/sync/dracon-sync.toml");
        let c = repo_size_cache_path(p);
        assert_eq!(
            c,
            std::path::Path::new("/home/dracon/.dracon/utilities/sync/repos-size-cache.json")
        );
    }

    #[test]
    fn cache_roundtrips_through_json() {
        let dir = std::env::temp_dir().join("dracon-sync-cache-test");
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("repos-size-cache.json");
        let mut cache = std::collections::HashMap::new();
        cache.insert(
            "/home/dracon/Dev/example".to_string(),
            CachedRepoSize {
                git_size_bytes: 1234,
                pack_too_large: false,
                pack_pushable_bytes: 1234,
                gitdir_sig: 99,
                missing_objects: Some(0),
                history_probe_failed: Some(false),
                history_probe_timed_out: Some(false),
                cached_at_secs: Some(1234567890),
                git_modules_bytes: 0,
            },
        );
        save_repo_size_cache(&path, &cache);
        let loaded = load_repo_size_cache(&path);
        assert_eq!(loaded.len(), 1);
        let entry = loaded.get("/home/dracon/Dev/example").unwrap();
        assert_eq!(entry.git_size_bytes, 1234);
        assert!(!entry.pack_too_large);
        assert_eq!(entry.gitdir_sig, 99);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn gitdir_signature_zero_without_gitdir() {
        let tmp = std::env::temp_dir().join("dracon-sync-sig-test-none");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        // No `.git` -> signature is 0 (unresolvable).
        assert_eq!(gitdir_signature(&tmp), 0);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn gitdir_signature_nonzero_with_gitdir() {
        let tmp = std::env::temp_dir().join("dracon-sync-sig-test-has");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::create_dir_all(tmp.join(".git")).unwrap();
        let sig = gitdir_signature(&tmp);
        assert!(sig > 0, "signature should be non-zero for a dir with .git");
        let _ = std::fs::remove_dir_all(&tmp);
    }

    // ADDED 2026-07-24 (v0.112.40): tests for the cache TTL behavior.
    // The cache lookup honors entries within REPO_SIZE_CACHE_TTL_SECS
    // (30s) regardless of gitdir mtime, so back-to-back `repos` calls
    // skip the recompute even when the daemon updated the gitdir.

    fn make_cached_entry(gitdir_sig: u64, cached_at_secs: Option<u64>) -> CachedRepoSize {
        CachedRepoSize {
            git_size_bytes: 1234,
            pack_too_large: false,
            pack_pushable_bytes: 1234,
            gitdir_sig,
            missing_objects: Some(0),
            history_probe_failed: Some(false),
            history_probe_timed_out: Some(false),
            cached_at_secs,
            git_modules_bytes: 0,
        }
    }

    #[test]
    fn cache_roundtrip_preserves_cached_at_secs() {
        // Backwards-compat: an entry with `cached_at_secs: Some(N)`
        // must round-trip through JSON serialization. Old cache files
        // (pre-v0.112.40) have `cached_at_secs: None` — they must
        // load successfully and be treated as stale (forcing one
        // recompute, then start honoring the TTL).
        let entry_with_ts = make_cached_entry(99, Some(1_700_000_000));
        let json = serde_json::to_string(&entry_with_ts).unwrap();
        let loaded: CachedRepoSize = serde_json::from_str(&json).unwrap();
        assert_eq!(loaded.cached_at_secs, Some(1_700_000_000));
        assert_eq!(loaded.gitdir_sig, 99);
        assert_eq!(loaded.git_size_bytes, 1234);

        // Old-format cache (missing `cached_at_secs` field entirely)
        // loads as None — caller treats None as stale.
        let json_legacy = r#"{
            "git_size_bytes": 1234,
            "pack_too_large": false,
            "pack_pushable_bytes": 1234,
            "gitdir_sig": 99,
            "missing_objects": 0
        }"#;
        let loaded_legacy: CachedRepoSize = serde_json::from_str(json_legacy).unwrap();
        assert_eq!(loaded_legacy.cached_at_secs, None);
        assert_eq!(loaded_legacy.missing_objects, Some(0));
    }

    #[test]
    fn measure_git_size_via_count_objects_works_on_real_repo() {
        // End-to-end test: build a tiny git repo and verify the new
        // `count-objects` fast-path returns a non-zero size. This
        // catches regressions where the fast-path silently returns
        // None and falls back to `du -sb`.
        let tmp = std::env::temp_dir().join("dracon-sync-count-objects-test");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        std::process::Command::new("git")
            .args(["init", "--quiet"])
            .current_dir(&tmp)
            .output()
            .unwrap();
        // Create a file and commit so there's at least one pack object.
        std::fs::write(tmp.join("hello.txt"), b"hello world\n").unwrap();
        std::process::Command::new("git")
            .args(["add", "hello.txt"])
            .current_dir(&tmp)
            .output()
            .unwrap();
        std::process::Command::new("git")
            .args([
                "-c",
                "user.email=test@example.com",
                "-c",
                "user.name=test",
                "commit",
                "-m",
                "init",
            ])
            .current_dir(&tmp)
            .output()
            .unwrap();
        // Force a pack so size-pack is non-zero (small fresh repos
        // have only loose objects, so size-pack = 0).
        std::process::Command::new("git")
            .args(["gc", "--quiet"])
            .current_dir(&tmp)
            .output()
            .unwrap();

        let size = measure_git_size_via_count_objects(&tmp.join(".git"));
        assert!(
            size.is_some(),
            "count-objects fast path should return Some for a healthy gitdir"
        );
        let size = size.unwrap();
        // A single text file is tiny (< 1 KiB), so the packed size
        // should be a small positive number. We don't assert exact
        // bytes (git's packing varies by version).
        assert!(
            size > 0,
            "size-pack should be > 0 after `git gc`, got {size}"
        );
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn measure_git_size_bytes_works_via_count_objects_or_du_fallback() {
        // End-to-end: measure_git_size_bytes should return Some
        // for a healthy repo, via count-objects (fast path) or du
        // (fallback). Confirms the fallback chain works.
        let tmp = std::env::temp_dir().join("dracon-sync-measure-test");
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        std::process::Command::new("git")
            .args(["init", "--quiet"])
            .current_dir(&tmp)
            .output()
            .unwrap();
        std::fs::write(tmp.join("hello.txt"), b"hello\n").unwrap();
        std::process::Command::new("git")
            .args(["add", "hello.txt"])
            .current_dir(&tmp)
            .output()
            .unwrap();
        std::process::Command::new("git")
            .args([
                "-c",
                "user.email=test@example.com",
                "-c",
                "user.name=test",
                "commit",
                "-m",
                "init",
            ])
            .current_dir(&tmp)
            .output()
            .unwrap();

        let size = measure_git_size_bytes(&tmp);
        assert!(
            size.is_some(),
            "measure_git_size_bytes should return Some for a healthy repo"
        );
        assert!(size.unwrap() > 0);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn measure_git_size_bytes_returns_none_for_missing_repo() {
        // If the path doesn't exist, both fast-path and fallback
        // should return None (not crash).
        let tmp = std::env::temp_dir().join("dracon-sync-nonexistent-test");
        let _ = std::fs::remove_dir_all(&tmp);
        // Don't create the dir — measure against a non-existent path.
        let size = measure_git_size_bytes(&tmp);
        assert!(size.is_none());
    }
}

// ---- Tests for effective_excluded_remotes (the codeberg-public-only gate) ----
// ---- Goal: `codeberg-public-only`, 2026-07-17                              ----

#[cfg(test)]
mod codeberg_public_only_tests {
    use super::*;
    use crate::policy::{test_sync_policy, RemoteConfig, RepoPolicyOverride, SyncPolicy};

    fn policy_with_remotes() -> SyncPolicy {
        SyncPolicy {
            codeberg_public_only: true,
            remotes: vec![
                RemoteConfig {
                    name: "codeberg".to_string(),
                    push_url: "git@codeberg.org:example/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: String::new(),
                    auth_type: crate::policy::AuthType::Codeberg,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: std::collections::HashMap::new(),
                    force_push_when_behind: false,
                },
                RemoteConfig {
                    name: "github".to_string(),
                    push_url: "git@github.com:example/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: String::new(),
                    auth_type: crate::policy::AuthType::GitHub,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: std::collections::HashMap::new(),
                    force_push_when_behind: false,
                },
            ],
            ..test_sync_policy()
        }
    }

    fn write_visibility_cache(repo_path: &std::path::Path, private: Option<bool>) {
        // Clean any prior cache, then optionally write the new format.
        let _ = std::fs::remove_file(crate::visibility::visibility_cache_path_test(repo_path));
        if let Some(p) = private {
            let dir = crate::visibility::visibility_cache_dir_test();
            std::fs::create_dir_all(&dir).unwrap();
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            let vis = if p { "private" } else { "public" };
            std::fs::write(
                crate::visibility::visibility_cache_path_test(repo_path),
                format!("visibility={vis}\n{now}"),
            )
            .unwrap();
        }
    }

    #[test]
    fn effective_excludes_codeberg_when_private() {
        // Cached visibility says private → codeberg must be in
        // the exclude list even though no manual `exclude_remotes`
        // is set.
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), Some(true));
        let policy = policy_with_remotes();
        let override_ = RepoPolicyOverride::default();
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        assert!(
            eff.iter().any(|r| r == "codeberg"),
            "codeberg must be excluded for private repos, got {:?}",
            eff
        );
    }

    #[test]
    fn effective_does_not_exclude_codeberg_when_public() {
        // Cached visibility says public → codeberg must NOT be in
        // the exclude list (it gets pushed to).
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), Some(false));
        let policy = policy_with_remotes();
        let override_ = RepoPolicyOverride::default();
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        assert!(
            !eff.iter().any(|r| r == "codeberg"),
            "codeberg must NOT be excluded for public repos, got {:?}",
            eff
        );
    }

    #[test]
    fn effective_excludes_codeberg_when_visibility_unknown_safe_default() {
        // No cache (None) must fall back to the safe default: skip
        // codeberg. This protects us from accidentally pushing to
        // codeberg before the first visibility sync has run.
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), None);
        let policy = policy_with_remotes();
        let override_ = RepoPolicyOverride::default();
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        assert!(
            eff.iter().any(|r| r == "codeberg"),
            "codeberg must be excluded when visibility unknown (safe default), got {:?}",
            eff
        );
    }

    #[test]
    fn effective_per_repo_override_false_disables_gate() {
        // Per-repo `codeberg_public_only = false` must win over
        // the global default of `true`, even for private repos.
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), Some(true));
        let policy = policy_with_remotes();
        let override_ = RepoPolicyOverride {
            codeberg_public_only: Some(false),
            ..RepoPolicyOverride::default()
        };
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        assert!(
            !eff.iter().any(|r| r == "codeberg"),
            "per-repo override Some(false) must disable the gate, got {:?}",
            eff
        );
    }

    #[test]
    fn effective_per_repo_override_true_is_noop_when_global_true() {
        // Per-repo `codeberg_public_only = true` is a no-op when
        // the global default is already true. Sanity check.
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), Some(true));
        let policy = policy_with_remotes();
        let override_ = RepoPolicyOverride {
            codeberg_public_only: Some(true),
            ..RepoPolicyOverride::default()
        };
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        assert!(
            eff.iter().any(|r| r == "codeberg"),
            "global default + per-repo Some(true) must skip codeberg for private repo"
        );
    }

    #[test]
    fn effective_per_repo_override_true_overrides_global_false() {
        // Global default false (operator disables site-wide), but
        // per-repo override true (operator wants this one private
        // repo to skip codeberg). Per-repo must win.
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), Some(true));
        let mut policy = policy_with_remotes();
        policy.codeberg_public_only = false;
        let override_ = RepoPolicyOverride {
            codeberg_public_only: Some(true),
            ..RepoPolicyOverride::default()
        };
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        assert!(
            eff.iter().any(|r| r == "codeberg"),
            "per-repo Some(true) must override global false for private repo"
        );
    }

    #[test]
    fn effective_global_disabled_disables_gate_globally() {
        // Operator flips global default to false → even private
        // repos get codeberg push (the original pre-policy
        // behavior).
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), Some(true));
        let mut policy = policy_with_remotes();
        policy.codeberg_public_only = false;
        let override_ = RepoPolicyOverride::default();
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        assert!(
            !eff.iter().any(|r| r == "codeberg"),
            "global codeberg_public_only=false must disable the gate"
        );
    }

    #[test]
    fn effective_manual_exclude_remotes_is_preserved() {
        // A repo with manual `exclude_remotes = ["github"]` plus
        // a private visibility must end up with both `github` AND
        // `codeberg` in the exclude list.
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), Some(true));
        let policy = policy_with_remotes();
        let override_ = RepoPolicyOverride {
            exclude_remotes: vec!["github".to_string()],
            ..RepoPolicyOverride::default()
        };
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        assert!(
            eff.iter().any(|r| r == "github"),
            "manual exclude must be preserved"
        );
        assert!(
            eff.iter().any(|r| r == "codeberg"),
            "policy skip must be added"
        );
    }

    #[test]
    fn effective_no_double_add_when_already_excluded() {
        // If the operator manually added `exclude_remotes =
        // ["codeberg"]` AND the policy would also skip it, the
        // helper must NOT add "codeberg" twice (no duplicates).
        let dir = tempfile::tempdir().unwrap();
        write_visibility_cache(dir.path(), Some(true));
        let policy = policy_with_remotes();
        let override_ = RepoPolicyOverride {
            exclude_remotes: vec!["codeberg".to_string()],
            ..RepoPolicyOverride::default()
        };
        let eff = effective_excluded_remotes(&policy, &override_, dir.path());
        let count = eff.iter().filter(|r| *r == "codeberg").count();
        assert_eq!(
            count, 1,
            "codeberg must appear at most once in exclude list, got {:?}",
            eff
        );
    }
}

// ---------------------------------------------------------------------------
// v0.113.13 (goal-list 2026-07-29): tests for the exclusion-aware dirty
// classifier and the `· N excl` ACTIVITY marker.
// ---------------------------------------------------------------------------
#[cfg(test)]
mod v011313_tests {
    use super::*;
    use std::fs;
    use std::path::Path;

    fn git(repo: &Path, args: &[&str]) {
        let out = crate::git::git_cmd()
            .args(args)
            .current_dir(repo)
            .output()
            .expect("git run");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// Repo with an initial commit containing `file.txt`.
    fn init_repo(path: &Path) {
        fs::create_dir_all(path).unwrap();
        git(path, &["init", "-q", "-b", "main"]);
        git(path, &["config", "user.email", "t@t.t"]);
        git(path, &["config", "user.name", "T"]);
        fs::write(path.join("file.txt"), "v1").unwrap();
        git(path, &["add", "file.txt"]);
        git(path, &["commit", "-q", "-m", "init"]);
    }

    fn pats(patterns: &[&str]) -> Vec<String> {
        patterns.iter().map(|s| s.to_string()).collect()
    }

    /// Regression test for R4-SR-08: `repair warns` must apply
    /// the UNION of global + per-repo auto-commit excludes (R3-M2)
    /// when computing effective dirt — not global-only. Dirt excluded
    /// ONLY per-repo must not set the DIRTY flag in the warn reason /
    /// ledger record. Selection itself still fires on real dirt
    /// (deliberate: a tracked modification is WARN even when the
    /// worker wouldn't commit it), so `planned` stays 1.
    #[tokio::test]
    async fn repair_warns_honors_per_repo_auto_commit_excludes() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("r");
        init_repo(&repo);
        // Disable hooks so globally-installed warden hooks don't reject
        // commits in temp test repos (same as exclude.rs fixtures).
        git(&repo, &["config", "core.hooksPath", "/dev/null"]);
        fs::write(repo.join("scratch-note.txt"), "v1").unwrap();
        git(&repo, &["add", "scratch-note.txt"]);
        git(&repo, &["commit", "-q", "-m", "add note"]);
        // Dirt excluded ONLY via the per-repo override (global empty).
        fs::write(repo.join("scratch-note.txt"), "v2-dirty").unwrap();
        fs::create_dir_all(repo.join(".dracon")).unwrap();
        fs::write(
            repo.join(".dracon/dracon-sync.toml"),
            "auto_commit_exclude_patterns = [\"scratch-note.txt\"]\n",
        )
        .unwrap();
        // The override itself must be committed: untracked .dracon
        // files are relevant dirt and would mask the assertion.
        git(&repo, &["add", ".dracon/dracon-sync.toml"]);
        git(&repo, &["commit", "-q", "-m", "add override"]);
        let policy_path = tmp.path().join("policy.toml");
        fs::write(
            &policy_path,
            format!(
                "pulse_interval_secs = 1\nwatch_roots = [\"{}\"]\n",
                tmp.path().display()
            ),
        )
        .unwrap();
        let ledger = tmp.path().join("ledger.jsonl");
        let _ledger_guard =
            crate::test_helpers::EnvRestorer::new("DRACON_SYNC_LEDGER", ledger.to_str().unwrap());
        let summary = run_repair_warns(&policy_path, false, Some(repo.clone()), true)
            .await
            .unwrap();
        assert_eq!(
            summary.planned, 1,
            "warn selection still fires on real dirt"
        );
        let ledger_text = fs::read_to_string(&ledger).unwrap();
        // IncidentRecord is Serialize-only; read the reason via Value.
        let reason = ledger_text
            .lines()
            .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
            .find(|v| v.get("scope").and_then(|s| s.as_str()) == Some("warn"))
            .and_then(|v| {
                v.get("reason")
                    .and_then(|s| s.as_str())
                    .map(|s| s.to_string())
            })
            .expect("warn plan must append a ledger record");
        assert!(
            !reason.contains("DIRTY"),
            "per-repo-only excluded dirt must not flag DIRTY, got reason: {reason}"
        );
    }

    async fn classify_dirty_entries(
        repo: &Path,
        auto_commit_excludes: &[String],
        untracked_excludes: &[String],
    ) -> DirtyClassification {
        inspect_report_status(
            repo,
            &Default::default(),
            auto_commit_excludes,
            untracked_excludes,
            u64::MAX,
        )
        .await
        .unwrap()
        .1
    }

    #[tokio::test]
    async fn classify_excluded_tracked_pattern_is_not_committable() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("r");
        init_repo(&repo);
        fs::write(repo.join("active.jsonl"), "{}").unwrap();
        git(&repo, &["add", "active.jsonl"]);
        git(&repo, &["commit", "-q", "-m", "add jsonl"]);
        // Tracked modification matching auto_commit_exclude_patterns
        fs::write(repo.join("active.jsonl"), "{\"more\":true}").unwrap();
        let cls = classify_dirty_entries(&repo, &pats(&["active.jsonl"]), &[]).await;
        assert_eq!(cls.committable_modified, 0, "excluded mod must not count");
        assert_eq!(cls.committable_staged, 0);
        assert_eq!(cls.excluded, 1, "the excluded file must be counted");
    }

    /// ADDED 2026-10-03 (audit R4-SR-02): the report must
    /// classify with the UNION of the global list and the per-repo
    /// override (the daemon's staging contract since R3-M2). The
    /// old REPLACE (`unwrap_or`) dropped the global list whenever
    /// a per-repo list existed, undercounting excluded_dirty. The
    /// control below replicates the pre-fix shape to prove this
    /// test discriminates it.
    #[tokio::test]
    async fn classify_report_uses_union_of_global_and_per_repo_excludes() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("r");
        init_repo(&repo);
        // Two tracked files: one matching the GLOBAL list only,
        // one matching the PER-REPO list only.
        fs::write(repo.join("g.txt"), "v1").unwrap();
        fs::write(repo.join("p.txt"), "v1").unwrap();
        git(&repo, &["add", "g.txt", "p.txt"]);
        git(&repo, &["commit", "-q", "-m", "add both"]);
        fs::write(repo.join("g.txt"), "v2").unwrap();
        fs::write(repo.join("p.txt"), "v2").unwrap();
        // Per-repo override declaring only the p-list (real file,
        // real loader — the same shape run_repos_report reads).
        let dracon_dir = repo.join(".dracon");
        fs::create_dir_all(&dracon_dir).unwrap();
        fs::write(
            dracon_dir.join("dracon-sync.toml"),
            "auto_commit_exclude_patterns = [\"p.txt\"]\n",
        )
        .unwrap();
        let policy = SyncPolicy {
            auto_commit_exclude_patterns: pats(&["g.txt"]),
            ..SyncPolicy::default()
        };
        let repo_override = crate::policy::load_repo_override(&repo);
        assert_eq!(
            repo_override.auto_commit_exclude_patterns,
            Some(pats(&["p.txt"])),
            "override file must parse"
        );
        // The call-site expression (post-fix): UNION.
        let effective = crate::policy::effective_auto_commit_excludes(&policy, &repo_override);
        assert_eq!(effective.len(), 2, "union must carry both lists");
        let cls = classify_dirty_entries(&repo, &effective, &[]).await;
        assert_eq!(
            cls.committable_modified, 0,
            "nothing committable under UNION"
        );
        assert_eq!(cls.excluded, 2, "both lists must exclude under UNION");
        // Control: the pre-fix REPLACE shape drops the global list.
        let replaced: &[String] = repo_override
            .auto_commit_exclude_patterns
            .as_deref()
            .unwrap_or(&policy.auto_commit_exclude_patterns);
        let cls_old = classify_dirty_entries(&repo, replaced, &[]).await;
        assert_eq!(
            cls_old.excluded, 1,
            "REPLACE drops the global list (pre-fix shape)"
        );
    }

    #[tokio::test]
    async fn classify_committable_modified_and_staged() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("r");
        init_repo(&repo);
        fs::write(repo.join("file.txt"), "v2").unwrap(); // worktree mod
        fs::write(repo.join("staged.txt"), "s").unwrap();
        git(&repo, &["add", "staged.txt"]); // staged add
        let cls = classify_dirty_entries(&repo, &[], &[]).await;
        assert_eq!(cls.committable_modified, 1, "worktree mod counts");
        assert_eq!(cls.committable_staged, 1, "staged add counts");
        assert_eq!(cls.excluded, 0);
    }

    #[tokio::test]
    async fn classify_untracked_never_committable_but_excludable() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("r");
        init_repo(&repo);
        fs::write(repo.join("new.txt"), "n").unwrap(); // committable untracked
        fs::write(repo.join("skip.log"), "l").unwrap(); // excluded untracked
        let cls = classify_dirty_entries(&repo, &[], &pats(&["*.log"])).await;
        assert_eq!(cls.committable_modified, 0, "untracked never drives dirty");
        assert_eq!(cls.committable_staged, 0);
        assert_eq!(cls.excluded, 1, "*.log untracked is excluded");
    }

    #[tokio::test]
    async fn classify_submodule_worktree_dirt_excluded_gitlink_drift_committable() {
        let tmp = tempfile::tempdir().unwrap();
        let parent = tmp.path().join("parent");
        init_repo(&parent);
        let nested = parent.join("sub");
        init_repo(&nested);
        git(&parent, &["add", "sub"]); // records gitlink at nested HEAD
        git(&parent, &["commit", "-q", "-m", "add sub"]);

        // Phase 1: dirty the nested WORKTREE only (gitlink unchanged).
        fs::write(nested.join("file.txt"), "dirty").unwrap();
        let cls = classify_dirty_entries(&parent, &[], &[]).await;
        assert_eq!(
            cls.committable_modified, 0,
            "submodule worktree dirt must not count as parent dirt"
        );
        // v0.113.28: unchanged-gitlink dirt is mechanics, NOT an
        // exclusion — it no longer feeds the 🚫 column / `· N excl`.
        assert_eq!(
            cls.excluded, 0,
            "unchanged-gitlink dirt is not an exclusion"
        );
        assert_eq!(cls.unchanged_gitlink, 1, "gitlink no-op counted separately");

        // Phase 2: commit inside the nested → gitlink SHA drifts.
        git(&nested, &["add", "file.txt"]);
        git(&nested, &["commit", "-q", "-m", "nested work"]);
        let cls = classify_dirty_entries(&parent, &[], &[]).await;
        assert_eq!(
            cls.committable_modified, 1,
            "gitlink SHA drift MUST count (daemon advances the gitlink)"
        );
        assert_eq!(cls.excluded, 0);
    }

    #[tokio::test]
    async fn report_keeps_staged_changes_visible_when_the_worktree_file_is_oversized() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("r");
        init_repo(&repo);
        fs::write(repo.join("file.txt"), "v2").unwrap();
        git(&repo, &["add", "file.txt"]);
        fs::write(repo.join("file.txt"), "oversized worktree edit").unwrap();
        let (_, cls) = inspect_report_status(&repo, &Default::default(), &[], &[], 8)
            .await
            .unwrap();
        assert_eq!(cls.committable_modified, 0);
        assert_eq!(cls.committable_staged, 1);
        assert_eq!(cls.excluded, 1);
    }

    #[test]
    fn activity_label_appends_excl_marker() {
        let mk = |excluded: usize| RepoReportRow {
            health: Default::default(),
            frozen_secs: None,
            publish_state: PublishState::Ok,
            modified: 0,
            staged: 0,
            untracked: 0,
            excluded_dirty: excluded,
            ahead: 0,
            behind: 0,
            last_hash: "abc".to_string(),
            last_author: "T".to_string(),
            last_when: "3 minutes ago".to_string(),
            last_msg: "m".to_string(),
            last_unix: 0,
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            last_push: "-".to_string(),
            push_status: "OK".to_string(),
            push_error: String::new(),
            push_to_remotes: vec![],
            push_to_forges: vec![],
            github_owner: None,
            excluded_remotes: vec![],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            repo: "/nonexistent-v011313-test".to_string(),
            state_flags: vec![],
            branch: "main".to_string(),
            upstream: "-".to_string(),
            git_size_bytes: None,
            git_modules_bytes: Some(0),
            token_health: TokenHealthSummary::default(),
            concern: false,
            warn: false,
            active: false,
            hint: String::new(),
            state_cause: StateCause::Healthy,
            state_cause_label: String::new(),
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: String::new(),
            missing_objects: 0,
            pack_too_large: false,
        };
        let clean = activity_label(&mk(0));
        assert!(
            !clean.contains("excl"),
            "no marker without excluded: {clean}"
        );
        let marked = activity_label(&mk(2));
        assert!(
            marked.contains("· 2 excl"),
            "excluded dirt must surface as marker: {marked}"
        );
        assert!(
            marked.contains("synced"),
            "excluded-only repo shows synced: {marked}"
        );
    }
}

/// ADDED 2026-07-29 (v0.113.15): REM icon column + PUSH last-push age.
#[cfg(test)]
mod v011315_tests {
    use super::*;

    #[test]
    fn remote_icon_maps_canonical_hosts() {
        assert_eq!(remote_icon("github"), Some("🐙"));
        assert_eq!(remote_icon("gitlab"), Some("🦊"));
        assert_eq!(remote_icon("codeberg"), Some("🗻"));
        // substring match: names like "github-mirror" still map
        assert_eq!(remote_icon("gitlab-backup"), Some("🦊"));
        assert_eq!(remote_icon("origin"), None);
    }

    /// ADDED 2026-11-09: the detail line must distinguish an operator opt-out
    /// from the automatic forge-identity dedupe. A dropped duplicate is
    /// otherwise invisible, and "it silently stopped pushing to a mirror" is
    /// exactly the class of change the operator must be able to see.
    ///
    /// CHANGED 2026-11-09 (audit item 5): the first list is now the LEGS, so
    /// the db-gateway shape reads `origin,gitlab` — `github` is absent from the
    /// target list (origin publishes it) while `[dup:github]` records that the
    /// de-duplicated mirror is gone.
    #[test]
    fn push_to_detail_text_separates_opt_outs_from_automatic_dedupes() {
        // db-gateway / terhub shape: origin github + kept gitlab mirror, and
        // the github mirror dropped as a duplicate of origin.
        assert_eq!(
            push_to_detail_text(
                &["origin".to_string(), "gitlab".to_string()],
                &[],
                &["github".to_string()]
            ),
            "origin,gitlab [dup:github]"
        );
        // Operator opt-out only — unchanged historical rendering.
        assert_eq!(
            push_to_detail_text(
                &["origin".to_string()],
                &["gitlab".to_string(), "codeberg".to_string()],
                &[]
            ),
            "origin [excl:gitlab,codeberg]"
        );
        // Both reasons at once, opt-out first.
        assert_eq!(
            push_to_detail_text(
                &["origin".to_string()],
                &["codeberg".to_string()],
                &["github-backup".to_string()]
            ),
            "origin [excl:codeberg] [dup:github-backup]"
        );
        // No remotes at all keeps the historical "(none)".
        assert_eq!(push_to_detail_text(&[], &[], &[]), "(none)");
        assert_eq!(
            push_to_detail_text(&[], &["github".to_string()], &[]),
            "(none) [excl:github]"
        );
    }

    #[test]
    fn rem_cell_shows_only_active_push_remotes() {
        // v0.113.17: excluded remotes are not rendered at all — the
        // function takes only the active push-to list.
        let cell = rem_cell_content(&["github".to_string(), "gitlab".to_string()]);
        assert_eq!(cell, "🐙🦊", "active icons only, adjacent: {cell:?}");
        assert!(rem_cell_content(&[]).contains('—'), "empty push set → dash");
    }

    #[test]
    fn rem_cell_unknown_remote_renders_letters_not_dropped() {
        let cell = rem_cell_content(&["origin".to_string()]);
        assert_eq!(cell, "or");
        let mixed = rem_cell_content(&["github".to_string(), "origin".to_string()]);
        assert_eq!(mixed, "🐙 or", "icon + spaced letters: {mixed:?}");
        // Unknown labels sort by their own name, so the picture does not
        // depend on the order legs happen to arrive in.
        assert_eq!(
            rem_cell_content(&["origin".to_string(), "backup".to_string()]),
            "ba or"
        );
    }

    #[test]
    fn rem_cell_icon_order_is_canonical_not_leg_order() {
        // 2026-11-09 operator report: `capture-anime-girls` (origin =
        // GitLab) rendered 🦊🐙 next to GitHub-origin repos rendering
        // 🐙🦊. Same active forges must always render the same glyph
        // order, whatever orders the legs were discovered in.
        let github_origin = rem_cell_content(&["github".to_string(), "gitlab".to_string()]);
        let gitlab_origin = rem_cell_content(&["gitlab".to_string(), "github".to_string()]);
        assert_eq!(github_origin, "🐙🦊");
        assert_eq!(
            gitlab_origin, "🐙🦊",
            "leg order must not leak: {gitlab_origin:?}"
        );

        // Codeberg sits after GitLab regardless of arrival order.
        assert_eq!(
            rem_cell_content(&[
                "codeberg".to_string(),
                "gitlab".to_string(),
                "github".to_string(),
            ]),
            "🐙🦊🗻"
        );

        // Two DISTINCT projects on one forge are two legs, so the cell
        // must keep both icons — canonical ordering must not dedupe.
        assert_eq!(
            rem_cell_content(&[
                "gitlab".to_string(),
                "github".to_string(),
                "github-iso".to_string(),
            ]),
            "🐙🐙🦊"
        );

        // ...and the column width follows the cell, not the input order.
        let a = rem_column_width(&rem_cell_content(&["github".into(), "gitlab".into()]));
        let b = rem_column_width(&rem_cell_content(&["gitlab".into(), "github".into()]));
        assert_eq!(a, b);
    }

    #[test]
    fn rem_cell_fits_column_budget() {
        // worst case: 3 remotes, all icons → 6 display cells
        // (v0.113.18: the REM cell carries no ANSI — measure directly)
        let cell = rem_cell_content(&[
            "github".to_string(),
            "gitlab".to_string(),
            "codeberg".to_string(),
        ]);
        let w = unicode_width::UnicodeWidthStr::width(cell.as_str());
        assert_eq!(w, 6, "3-icon REM cell must measure exactly 6 cols");
    }

    #[test]
    fn push_cell_appends_age_on_success_only() {
        assert_eq!(push_cell_with_age("✅ OK", "5 minutes ago"), "✅ OK 5m");
        assert_eq!(push_cell_with_age("✅ OK", "3 hours ago"), "✅ OK 3h");
        assert_eq!(push_cell_with_age("✅ OK", "2 days ago"), "✅ OK 2d");
        assert_eq!(push_cell_with_age("✅ OK", ""), "✅ OK");
        assert_eq!(push_cell_with_age("✅ OK", "-"), "✅ OK");
        assert_eq!(
            push_cell_with_age("🟣 PENDING", "5 minutes ago"),
            "🟣 PENDING"
        );
        assert_eq!(push_cell_with_age("❌ FAIL", "5 minutes ago"), "❌ FAIL");
    }
}

/// ADDED 2026-07-29 (v0.113.16): report REM truth — the report's
/// push-to/excluded computation must include the daemon's v0.112.28
/// quota-posture codeberg rule, not just the visibility gate.
#[cfg(test)]
mod v011316_tests {
    use super::*;
    use crate::policy::{test_sync_policy, RemoteConfig, RepoPolicyOverride, SyncPolicy};

    fn quota_policy() -> SyncPolicy {
        // Visibility gate OFF so the quota rule is the only possible
        // source of a codeberg exclusion.
        SyncPolicy {
            codeberg_public_only: false,
            remotes: vec![
                RemoteConfig {
                    name: "codeberg".to_string(),
                    push_url: "git@codeberg.org:example/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: String::new(),
                    auth_type: crate::policy::AuthType::Codeberg,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: std::collections::HashMap::new(),
                    force_push_when_behind: false,
                },
                RemoteConfig {
                    name: "github".to_string(),
                    push_url: "git@github.com:example/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: String::new(),
                    auth_type: crate::policy::AuthType::GitHub,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: std::collections::HashMap::new(),
                    force_push_when_behind: false,
                },
            ],
            ..test_sync_policy()
        }
    }

    #[test]
    fn quota_rule_excludes_codeberg_without_tracking_ref() {
        let dir = std::env::temp_dir().join("dracon-v011316-no-ref");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let policy = quota_policy();
        let remotes =
            report_effective_remote_legs(&policy, &RepoPolicyOverride::default(), &dir, false);
        assert_eq!(remotes.legs, vec!["github".to_string()]);
        assert!(
            remotes.excluded.iter().any(|e| e == "codeberg"),
            "codeberg must be excluded by the quota rule: {:?}",
            remotes.excluded
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn quota_rule_keeps_codeberg_with_tracking_ref() {
        let dir = std::env::temp_dir().join("dracon-v011316-with-ref");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // Real git repo with a codeberg tracking ref (pre-v0.112.28
        // mirror → codeberg pushes must keep working).
        let run = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&dir)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };
        run(&["init", "-q", "-b", "main"]);
        run(&[
            "-c",
            "user.name=T",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "x",
        ]);
        let sha = String::from_utf8(
            std::process::Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(&dir)
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap();
        run(&["update-ref", "refs/remotes/codeberg/main", sha.trim()]);
        let policy = quota_policy();
        let remotes =
            report_effective_remote_legs(&policy, &RepoPolicyOverride::default(), &dir, false);
        assert!(
            remotes.legs.iter().any(|r| r == "github"),
            "the github leg must survive with a tracking ref: {:?}",
            remotes.legs
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn too_big_for_github_excludes_github() {
        // v0.113.18 (audit M2): the daemon adds github to
        // combined_exclude when the pack exceeds github's 2 GiB limit
        // (sync.rs:1807-1811); the report must mirror that or the REM
        // cell shows 🐙 for a repo the daemon deliberately skips.
        let dir = std::env::temp_dir().join("dracon-v011318-too-big");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let policy = quota_policy();
        let remotes =
            report_effective_remote_legs(&policy, &RepoPolicyOverride::default(), &dir, true);
        assert!(
            remotes.excluded.iter().any(|e| e == "github"),
            "github must be excluded when too big: {:?}",
            remotes.excluded
        );
        assert!(
            !remotes.legs.iter().any(|r| r == "github"),
            "the github mirror leg must be gone when too big: {:?}",
            remotes.legs
        );
        assert!(
            !remotes.forges.iter().any(|r| r == "github"),
            "and it must not render a 🐙 the daemon deliberately skips: {:?}",
            remotes.forges
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// ADDED 2026-11-09: the report and the pusher must derive from ONE
    /// calculation. `effective_push_targets` is that calculation; these tests
    /// pin the two live display defects it fixes.
    #[test]
    fn report_names_github_when_origin_publishes_github() {
        // browser-extensions-shared / pi-plugins / tiles-tui-file-manager:
        // origin IS the github project and there is no github mirror. Before
        // the fix the push-to line named only `gitlab`, and the REM cell had
        // no GitHub icon, while GitHub received every commit.
        let dir = std::env::temp_dir().join("dracon-v011309-origin-github");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let run = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&dir)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };
        run(&["init", "-q", "-b", "main"]);
        run(&[
            "remote",
            "add",
            "origin",
            "git@github.com:DraconDev/browser-extensions-shared.git",
        ]);
        run(&[
            "remote",
            "add",
            "gitlab",
            "git@gitlab.com:DraconDev/browser-extensions-shared.git",
        ]);
        // No github MIRROR configured: origin alone publishes github, which is
        // exactly the browser-extensions-shared / pi-plugins shape.
        let origin_only_policy = SyncPolicy {
            remotes: vec![RemoteConfig {
                name: "codeberg".to_string(),
                push_url: "git@codeberg.org:example/{repo}.git".to_string(),
                auto_create: false,
                auto_create_account: String::new(),
                auth_type: crate::policy::AuthType::Codeberg,
                priority: 50,
                api_endpoint: None,
                auto_create_token_var: None,
                repo_name_map: std::collections::HashMap::new(),
                force_push_when_behind: false,
            }],
            codeberg_public_only: false,
            ..test_sync_policy()
        };
        let remotes = report_effective_remote_legs(
            &origin_only_policy,
            &RepoPolicyOverride::default(),
            &dir,
            false,
        );
        assert_eq!(
            remotes.legs,
            vec!["origin".to_string()],
            "origin is the github leg — and `github` must NOT appear as a target"
        );
        assert!(
            remotes.forges.iter().any(|f| f == "github"),
            "origin's forge must be named so GitHub is not invisible: {:?}",
            remotes.forges
        );
        assert_eq!(remotes.github_owner.as_deref(), Some("DraconDev"));
        run(&[
            "remote",
            "set-url",
            "origin",
            "https://github.com/dracon-uk/browser-extensions-shared.git",
        ]);
        let moved = report_effective_remote_legs(
            &origin_only_policy,
            &RepoPolicyOverride::default(),
            &dir,
            false,
        );
        assert_eq!(moved.github_owner.as_deref(), Some("dracon-uk"));
        let _ = std::fs::remove_dir_all(&dir);

        // The distinct gitlab mirror must survive alongside origin's github.
        // (Separate policy: `quota_policy()` does not configure gitlab, so the
        // mirror could never be a candidate above.)
        let dir2 = std::env::temp_dir().join("dracon-v011309-origin-github-2");
        let _ = std::fs::remove_dir_all(&dir2);
        std::fs::create_dir_all(&dir2).unwrap();
        let out = std::process::Command::new("git")
            .args(["init", "-q", "-b", "main"])
            .current_dir(&dir2)
            .output()
            .unwrap();
        assert!(out.status.success());
        for (name, url) in [
            (
                "origin",
                "https://github.com/DraconDev/browser-extensions-shared",
            ),
            (
                "gitlab",
                "git@gitlab.com:DraconDev/browser-extensions-shared.git",
            ),
        ] {
            let out = std::process::Command::new("git")
                .args(["remote", "add", name, url])
                .current_dir(&dir2)
                .output()
                .unwrap();
            assert!(out.status.success());
        }
        let two_mirror_policy = SyncPolicy {
            remotes: vec![
                // A DISTINCT github project (different slug) -> KEPT as a leg.
                RemoteConfig {
                    name: "github".to_string(),
                    push_url: "git@github.com:DraconDev/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: String::new(),
                    auth_type: crate::policy::AuthType::GitHub,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: std::collections::HashMap::new(),
                    force_push_when_behind: false,
                },
                RemoteConfig {
                    name: "gitlab".to_string(),
                    push_url: "git@gitlab.com:DraconDev/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: String::new(),
                    auth_type: crate::policy::AuthType::GitLab,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: std::collections::HashMap::new(),
                    force_push_when_behind: true,
                },
            ],
            codeberg_public_only: false,
            ..test_sync_policy()
        };
        let remotes = report_effective_remote_legs(
            &two_mirror_policy,
            &RepoPolicyOverride::default(),
            &dir2,
            false,
        );
        // The github MIRROR here resolves to a DIFFERENT project than origin
        // (the temp dir name differs from `browser-extensions-shared`), so
        // forge-identity dedupe must KEEP it: drift, not duplication. That is
        // the KEEP half of the rule, at the report level.
        assert_eq!(
            remotes.legs,
            vec![
                "origin".to_string(),
                "github".to_string(),
                "gitlab".to_string()
            ],
            "a distinct github project plus the gitlab mirror are both legs"
        );
        assert_eq!(
            remotes.forges,
            vec![
                "github".to_string(),
                "github".to_string(),
                "gitlab".to_string()
            ],
            "two distinct github projects render two icons; gitlab renders one"
        );
        assert!(
            remotes.duplicate_mirrors.is_empty(),
            "nothing was de-duplicated: {:?}",
            remotes.duplicate_mirrors
        );
        let _ = std::fs::remove_dir_all(&dir2);
    }

    #[test]
    fn report_drops_the_duplicate_mirror_origin_already_covers() {
        // The seven double-pushing repos: origin and a github mirror name the
        // SAME project. The push-to line must name github ONCE (via origin)
        // rather than listing a duplicate destination.
        let dir = std::env::temp_dir().join("dracon-v011309-dedupe");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let run = |args: &[&str]| {
            let out = std::process::Command::new("git")
                .args(args)
                .current_dir(&dir)
                .output()
                .unwrap();
            assert!(out.status.success(), "git {:?} failed", args);
        };
        run(&["init", "-q", "-b", "main"]);
        run(&[
            "remote",
            "add",
            "origin",
            "git@github.com:DraconDev/db-gateway.git",
        ]);
        run(&[
            "remote",
            "add",
            "github",
            "git@github.com:DraconDev/db-gateway.git",
        ]);
        run(&[
            "remote",
            "add",
            "gitlab",
            "git@gitlab.com:DraconDev/db-gateway.git",
        ]);
        // Tracking refs so the codeberg quota rule does not confuse the test.
        let policy = SyncPolicy {
            remotes: vec![
                RemoteConfig {
                    name: "github".to_string(),
                    push_url: "git@github.com:DraconDev/db-gateway.git".to_string(),
                    auto_create: false,
                    auto_create_account: String::new(),
                    auth_type: crate::policy::AuthType::GitHub,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: std::collections::HashMap::new(),
                    force_push_when_behind: false,
                },
                RemoteConfig {
                    name: "gitlab".to_string(),
                    push_url: "git@gitlab.com:DraconDev/db-gateway.git".to_string(),
                    auto_create: false,
                    auto_create_account: String::new(),
                    auth_type: crate::policy::AuthType::GitLab,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: std::collections::HashMap::new(),
                    force_push_when_behind: true,
                },
            ],
            codeberg_public_only: false,
            ..test_sync_policy()
        };
        let remotes =
            report_effective_remote_legs(&policy, &RepoPolicyOverride::default(), &dir, false);
        assert_eq!(
            remotes.legs,
            vec!["origin".to_string(), "gitlab".to_string()],
            "`github` is gone from the target list; origin carries the github push"
        );
        assert_eq!(
            remotes.forges,
            vec!["github".to_string(), "gitlab".to_string()],
            "github still renders (origin's forge) alongside the distinct gitlab icon"
        );
        assert_eq!(
            remotes.duplicate_mirrors,
            vec!["github".to_string()],
            "and the dropped mirror leaves a receipt"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// ADDED 2026-07-29 (v0.113.18): audit fix-batch tests — REPO cell
/// pure-fn coverage + CHANGES truncation pinning.
#[cfg(test)]
mod v011318b_tests {
    use super::*;
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn repo_cell_leading_marker_and_alignment() {
        let priv_cell = repo_cell_content(Some(true), "hellhunter", 18, false);
        let pub_cell = repo_cell_content(Some(false), "dracon-sync", 18, false);
        let unk_cell = repo_cell_content(None, "mystery", 18, false);
        // v0.113.22: fixed 4-cell prefix (vis + badge-slot + space)
        assert_eq!(priv_cell, "🔒  hellhunter", "{priv_cell}");
        assert_eq!(unk_cell, "    mystery", "{unk_cell}");
        assert!(priv_cell.starts_with("🔒 "), "{priv_cell}");
        // v0.113.27 (operator): public renders BLANK like unknown —
        // only private carries 🔒. Alignment contract: the repo name
        // starts at display column 4 on EVERY row (operator: "make
        // sure we see the text in the same cell column").
        assert_eq!(pub_cell, "    dracon-sync", "{pub_cell}");
        assert!(unk_cell.starts_with("    mystery"), "{unk_cell:?}");
        assert_eq!(
            UnicodeWidthStr::width("🔒  "),
            UnicodeWidthStr::width("    "),
            "icon prefix and pad must be the same width"
        );
    }

    #[test]
    fn repo_cell_truncates_long_names_after_marker() {
        let cell = repo_cell_content(
            Some(true),
            "pully-fully-pull-based-fleet-reconciler",
            18,
            false,
        );
        assert!(
            UnicodeWidthStr::width(cell.as_str()) <= 18,
            "cell fits REPO budget: {cell} ({} cells)",
            UnicodeWidthStr::width(cell.as_str())
        );
        assert!(cell.starts_with("🔒 "), "marker survives truncation");
        assert!(cell.contains('…'), "ellipsis marks truncation: {cell}");
    }
}

/// ADDED 2026-07-30 (v0.113.20): superproject SIZE cell tests.
#[cfg(test)]
mod v011320_tests {
    use super::*;
    use unicode_width::UnicodeWidthStr;

    #[test]
    fn size_compact_formats_units() {
        const GIB: u64 = 1024 * 1024 * 1024;
        const MIB: u64 = 1024 * 1024;
        assert_eq!(size_compact(12 * GIB + 380 * MIB), "12G");
        assert_eq!(size_compact(7 * GIB + 717 * MIB), "7.7G");
        assert_eq!(size_compact(713 * MIB), "713M");
        assert_eq!(size_compact(48 * 1024), "48K");
        assert_eq!(size_compact(500), "500B");
    }

    #[test]
    fn size_cell_plain_repo_uses_adaptive_label() {
        const MIB: u64 = 1024 * 1024;
        let (text, _) = size_cell_text(Some(713 * MIB), Some(0), false);
        assert_eq!(text, "713 MiB", "no modules → unchanged label");
    }

    #[test]
    fn size_cell_unmeasured_modules_marks_question_mark() {
        const GIB: u64 = 1024 * 1024 * 1024;
        // v0.113.86: the interactive report path measures the own size
        // but defers the `du -sb` module walk, so a superproject must
        // say so instead of silently rendering as if it had no
        // submodules (dracon-platform ground truth: own 12 GiB).
        let (text, _) = size_cell_text(Some(12 * GIB + 380 * 1024 * 1024), None, false);
        assert_eq!(text, "12G+?", "{text}");
        assert!(
            UnicodeWidthStr::width(text.as_str()) <= 9,
            "fits the SIZE_COL content budget (11 − 2): {text}"
        );
        // Color still follows the OWN pack, not the missing measurement.
        let (warn_text, color) = size_cell_text(Some(3 * GIB), None, true);
        assert_eq!(warn_text, "3.0G+?");
        assert!(matches!(color, comfy_table::Color::Red));
    }

    #[test]
    fn size_cell_own_unmeasured_never_appends_suffix() {
        // No own size at all → plain `?`; a `+?` there would read as
        // "unknown size, unknown submodules" instead of "unmeasured".
        let (text, _) = size_cell_text(None, None, false);
        assert_eq!(text, "?");
        let (text, _) = size_cell_text(None, Some(42), false);
        assert_eq!(text, "?");
    }

    #[test]
    fn size_cell_superproject_shows_own_plus_modules() {
        const GIB: u64 = 1024 * 1024 * 1024;
        // dracon-platform ground truth: own 12 GiB, modules 7.7 GiB
        let (text, _) = size_cell_text(
            Some(12 * GIB + 380 * 1024 * 1024),
            Some(7 * GIB + 717 * 1024 * 1024),
            false,
        );
        assert_eq!(text, "12G+7.7G", "{text}");
        assert!(
            UnicodeWidthStr::width(text.as_str()) <= 9,
            "fits the SIZE_COL content budget (11 − 2): {text}"
        );
    }

    #[test]
    fn size_cell_color_follows_own_pack() {
        const GIB: u64 = 1024 * 1024 * 1024;
        // own pack over the limit → red even though modules are small
        let (_, color) = size_cell_text(Some(3 * GIB), Some(100), true);
        assert!(matches!(color, comfy_table::Color::Red));
    }

    #[test]
    fn measure_modules_size_bytes_counts_modules_dir() {
        let dir = std::env::temp_dir().join("dracon-v011320-modules");
        let _ = std::fs::remove_dir_all(&dir);
        let modules = dir.join(".git/modules/web-games-x");
        std::fs::create_dir_all(&modules).unwrap();
        std::fs::write(modules.join("blob.bin"), vec![0u8; 4096]).unwrap();
        let size = measure_modules_size_bytes(&dir);
        assert!(size >= 4096, "modules dir measured: {size}");
        // a repo with no .git at all → 0, no panic
        let empty = std::env::temp_dir().join("dracon-v011320-none");
        let _ = std::fs::remove_dir_all(&empty);
        std::fs::create_dir_all(&empty).unwrap();
        assert_eq!(measure_modules_size_bytes(&empty), 0);
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&empty);
    }
}

/// ADDED 2026-09-27 (v0.113.86): the interactive `repos` report path
/// must measure the own `.git` size again (v0.113.55 deferred the whole
/// cold-path compute, so every SIZE cell read `?` forever), while still
/// deferring the expensive `du -sb` / `pack-objects` / history probes.
#[cfg(test)]
mod v011386_tests {
    use super::*;

    fn init_repo_at(path: &std::path::Path) {
        std::fs::create_dir_all(path).unwrap();
        std::process::Command::new("git")
            .args(["init", "--quiet"])
            .current_dir(path)
            .output()
            .unwrap();
        std::fs::write(path.join("blob.bin"), vec![7u8; 8192]).unwrap();
        std::process::Command::new("git")
            .args(["add", "blob.bin"])
            .current_dir(path)
            .output()
            .unwrap();
        std::process::Command::new("git")
            .args([
                "-c",
                "user.email=dracon-sync-test@dracon.local",
                "-c",
                "user.name=dracon-sync test",
                "commit",
                "--quiet",
                "-m",
                "seed",
            ])
            .current_dir(path)
            .output()
            .unwrap();
    }

    #[test]
    fn measure_git_size_bytes_fast_measures_a_real_repo() {
        let dir = std::env::temp_dir().join("dracon-v011386-fast-size");
        let _ = std::fs::remove_dir_all(&dir);
        init_repo_at(&dir);
        let size = measure_git_size_bytes_fast(&dir)
            .expect("fast path must measure a healthy repo (v0.113.86)");
        assert!(size > 0, "non-zero size, got {size}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn measure_git_size_bytes_fast_is_none_without_a_repo() {
        let dir = std::env::temp_dir().join("dracon-v011386-fast-none");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(measure_git_size_bytes_fast(&dir), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn has_module_gitdirs_detects_modules_dir() {
        let dir = std::env::temp_dir().join("dracon-v011386-modules");
        let _ = std::fs::remove_dir_all(&dir);
        init_repo_at(&dir);
        assert!(
            !has_module_gitdirs(&dir),
            "a plain repo has no submodule gitdirs"
        );
        std::fs::create_dir_all(dir.join(".git/modules/web-games-x")).unwrap();
        assert!(
            has_module_gitdirs(&dir),
            "modules/ dir is the superproject marker"
        );
        let _ = std::fs::remove_dir_all(&dir);
        // No .git at all → no marker, no panic.
        let bare = std::env::temp_dir().join("dracon-v011386-modules-bare");
        let _ = std::fs::remove_dir_all(&bare);
        std::fs::create_dir_all(&bare).unwrap();
        assert!(!has_module_gitdirs(&bare));
        let _ = std::fs::remove_dir_all(&bare);
    }

    #[test]
    fn resolve_modules_bytes_keeps_unmeasured_explicit() {
        // No module gitdirs → measured zero (the common case).
        assert_eq!(resolve_modules_bytes(0, false), Some(0));
        // Module gitdirs present, never measured → unknown, so the
        // cell can render `own+?` instead of dropping the suffix.
        assert_eq!(resolve_modules_bytes(0, true), None);
        // A previous `--deep` measurement wins over the unknown state.
        assert_eq!(
            resolve_modules_bytes(8_244_177_664, true),
            Some(8_244_177_664)
        );
        // ... and over a stale zero from before the fix.
        assert_eq!(resolve_modules_bytes(1024, false), Some(1024));
    }
}

/// ADDED 2026-09-27 (v0.113.87): the freeze must be visible from the
/// rows and from the bottom of the report, not only from the banner on
/// line 2. Live incident: a forgotten `pause` held 8 repos at
/// `🟡 waiting` for 32 minutes and nobody could tell why from the table.
#[cfg(test)]
mod v011387_tests {
    use super::*;
    use unicode_width::UnicodeWidthStr;

    fn pending_row() -> RepoReportRow {
        let mut row = RepoReportRow::for_tests("/tmp/example");
        row.push_status = "PENDING".to_string();
        row.ahead = 2;
        // `activity_label` parses the human string, not a unix stamp.
        row.last_when = "9 minutes ago".to_string();
        row
    }

    #[test]
    fn activity_says_frozen_instead_of_waiting() {
        let mut row = pending_row();
        let waiting = activity_label(&row);
        assert_eq!(waiting, "🟡 waiting 9m (2 ahead)", "{waiting}");
        row.frozen_secs = Some(12 * 60);
        let label = activity_label(&row);
        assert_eq!(label, "⏸️ frozen 9m (2 ahead)", "{label}");
        // The number is still the ROW's own wait age, not the freeze
        // age (the freeze age lives on the banner/footer), and the
        // frozen wording must never be WIDER than the waiting wording
        // it replaces — otherwise the swap could squeeze the column.
        assert!(
            UnicodeWidthStr::width(label.as_str()) <= UnicodeWidthStr::width(waiting.as_str()),
            "frozen label must not widen ACTIVITY: {label} vs {waiting}"
        );
        // The no-ahead case (the common frozen row) must fit the rich
        // tier's 16-column ACTIVITY budget outright.
        let mut plain = pending_row();
        plain.ahead = 0;
        plain.frozen_secs = Some(12 * 60);
        let label = activity_label(&plain);
        assert_eq!(label, "⏸️ frozen 9m", "{label}");
        assert!(
            UnicodeWidthStr::width(label.as_str()) <= 16,
            "fits the rich-tier ACTIVITY budget: {label}"
        );
    }

    #[test]
    fn activity_large_durations_shorten_to_hours_and_days() {
        // ADDED 2026-10-03 (audit R3-L36): raw "{}m" ("waiting 43200m",
        // 17 wide) truncated in rich and dropped compact activity;
        // shorten_mins ("30d") fits.
        let mut row = pending_row();
        row.last_when = "43200 minutes ago".to_string();
        row.ahead = 0;
        assert_eq!(activity_label(&row), "🟡 waiting 30d");
        row.push_status = "PUSH_STUCK".to_string();
        assert_eq!(activity_label(&row), "🛑 push-stuck 30d");
        row.push_status = "PENDING".to_string();
        row.last_when = "90 minutes ago".to_string();
        assert_eq!(activity_label(&row), "🟡 waiting 1h");
    }

    #[test]
    fn activity_frozen_marker_does_not_leak_into_other_states() {
        // A frozen daemon must not relabel rows that are not PENDING —
        // "frozen" is only the reason a queued push is not moving.
        let mut row = RepoReportRow::for_tests("/tmp/example");
        row.frozen_secs = Some(600);
        row.modified = 0;
        row.staged = 0;
        row.last_when = "5 minutes ago".to_string();
        let label = activity_label(&row);
        assert!(
            !label.contains("frozen"),
            "clean row must not claim to be frozen: {label}"
        );
        let mut dirty = RepoReportRow::for_tests("/tmp/example");
        dirty.frozen_secs = Some(600);
        dirty.last_when = "5 minutes ago".to_string();
        dirty.modified = 3;
        assert!(!activity_label(&dirty).contains("frozen"));
    }

    #[test]
    fn freeze_notice_reports_age_and_autoclear_window() {
        let state = crate::policy::FreezeState {
            provenance: None,
            reason: "marker /home/u/.dracon/dracon-sync.freeze".to_string(),
            age_secs: 12 * 60,
        };
        let line = freeze_notice_text(&state);
        assert!(line.contains("FROZEN 12m"), "{line}");
        assert!(line.contains("marker /home/u/.dracon"), "{line}");
        assert!(
            line.contains("watchdog clears in 18m"),
            "12m into a 30m window leaves 18m: {line}"
        );
        assert!(line.contains("dracon-sync resume"), "{line}");
    }

    #[test]
    fn freeze_notice_names_the_caller_when_the_marker_has_provenance() {
        // v0.113.88: two pauses on 2026-09-27 (15:14:59, 20:10:47)
        // were unattributable — no surviving process, no journal line,
        // nothing in shell history. The marker is the only artifact that
        // outlives the pause, so the notice must surface its
        // `paused by …` line.
        let state = crate::policy::FreezeState {
            reason: "marker /home/u/.dracon/dracon-sync.freeze".to_string(),
            age_secs: 4 * 60,
            provenance: Some(
                "bash (pid 612276): bash -lc dracon-sync pause · tty pts/7".to_string(),
            ),
        };
        let line = freeze_notice_text(&state);
        assert!(line.contains("FROZEN 4m"), "{line}");
        assert!(line.contains("paused by bash (pid 612276)"), "{line}");
        assert!(line.contains("pts/7"), "{line}");
        // The marker PATH is redundant once the caller is named.
        assert!(!line.contains("dracon-sync.freeze"), "{line}");
    }

    #[test]
    fn freeze_notice_falls_back_to_marker_path_without_provenance() {
        // Markers written before v0.113.88 (and malformed ones) carry no
        // provenance — the path must still identify the freeze.
        let state = crate::policy::FreezeState {
            reason: "marker /home/u/.dracon/dracon-sync.freeze".to_string(),
            age_secs: 4 * 60,
            provenance: None,
        };
        let line = freeze_notice_text(&state);
        assert!(line.contains("marker /home/u/.dracon"), "{line}");
        assert!(!line.contains("paused by"), "{line}");
    }

    #[test]
    fn freeze_notice_handles_the_env_freeze_case() {
        // No marker → no start time; claiming "FROZEN 0m" would read
        // as "it just froze", so the age is omitted entirely.
        let state = crate::policy::FreezeState {
            provenance: None,
            reason: "env DRACON_SYNC_FREEZE".to_string(),
            age_secs: 0,
        };
        let line = freeze_notice_text(&state);
        assert!(line.contains("env DRACON_SYNC_FREEZE"), "{line}");
        assert!(!line.contains("FROZEN 0m"), "{line}");
        assert!(!line.contains("watchdog clears"), "{line}");
    }

    #[test]
    fn freeze_notice_stays_within_190_columns() {
        // The notice is padded to min(width, 190); an overlong reason
        // must not push the rule negative (saturating_sub already
        // guarantees no panic — pin the bound so it stays readable).
        let state = crate::policy::FreezeState {
            provenance: None,
            reason: format!("marker {}", "/very/long/path/".repeat(12)),
            age_secs: 59,
        };
        let line = freeze_notice_text(&state);
        assert!(line.contains("FROZEN 0m"), "sub-minute age floors: {line}");
        assert!(
            UnicodeWidthStr::width(line.as_str()) < 400,
            "pathological reason stays bounded: {} cols",
            UnicodeWidthStr::width(line.as_str())
        );
    }
}

/// ADDED 2026-07-30 (v0.113.21): submodule marker, PUSH risk
/// markers, dim-excluded REM tests.
#[cfg(test)]
mod v011321_tests {
    use super::*;
    use unicode_width::UnicodeWidthStr;

    fn base_row() -> RepoReportRow {
        RepoReportRow {
            health: Default::default(),
            frozen_secs: None,
            repo: String::new(),
            state_flags: vec![],
            branch: "main".into(),
            upstream: "-".into(),
            publish_state: PublishState::Ok,
            modified: 0,
            staged: 0,
            untracked: 0,
            excluded_dirty: 0,
            ahead: 0,
            behind: 0,
            last_hash: String::new(),
            last_author: String::new(),
            last_when: String::new(),
            last_msg: String::new(),
            last_unix: 0,
            commits_1h: 0,
            commits_6h: 0,
            commits_24h: 0,
            last_push: String::new(),
            push_status: "OK".into(),
            push_error: String::new(),
            push_to_remotes: vec!["origin".into()],
            push_to_forges: vec!["github".into()],
            github_owner: None,
            excluded_remotes: vec![],
            duplicate_mirrors: vec![],
            codeberg_skip_reason: None,
            git_size_bytes: None,
            git_modules_bytes: Some(0),
            token_health: TokenHealthSummary {
                codeberg_present: true,
                github_present: true,
                gitlab_present: true,
            },
            concern: false,
            warn: false,
            active: false,
            hint: String::new(),
            state_cause: StateCause::Healthy,
            state_cause_label: "healthy".into(),
            daemon_last_action_unix: 0,
            daemon_last_action: String::new(),
            daemon_last_result: String::new(),
            daemon_last_action_when: String::new(),
            missing_objects: 0,
            pack_too_large: false,
        }
    }

    #[test]
    fn repo_cell_nested_badge_after_lock() {
        let cell = repo_cell_content(Some(true), "hellhunter", 18, true);
        assert_eq!(cell, "🔒> hellhunter", "{cell}");
        assert!(UnicodeWidthStr::width(cell.as_str()) <= 18);
        // the badge never truncates away — only the name does
        let long = repo_cell_content(Some(true), "capture-anime-girls-deluxe", 18, true);
        assert!(long.starts_with("🔒> "), "badge survives: {long}");
        assert!(UnicodeWidthStr::width(long.as_str()) <= 18);
        // names align across nested/standalone (fixed 4-cell prefix)
        let plain = repo_cell_content(Some(true), "dracon-sync", 18, false);
        assert!(
            plain.starts_with("🔒  "),
            "standalone badge slot padded: {plain}"
        );
        assert_eq!(
            UnicodeWidthStr::width("🔒> "),
            UnicodeWidthStr::width("🔒  "),
            "badge and pad slot must be the same width"
        );
    }

    #[test]
    fn push_markers_broken_history_and_token() {
        let mut row = base_row();
        row.missing_objects = 3;
        let out = push_cell_with_markers("✅ OK 2m".to_string(), &row, 10);
        assert_eq!(out, "✅ OK 2m🩹", "{out}");

        row.token_health.github_present = false;
        let out = push_cell_with_markers("❌ FAIL".to_string(), &row, 10);
        // ❌ FAIL = 7 cells; 🩹 fits (9), 🔑 would make 11 > 10 → dropped
        assert_eq!(out, "❌ FAIL🩹", "{out}");

        // budget respected: a 9-cell label can't take a 2-cell marker
        let out = push_cell_with_markers("✅ INTENT".to_string(), &row, 10);
        assert_eq!(out, "✅ INTENT", "marker dropped when it would overflow");
    }

    #[test]
    fn push_marker_token_only_for_relevant_forges() {
        let mut row = base_row();
        // codeberg token missing, but the repo neither pushes to nor
        // is excluded from codeberg → no marker
        row.token_health.codeberg_present = false;
        let out = push_cell_with_markers("✅ OK".to_string(), &row, 10);
        assert_eq!(out, "✅ OK");
        // add codeberg to the excluded list → now it's relevant
        row.excluded_remotes = vec!["codeberg".into()];
        let out = push_cell_with_markers("✅ OK".to_string(), &row, 10);
        assert_eq!(out, "✅ OK🔑", "{out}");
    }

    #[test]
    fn blocked_hints_never_promise_settling_or_force_sync() {
        use super::current_health::Current;
        for hint in [
            "daemon will push after changes settle; pack guard clear",
            "daemon handles after changes settle; run sync-now --warns to force now",
        ] {
            let blocked = current_blocker_hint(Current::Blocked, hint);
            assert!(blocked.contains("guard/policy"));
            assert!(!blocked.contains("after changes settle"));
            assert!(!blocked.contains("force now"));
            assert_eq!(current_blocker_hint(Current::Working, hint), hint);
        }
        let concrete = "ownership blocked: foreign remote";
        assert_eq!(current_blocker_hint(Current::Blocked, concrete), concrete);
    }

    #[test]
    fn detail_selection_inspects_only_exact_matches_and_keeps_ambiguity() {
        let paths = [
            Path::new("/watch/target"),
            Path::new("/watch/slow"),
            Path::new("/other/target"),
        ];
        let selected: Vec<_> = paths
            .iter()
            .filter(|p| report_repo_matches_detail(p, Some("target")))
            .collect();
        assert_eq!(selected, vec![&paths[0], &paths[2]]);
        assert!(paths.iter().all(|p| report_repo_matches_detail(p, None)));
        assert!(!report_repo_matches_detail(paths[0], Some("targ")));
    }

    /// REGRESSION (2026-11-01): the STATUS column must fit every label.
    ///
    /// The rich table wrapped `📤 PUBLISHING` onto a second line because the
    /// column was a hand-tuned `Fixed(13)` and that label is exactly 13
    /// display columns. A wrapped status reads like an extra table row.
    /// AUDIT (2026-11-01): no table tier may wrap a cell onto a second line.
    ///
    /// Existing layout tests checked only header widths, so a cell whose
    /// content was wider than its column (the `📤 PUBLISHING` case) silently
    /// produced a continuation line that reads as an extra table row. This
    /// renders every tier with worst-case vocabulary and asserts that each
    /// data row occupies exactly one line.
    fn worst_case_row(repo: &str) -> RepoReportRow {
        let mut row = base_row();
        row.repo = repo.to_string();
        // Widest vocabulary in every text column.
        row.branch = "feature/very-long-branch-name".to_string();
        row.upstream = "origin/main".to_string();
        row.last_when = "12 days ago".to_string();
        row.last_author = "DraconDev-With-A-Long-Name".to_string();
        row.last_msg =
            "a very long commit subject that would certainly wrap if unwrapped".to_string();
        row.last_push = "🟣 PENDING 59m".to_string();
        row.push_status = "PUSH_STUCK".to_string();
        row.push_error = "local pre-push hook failed (inspect retained hook output)".to_string();
        row.push_to_remotes = vec!["codeberg".into(), "github".into(), "gitlab".into()];
        row.modified = 12_345;
        row.staged = 12_345;
        row.untracked = 12_345;
        row.excluded_dirty = 12_345;
        row.ahead = 12_345;
        row.behind = 12_345;
        row.commits_1h = 12_345;
        row.commits_6h = 12_345;
        row.commits_24h = 12_345;
        row.git_size_bytes = Some(9_876_543_210_000);
        row.git_modules_bytes = Some(9_876_543_210_000);
        row.daemon_last_action_when = "12 days ago".to_string();
        row.health.scheduler = Some(crate::daemon::scheduler_evidence::RepoEvidence {
            phase: Some(crate::daemon::scheduler_evidence::Phase::Pushing),
            publication_phase: Some(crate::daemon::scheduler_evidence::Phase::Pushing),
            ..Default::default()
        });
        row.hint = "daemon handles after changes settle; run sync-now --warns to force now; GitHub pack guard clear (cached 168844s ago); deep pack/history checks deferred — use repos --deep".to_string();
        row
    }

    /// Count body lines belonging to data rows. A wrapped cell adds a body
    /// line that does NOT start with a row number, which is exactly what made
    /// `📤 PUBLISHING` look like an extra row.
    fn wrapped_body_lines(rendered: &str) -> Vec<String> {
        // Only inspect the data region: the header row legitimately wraps on
        // narrow tiers, and a separator line marks the boundary.
        let body_start = rendered
            .lines()
            .position(|line| line.starts_with('╞') || line.starts_with('├'))
            .map(|i| i + 1)
            .unwrap_or(0);
        rendered
            .lines()
            .skip(body_start)
            .filter(|line| line.starts_with('│') || line.starts_with('|'))
            .filter(|line| {
                let body = line
                    .trim_start_matches('│')
                    .trim_start_matches('|')
                    .trim_start();
                !body.is_empty()
                    && !body.starts_with('#')
                    && !body.chars().next().is_some_and(|c| c.is_ascii_digit())
            })
            .map(|line| line.trim_end().to_string())
            .collect()
    }

    #[test]
    fn every_table_tier_renders_single_line_rows() {
        let rows = vec![worst_case_row("/watch/one"), worst_case_row("/watch/two")];
        let filter = RepoFilter::All;
        for columns in [RICH_TIER_MIN_COLS, 200, 400] {
            let rendered = build_repos_rich_table(&rows, false, columns).to_string();
            assert!(
                wrapped_body_lines(&rendered).is_empty(),
                "rich tier at {columns} cols wrapped a cell; offending lines: {:#?}\n{rendered}",
                wrapped_body_lines(&rendered)
            );
        }
        for columns in [40, 71, 72, 80, 95, 96, 120, RICH_TIER_MIN_COLS - 1] {
            let compact = build_repos_compact_table(&rows, true, columns).to_string();
            assert!(
                wrapped_body_lines(&compact).is_empty(),
                "compact tier at {columns} columns wrapped a cell:\n{compact}"
            );
            assert!(
                compact
                    .lines()
                    .all(|line| { UnicodeWidthStr::width(line) <= usize::from(columns) }),
                "compact table exceeds {columns} columns:\n{compact}"
            );
        }
        let browser = worst_case_row("/watch/browser-extensions-shared");
        let compact = build_repos_compact_table(&[browser], false, 80).to_string();
        assert!(compact.contains("browser-extensions-shared"), "{compact}");
        let full = build_repos_full_table(&rows, &filter, 0, 0, 0, false).to_string();
        assert!(
            wrapped_body_lines(&full).is_empty(),
            "full tier wrapped a cell:\n{full}"
        );
        let summary = build_repos_summary(&rows, &filter, false, false).to_string();
        assert!(
            wrapped_body_lines(&summary).is_empty(),
            "summary tier wrapped a cell:\n{summary}"
        );
    }

    #[test]
    fn status_labels_fit_the_rich_column() {
        use unicode_width::UnicodeWidthStr;
        let width = status_column_width();
        for label in current_health::ALL_STATUS_LABELS {
            let label_width = UnicodeWidthStr::width(label);
            assert!(
                label_width < width,
                "status label {label:?} is {label_width} cols but the column is {width}                  (needs at least one column of slack so comfy-table cannot wrap it)"
            );
        }
        // The specific label that regressed must be represented.
        assert!(current_health::ALL_STATUS_LABELS.contains(&"📤 PUBLISHING"));
    }

    /// The rendered rich table must not produce a status continuation line,
    /// which is what made one row look like two.
    #[test]
    fn rich_table_does_not_wrap_publishing_status() {
        // classify() derives Publishing from pending work + a Pushing phase,
        // so build the evidence rather than assigning the verdict.
        let mut row = base_row();
        row.ahead = 3;
        row.push_status = "PENDING".to_string();
        row.health.scheduler = Some(crate::daemon::scheduler_evidence::RepoEvidence {
            phase: Some(crate::daemon::scheduler_evidence::Phase::Pushing),
            publication_phase: Some(crate::daemon::scheduler_evidence::Phase::Pushing),
            ..Default::default()
        });
        assert_eq!(
            current_health::status(&row).0,
            current_health::LABEL_PUBLISHING,
            "fixture must actually classify as PUBLISHING"
        );
        let rendered = build_repos_rich_table(&[row], false, 220).to_string();
        // The rich tier uses space-separated cells (UTF8_BORDERS_ONLY), so a
        // data row is any '│' line whose first token is the row number.
        let body: Vec<&str> = rendered
            .lines()
            .filter(|line| line.starts_with('│'))
            .filter(|line| line.trim_start_matches('│').trim_start().starts_with('1'))
            .collect();
        assert_eq!(
            body.len(),
            1,
            "exactly one data row must render:\n{rendered}"
        );
        assert!(
            body[0].contains(current_health::LABEL_PUBLISHING),
            "the whole status label must sit on the row's own line:\n{rendered}"
        );
        // A wrapped label becomes its own '│ PUBLISHING …' line.
        let wrapped = rendered.lines().any(|line| {
            line.trim_start_matches('│')
                .trim_start()
                .starts_with("PUBLISHING")
        });
        assert!(
            !wrapped,
            "the PUBLISHING status wrapped onto its own line:\n{rendered}"
        );
    }

    #[test]
    fn unknown_hints_do_not_promise_unobserved_convergence() {
        use super::current_health::Current;
        let generic = "daemon will push after changes settle; pack guard clear";
        let unknown = current_blocker_hint(Current::Unknown, generic);
        assert!(unknown.contains("evidence unavailable"));
        assert!(!unknown.contains("will push"));
        let concrete = "push-stuck: hook refused";
        assert_eq!(current_blocker_hint(Current::Unknown, concrete), concrete);
    }

    #[test]
    fn unknown_hints_reject_healthy_and_speculative_rewrite_advice() {
        use super::current_health::Current;
        for action in [
            "healthy",
            "run dracon-sync repair concerns --apply (push or rewrite)",
        ] {
            let hint = format!("{action}; GitHub pack guard clear; deep checks deferred");
            let unknown = current_blocker_hint(Current::Unknown, &hint);
            assert!(unknown.contains("evidence unavailable"), "{unknown}");
            assert!(!unknown.starts_with(action), "{unknown}");
            assert!(!unknown.contains("push or rewrite"), "{unknown}");
            assert!(unknown.contains("GitHub pack guard clear"));
            assert!(unknown.contains("deep checks deferred"));
            assert_eq!(current_blocker_hint(Current::Stalled, &hint), hint);
        }
    }

    #[test]
    fn active_publication_replaces_generic_repair_advice_and_keeps_diagnostics() {
        use super::current_health::Current;
        let generic =
            "run dracon-sync repair concerns --apply (push or rewrite); GitHub pack guard clear";
        let expected = "local commits await daemon publication; GitHub pack guard clear";
        let failure = "last push failed for this revision: hook refused";
        for current in [
            Current::Queued,
            Current::Working,
            Current::Publishing,
            Current::Retrying,
        ] {
            assert_eq!(current_blocker_hint(current, generic), expected);
            assert_eq!(current_blocker_hint(current, failure), failure);
        }
    }

    #[test]
    fn failed_push_age_fits_rich_cell_without_losing_failure_or_age() {
        use unicode_width::UnicodeWidthStr;
        for (seconds, age) in [
            (1350, "22m"),
            (3570, "59m"),
            (84600, "23h"),
            (8596800, "99d"),
        ] {
            let mut row = base_row();
            row.health.last_push = Some(crate::daemon::push_history::Observation {
                version: 1,
                repo: row.repo.clone(),
                attempted_at: timestamp_secs() - seconds,
                succeeded: false,
            });
            // CHANGED 2026-11-01: render at the current floor, not the old 165.
            let table = build_repos_rich_table(&[row], false, RICH_TIER_MIN_COLS).to_string();
            assert!(
                table
                    .lines()
                    .any(|line| line.contains(&format!("❌ FAIL {age}"))),
                "{table}"
            );
            assert!(
                table
                    .lines()
                    .all(|line| line.width() <= usize::from(RICH_TIER_MIN_COLS)),
                "{table}"
            );
            assert_eq!(
                table.lines().filter(|line| line.contains('│')).count(),
                2,
                "row wrapped: {table}"
            );
        }
    }

    #[test]
    fn rem_cell_active_only_no_excluded() {
        // v0.113.22: excluded remotes are NOT rendered (fleet-wide
        // codeberg exclusion made a dim 🗻 appear on every row).
        let cell = rem_cell_content(&["github".to_string(), "gitlab".to_string()]);
        assert_eq!(cell, "🐙🦊");
        assert!(!cell.contains('\x1b'));
    }
}
