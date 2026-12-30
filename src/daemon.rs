use anyhow::{Context, Result};
#[cfg(test)]
use dracon_git::GitService;
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::signal::unix::SignalKind;
use tokio::time::sleep;

mod discovery_scheduler;
pub(crate) mod memory_admission;
#[cfg(test)]
mod probe_race_tests;
pub(crate) mod push_history;
mod recovery;
#[cfg(test)]
mod recovery_tests;
pub(crate) mod scheduler_evidence;

pub(crate) static VERBOSITY: AtomicU8 = AtomicU8::new(0);

/// Conditional eprintln based on verbosity level.
#[macro_export]
macro_rules! veprintln {
    ($lvl:expr, $($arg:tt)*) => {
        if $lvl <= VERBOSITY.load(Ordering::SeqCst) {
            eprintln!($($arg)*);
            use std::io::Write;
            let _ = std::io::stderr().flush();
        }
    };
}

use crate::exclude::{excluded_dir_names_set, has_sync_relevant_dirty_entries};
use crate::git::list_submodules;
use crate::git::{
    count_pushable_unpushed_vs_mirrors, count_unpushed_vs_mirrors, current_branch,
    discover_git_repos, has_both_main_and_master, has_origin_remote, has_tracking_upstream,
    index_lock_path, is_repo_ready, is_safe_branch_name, repair_broken_tracking, repo_diff_entries,
    run_git_with_timeout,
};
use crate::policy::{debug_enabled, freeze_reason, timestamp_secs, SyncPolicy};
use crate::report::{run_repair_concerns, run_repair_warns, ConcernRepairFilter};
use crate::sync::{sync_repo, sync_repo_with_ahead_since, SyncOutcome};

/// Result of a single spawned `sync_repo` task: the per-repo counters
/// (incremented during the sync) and the outcome the sync reported.
pub(crate) type SyncTaskResult = (
    HashMap<String, RemoteFailInfo>,
    Result<SyncOutcome, anyhow::Error>,
);

/// Join handle for a spawned sync task, tagged with the repo path so
/// the in-flight collector can route the result back to the right repo.
pub(crate) type SyncTaskJoin = tokio::task::JoinHandle<SyncTaskResult>;

/// Coordinator-polled tagged join: identity survives worker panic/cancellation.
/// Only the actual worker is spawned; this future has no separate failure
/// boundary that could lose its repository payload.
pub(crate) type SyncTrioJoin = futures::future::BoxFuture<
    'static,
    (
        PathBuf,
        HashMap<String, RemoteFailInfo>,
        Result<SyncOutcome, anyhow::Error>,
    ),
>;

/// Keep identity outside the fallible task boundary. This future is polled by
/// the coordinator, not another spawned task whose JoinError could lose it.
fn tagged_sync_join(repo: PathBuf, handle: SyncTaskJoin) -> SyncTrioJoin {
    Box::pin(async move {
        match handle.await {
            Ok((failures, outcome)) => (repo, failures, outcome),
            Err(error) => (
                repo,
                HashMap::new(),
                Err(anyhow::Error::new(error).context("sync worker join")),
            ),
        }
    })
}

fn release_sync_owner(
    repo: &Path,
    in_flight: &mut HashSet<PathBuf>,
    workers: &mut HashMap<PathBuf, tokio::task::AbortHandle>,
    dispatched: &mut HashSet<PathBuf>,
    detached_since: &mut HashMap<PathBuf, Instant>,
) {
    in_flight.remove(repo);
    workers.remove(repo);
    dispatched.remove(repo);
    detached_since.remove(repo);
}

/// Drain the owned sync workers at shutdown, returning how many never joined.
///
/// Cancellation is only a request: a worker's process groups are proven gone
/// when its join resolves, and `sync_workers` is released exactly then. The
/// loop therefore watches `sync_workers` (the authoritative set) and pulls join
/// results from `detached_syncs`. Counting both would double-count the same
/// tasks, which is the bug that made a stopped fleet burn the entire shutdown
/// budget. Extracted so the bound is unit-testable without a live daemon.
pub(crate) async fn drain_owned_workers(
    workers: &mut HashMap<PathBuf, tokio::task::AbortHandle>,
    joins: &mut FuturesUnordered<SyncTrioJoin>,
    in_flight: &mut HashSet<PathBuf>,
    detached_since: &mut HashMap<PathBuf, Instant>,
    deadline: Instant,
) -> usize {
    while !workers.is_empty() && Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(250), joins.next()).await {
            Ok(Some((repo, _, _))) => {
                release_sync_owner(
                    &repo,
                    in_flight,
                    workers,
                    &mut HashSet::new(),
                    detached_since,
                );
                scheduler_evidence::worker_idle(&repo);
            }
            // No join result is pending: the remaining workers' join futures
            // were dropped with the cycle that owned them and can never report
            // again, so waiting out the budget would prove nothing.
            Ok(None) => break,
            Err(_) => {}
        }
    }
    workers.len()
}

/// Result of one per-repo dirty-classification job: the path, the
/// filter-aware diff entries, and whether classification failed. A
/// classification job runs OUTSIDE the pulse loop so a slow or
/// failing required clean filter in one repo cannot delay the
/// inspection of other repositories; results are consumed the next
/// time the scheduler reaches the repo.
pub(crate) type ClassificationJoin = tokio::task::JoinHandle<(
    PathBuf,
    Result<Vec<dracon_git::types::DiffFile>, anyhow::Error>,
)>;

/// Collect one ready classification result without blocking. Pending
/// jobs stay in the unordered set; their results apply on a later
/// pulse.
fn next_ready_classification<S: futures::Stream + Unpin>(jobs: &mut S) -> Option<S::Item> {
    use futures::FutureExt;
    jobs.next().now_or_never().flatten()
}

/// Apply finished classifiers at both pulse and per-repo scheduling boundaries.
/// Never await unfinished jobs: slow required filters retain their ownership.
fn collect_ready_classifications(
    jobs: &mut FuturesUnordered<ClassificationJoin>,
    pending: &mut HashSet<PathBuf>,
    aborts: &mut HashMap<PathBuf, ProbeOwner>,
    // (spawn instant, that job's scaled budget) — v0.113.89
    pending_since: &mut HashMap<PathBuf, (Instant, Duration)>,
    results: &mut HashMap<
        PathBuf,
        (
            Result<Vec<dracon_git::types::DiffFile>, anyhow::Error>,
            Instant,
        ),
    >,
    failures: &mut HashMap<PathBuf, usize>,
) {
    while let Some(joined) = next_ready_classification(jobs) {
        if let Some((repo, outcome)) = identify_probe_join(joined, aborts) {
            pending.remove(&repo);
            pending_since.remove(&repo);
            // ADDED 2026-09-18 (v0.113.74, firehose fairness):
            // any finished job — success OR failure — ends the
            // current failure streak accounting below; a success
            // clears it outright, a failure re-arms from the
            // incremented count at the spawn gate. Without the
            // success reset, one ancient timeout would inflate
            // every future backoff for the repo forever.
            if outcome.is_ok() {
                failures.remove(&repo);
            }
            results.insert(repo, (outcome, Instant::now()));
        }
    }
}

struct ProbeOwner {
    status_extension: Duration,
    abort: tokio::task::AbortHandle,
    cancelling: bool,
}

impl From<tokio::task::AbortHandle> for ProbeOwner {
    fn from(abort: tokio::task::AbortHandle) -> Self {
        Self {
            abort,
            status_extension: Duration::ZERO,
            cancelling: false,
        }
    }
}

impl ProbeOwner {
    fn request_cancellation(&mut self) -> bool {
        if self.cancelling {
            return false;
        }
        self.cancelling = true;
        self.abort.abort();
        true
    }
}

/// Resolve even panicked/cancelled probes through Tokio's task ID. An unknown
/// orphan join must never release a different repository's ownership.
fn identify_probe_join<T>(
    joined: Result<(PathBuf, Result<T>), tokio::task::JoinError>,
    aborts: &mut HashMap<PathBuf, ProbeOwner>,
) -> Option<(PathBuf, Result<T>)> {
    match joined {
        Ok((repo, outcome)) => {
            aborts.remove(&repo);
            Some((repo, outcome))
        }
        Err(error) => {
            let repo = aborts
                .iter()
                .find(|(_, owner)| owner.abort.id() == error.id())
                .map(|(repo, _)| repo.clone());
            if let Some(repo) = repo {
                aborts.remove(&repo);
                Some((
                    repo,
                    Err(anyhow::Error::new(error).context("probe worker join")),
                ))
            } else {
                eprintln!("⚠️ orphan probe join error: {}", error);
                None
            }
        }
    }
}

/// Global cap on in-flight status inspections (v0.113.89).
///
/// The per-repo gate below ("at most one status task per repo") is NOT a
/// global bound: on a fully dirty fleet the daemon opened ~34 libgit2
/// repository handles and index/worktree walks simultaneously, every
/// pulse. Each one is individually trivial — measured by hand on
/// 2026-09-27, `git status` on dracon-platform took 0.885s and on one
/// game submodule 0.018s — but 34 concurrent page-cache-hungry walks
/// on a loaded host starve each other. The signature was unmistakable:
/// the ENTIRE dracon-platform family (11 submodules + the monorepo)
/// logged `status inspection wedged over 60s` at the *same second*,
/// which is a stampede, not 11 independent hangs. Concurrency, not a
/// per-repo fault.
///
/// 4 keeps the IO queue short while still overlapping the cheap work
/// with the monorepo's expensive walk. This is a bound on how much work
/// is in flight — NOT a timeout: raising the 60s task timeout instead
/// would only make the daemon wait longer for tasks that never get
/// CPU, and would delay the sweep that frees genuinely wedged slots.
const MAX_INFLIGHT_STATUS_TASKS: usize = 4;
const PRESSURE_PROBE_HOLD: &str = "memory-pressure (inspection queued)";

/// How often an unchanged freeze is re-announced in the journal.
const PAUSED_LOG_INTERVAL: Duration = Duration::from_secs(300);

/// Last announced freeze reason and when it was announced.
static PAUSED_LOGGED: std::sync::Mutex<Option<(String, Instant)>> = std::sync::Mutex::new(None);

/// Announce a freeze on entry, on a changed reason, and every
/// `PAUSED_LOG_INTERVAL` thereafter.
///
/// ADDED 2026-11-12: the paused loop wakes about once a second, and logging
/// every wake wrote ~3,600 identical lines an hour, burying the lines that
/// explain why the fleet is frozen. `dracon-sync repos`/`health` still show
/// the live freeze state at any moment.
fn log_paused(reason: &str) {
    let mut last = PAUSED_LOGGED
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let now = Instant::now();
    if paused_log_due(last.as_ref(), reason, now) {
        // A completed repository walk can leave free pages in glibc arenas.
        // Return those pages while paused so the guard can release its hold.
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        // SAFETY: malloc_trim takes a size and manages glibc's arenas internally.
        unsafe {
            libc::malloc_trim(0);
        }
        eprintln!("⏸️ sync daemon paused ({})", reason);
        *last = Some((reason.to_owned(), now));
    }
}

fn paused_log_due(last: Option<&(String, Instant)>, reason: &str, now: Instant) -> bool {
    match last {
        None => true,
        Some((seen, at)) => {
            seen != reason || now.saturating_duration_since(*at) >= PAUSED_LOG_INTERVAL
        }
    }
}

/// Failed inspectors yield slots to later repositories in the scan order.
const STATUS_RETRY_COOLDOWN: Duration = Duration::from_secs(300);

fn status_retry_ready(until: Option<&Instant>, now: Instant) -> bool {
    until.is_none_or(|until| now >= *until)
}

/// Global cap on in-flight classification jobs (v0.113.89).
///
/// Same stampede, worse per job: each classification is a filter-aware
/// `git diff` that runs warden's clean filter (one `age` decrypt
/// subprocess per changed file) plus an untracked listing. Lower cap
/// than status because per-job cost is an order of magnitude higher.
// A classification retains the complete filter-aware diff and untracked-path
// result until the scheduler collects it. Two giant repositories classified at
// once can consume the daemon's entire MemoryHigh budget before the pressure
// brake observes the cgroup. Keep this deliberately serial; status probing and
// publication remain independently pipelined.
const MAX_INFLIGHT_CLASSIFICATION_JOBS: usize = 1;

/// Bound on concurrent `sync_repo` executions (FIXED 2026-10-03,
/// audit R4-SC-03): the configured `sem_max_concurrent_sync`,
/// clamped to ≥1 so a zero config cannot wedge the daemon (a
/// zero-permit semaphore would block every worker forever).
/// Pure helper for test.
pub(crate) fn sync_concurrency_limit(policy: &SyncPolicy) -> usize {
    policy.sem_max_concurrent_sync.max(1)
}

/// Startup read of the sync concurrency bound: the semaphore is
/// built once for the daemon's life (permits span cycles, so it
/// cannot track the per-cycle policy reload) — like the
/// status/classification const caps, a bound change needs a
/// restart. Falls back to the default when the config cannot be
/// loaded yet.
fn initial_sync_concurrency_limit(policy_path: &Path) -> usize {
    SyncPolicy::load(policy_path)
        .map(|policy| sync_concurrency_limit(&policy))
        .unwrap_or_else(|_| crate::policy::default_sem_max_concurrent_sync())
}

/// A failed classifier may run again only after its backoff expires.
fn classification_cooldown_elapsed(until: Option<&Instant>, now: Instant) -> bool {
    until.is_none_or(|until| now >= *until)
}

/// Bound for a STATUS task without a result (ADDED 2026-09-20,
/// v0.113.85): at most one status task runs per repo and the boundary
/// only collects ready results, so a wedged `git status` pins its repo
/// in `status-pending` with zero info-level trace — observed live:
/// freeport dirty 34 min, one Starved page, zero failure lines.
/// Use the same deadline as the owned Git probe. Cancellation keeps the
/// slot reserved until the join confirms the old task has stopped.
const STATUS_TASK_TIMEOUT_SECS: u64 = crate::git::STATUS_INSPECTION_BUDGET.as_secs();

fn status_inspection_wedged(spawned_at: Instant, now: Instant) -> bool {
    now.saturating_duration_since(spawned_at) >= Duration::from_secs(STATUS_TASK_TIMEOUT_SECS)
}

/// Silence bound for dispatch holds (ADDED 2026-09-20, v0.113.85):
/// every skip site records its hold, but recording is debug-gated —
/// a repo can sit undispatched with zero journal trace until the
/// 600s Starved page (freeport 2026-09-20). Past this age the hold
/// warns (throttled by the cooldown below): one line per repo per
/// 5 min while held, silent otherwise. Pure decision helper — the
/// warn itself goes through `notify_throttled` so episodes re-arm.
const HOLD_WARN_AFTER_SECS: u64 = 60;
const HOLD_WARN_COOLDOWN_SECS: u64 = 300;

fn hold_warn_due(since: Instant, now: Instant) -> bool {
    now.saturating_duration_since(since) >= Duration::from_secs(HOLD_WARN_AFTER_SECS)
}

fn warn_aging_hold(
    holds: &HashMap<PathBuf, (String, Instant)>,
    cooldowns: &mut HashMap<String, Instant>,
    repo: &Path,
    now: Instant,
) {
    if let Some((reason, since)) = holds.get(repo) {
        if hold_warn_due(*since, now)
            && notify_throttled(
                cooldowns,
                &format!("holdwarn-{}-{}", repo.display(), reason),
                Duration::from_secs(HOLD_WARN_COOLDOWN_SECS),
            )
        {
            eprintln!(
                "⚠️ {} held '{}' for {}s — still undispatched (starves at 600s)",
                repo.display(),
                reason,
                now.saturating_duration_since(*since).as_secs()
            );
        }
    }
}

/// Request owned-task cancellation once at its execution deadline. Retain
/// pending + task identity until the join proves teardown. A reservation
/// without an owner is abandoned and can be reclaimed immediately.
fn abort_wedged_status_inspection(
    pending: &mut HashSet<PathBuf>,
    spawned_at: &mut HashMap<PathBuf, Instant>,
    aborts: &mut HashMap<PathBuf, ProbeOwner>,
    repo: &Path,
    now: Instant,
) -> bool {
    if !pending.contains(repo) {
        return false;
    }
    let wedged = !aborts.contains_key(repo)
        || spawned_at.get(repo).is_some_and(|spawned| {
            status_inspection_wedged(*spawned + aborts[repo].status_extension, now)
        });
    if !wedged {
        return false;
    }
    if let Some(owner) = aborts.get_mut(repo) {
        // Completion can race this request. Preserve the original age so a
        // normal late result still fails the result-staleness check.
        owner.request_cancellation()
    } else {
        pending.remove(repo);
        spawned_at.remove(repo);
        true
    }
}

fn abort_wedged_classification(
    pending: &mut HashSet<PathBuf>,
    since: &mut HashMap<PathBuf, (Instant, Duration)>,
    aborts: &mut HashMap<PathBuf, ProbeOwner>,
    repo: &Path,
    now: Instant,
) -> bool {
    if !pending.contains(repo)
        || (aborts.contains_key(repo)
            && !since
                .get(repo)
                .is_some_and(|(at, budget)| classification_pending_watchdog_due(*at, now, *budget)))
    {
        return false;
    }
    if let Some(owner) = aborts.get_mut(repo) {
        owner.request_cancellation()
    } else {
        pending.remove(repo);
        since.remove(repo);
        true
    }
}

/// Max age of a KEPT classification result for a dirty repo.
/// Results are kept across pulses so a quiet-window pulse never
/// forces a filter re-run — but a kept non-empty result can
/// describe a worktree that no longer exists (observed live
/// 2026-09-19: capture-anime-girls pinned 30+ min on an 815-entry
/// snapshot whose files were already gone, filter-clean-skipping
/// real dirt forever because the spawn gate requires no result).
/// Past this age a dirty repo's result is dropped and re-probed.
/// 120s is far above the 2s quiet window + 1s pulse (the keep's
/// purpose) and far below the 600s starvation threshold. Pure
/// decision helper for test.
///
/// v0.113.89: this bound deliberately does NOT scale with the job
/// budget, unlike the other two. `taken_at` is stamped when the job
/// COMPLETES (`results.insert(repo, (outcome, Instant::now()))`), so
/// this measures post-completion staleness, not job duration — a
/// 200s job still lands a fresh result. Raising it would only widen
/// the v0.113.76 "kept result pins the repo" window.
const CLASSIFICATION_RESULT_MAX_AGE_SECS: u64 = 120;

fn classification_result_expired(taken_at: Instant, now: Instant) -> bool {
    now.saturating_duration_since(taken_at)
        >= Duration::from_secs(CLASSIFICATION_RESULT_MAX_AGE_SECS)
}

/// ADDED 2026-09-18 (v0.113.67): dispatch-starvation signal. A repo that
/// is dirty but undispatched must page with its hold reason instead of
/// sitting silent (2026-09-18: 157 dirty scans / 16.5 min, zero output). Pure
/// decision helper for test: `dirty_since_age` is how long the repo has
/// been continuously dirty, `last_dispatch_age` is time since its last
/// successful reservation (`None` = never dispatched this lifetime).
/// Starved = dirty longer than the threshold with no dispatch inside it.
/// A repo dispatching steadily (even every minute) never trips, no matter
/// how old its dirt is.
const DISPATCH_STARVED_THRESHOLD_SECS: u64 = 600;

/// Boot grace for the starvation page: after a restart the whole
/// fleet legitimately queues behind the re-inspection storm
/// (observed 2026-09-19: every repo `status-pending` at once, two
/// repos still undispatched 681s after boot → false "Starved"
/// pages with identical ages). `last_dispatch` starts empty at
/// boot, so without a grace ANY repo dirty-through-restart pages
/// at the 10-min mark even while the scheduler works normally.
/// Pure helper for test.
const DISPATCH_STARVED_BOOT_GRACE_SECS: u64 = 900;

fn dispatch_starved_past_boot_grace(uptime: Duration) -> bool {
    uptime >= Duration::from_secs(DISPATCH_STARVED_BOOT_GRACE_SECS)
}

fn dispatch_starved(dirty_since_age: Duration, last_dispatch_age: Option<Duration>) -> bool {
    dirty_since_age >= Duration::from_secs(DISPATCH_STARVED_THRESHOLD_SECS)
        && last_dispatch_age
            .is_none_or(|age| age >= Duration::from_secs(DISPATCH_STARVED_THRESHOLD_SECS))
}

/// Prune per-repo hold/liveness maps to the live activity set. `activity`
/// entries are removed on clean/success, so any hold or dispatch stamp
/// for a repo outside it describes a previous window and must not linger
/// (stale holds would page forever; stale dispatch stamps would mask a
/// fresh stall). Pure helper for test.
fn prune_repo_liveness<Map>(
    map: &mut HashMap<PathBuf, Map>,
    activity: &HashMap<PathBuf, RepoActivity>,
) {
    map.retain(|repo, _| activity.contains_key(repo));
}

/// Drop expired backoff stamps (ADDED 2026-09-18, v0.113.68 watchdog
/// audit). Unexpired entries are kept — the backoff is still owed.
/// Pure helper for test.
fn prune_expired_cooldowns(map: &mut HashMap<PathBuf, Instant>, now: Instant) {
    map.retain(|_, until| now < *until);
}

#[derive(Debug)]
pub(crate) struct StatusSnapshot {
    pub(crate) status: dracon_git::types::RepoStatus,
    pub(crate) worktree_entries: Option<Vec<dracon_git::types::DiffFile>>,
}

#[cfg(test)]
impl StatusSnapshot {
    fn empty() -> Self {
        Self {
            status: dracon_git::types::RepoStatus::new(),
            worktree_entries: Some(Vec::new()),
        }
    }
}

pub(crate) async fn inspect_worktree_status(
    repo: &Path,
    watched: &BTreeSet<PathBuf>,
) -> Result<StatusSnapshot> {
    inspect_status_snapshot(repo, watched, None).await
}

async fn inspect_status_snapshot(
    repo: &Path,
    watched: &BTreeSet<PathBuf>,
    scheduler_budget: Option<Duration>,
) -> Result<StatusSnapshot> {
    use dracon_git::types::{DiffFile, FileStatus};

    let mut entries = Vec::new();
    let mut complete = true;
    let status = crate::git::inspect_status_with_entries(
        repo,
        scheduler_budget.unwrap_or(crate::git::STATUS_INSPECTION_BUDGET),
        watched,
        scheduler_budget.is_some(),
        |x, y, submodule_dirt, path| {
            if submodule_dirt || y == b'.' {
                return;
            }
            let kind = match (x, y) {
                (b'?', b'?') => FileStatus::Added,
                (b'.', b'M') => FileStatus::Modified,
                (b'.', b'D') => FileStatus::Deleted,
                (b'.', b'T') => FileStatus::TypeChange,
                _ => {
                    complete = false;
                    return;
                }
            };
            entries.push(DiffFile::new(path.to_path_buf(), kind));
        },
    )
    .await?;
    // Where the index differs from HEAD, the scheduler still needs a
    // combined HEAD-to-worktree diff, including cancellation of edits.
    let worktree_entries = (status.staged_files == 0 && complete).then_some(entries);
    Ok(StatusSnapshot {
        status,
        worktree_entries,
    })
}

/// ADDED 2026-09-18 (v0.113.74, firehose fairness): pipelined status
/// inspection. The serial scan loop used to `await` every repo's
/// `get_status()` inline, so one giant repo's 5–22s status (measured
/// live: ai-auto-writer up to 17.7s, dracon-platform up to 22.4s,
/// p99 824ms over 11.5k samples) head-of-line-blocked every repo
/// behind it in scan order. Status now runs as a per-repo task:
/// at most one in flight per repo, results collected ready-only at
/// the repo boundary, and results older than the max age below are
/// dropped as stale (the worktree moved on; re-probe next cycle).
/// A repo with no ready result yet records a `status-pending` hold
/// and is re-checked next cycle — small repos behind a stalled
/// giant are inspected and dispatched on time instead of waiting.
pub(crate) type StatusJoin =
    tokio::task::JoinHandle<(PathBuf, Result<StatusSnapshot, anyhow::Error>)>;

/// Maximum advisory snapshot age, still measured from SPAWN, not collection.
/// Allow the full bounded inspection plus a 30-second collection window.
/// Previously every 31–59s successful inspection was rejected despite its
/// 60s execution budget. Classification/staging still revalidates content;
/// this snapshot only admits work, never bypasses a commit or ownership gate.
const STATUS_RESULT_MAX_AGE_SECS: u64 = STATUS_TASK_TIMEOUT_SECS + 30;

fn status_result_is_stale(spawned: Instant, now: Instant) -> bool {
    now.saturating_duration_since(spawned) >= Duration::from_secs(STATUS_RESULT_MAX_AGE_SECS)
}

/// Collect finished status tasks without blocking. Finished tasks
/// release their repo's `pending` reservation; results stamp into
/// `results` with their spawn time for the staleness check at the
/// repo boundary. Never awaits unfinished tasks: a slow repo's
/// inspection retains its ownership without stalling the scan.
fn collect_ready_status(
    jobs: &mut FuturesUnordered<StatusJoin>,
    pending: &mut HashSet<PathBuf>,
    aborts: &mut HashMap<PathBuf, ProbeOwner>,
    spawned_at: &mut HashMap<PathBuf, Instant>,
    results: &mut HashMap<PathBuf, (Result<StatusSnapshot, anyhow::Error>, Instant)>,
) {
    while let Some(joined) = next_ready_classification(jobs) {
        if let Some((repo, outcome)) = identify_probe_join(joined, aborts) {
            pending.remove(&repo);
            let at = spawned_at.remove(&repo).unwrap_or_else(Instant::now);
            if let Err(error) = &outcome {
                eprintln!("⚠️ {} status task failed: {}", repo.display(), error);
            }
            results.insert(repo, (outcome, at));
        }
    }
}

/// ADDED 2026-09-18 (v0.113.74, firehose fairness): classification
/// scaling guard. A giant repo whose filter-aware diff always exceeds
/// the 30s job timeout used to respawn a fresh 30s job ~every 31s
/// (flat 1s failure cooldown) — burning a blocking thread and git
/// subprocesses forever while never producing a dispatchable result.
/// Consecutive failures now scale the re-probe cooldown
/// exponentially (1s, 2s, 4s, … capped at 5 min); any successful
/// result resets the count. Pure decision helper for test.
const CLASSIFICATION_BACKOFF_CAP_SECS: u64 = 300;

fn classification_backoff_secs(consecutive_failures: usize) -> Duration {
    if consecutive_failures == 0 {
        return Duration::from_secs(1);
    }
    let shift = consecutive_failures.saturating_sub(1).min(9) as u32;
    Duration::from_secs(
        1u64.saturating_mul(1 << shift)
            .min(CLASSIFICATION_BACKOFF_CAP_SECS),
    )
}

/// ADDED 2026-09-18 (v0.113.74, firehose fairness): rate-aware pile
/// verdict. Tracks untracked-file arrival vs drain (commit) rates per
/// repo over the window since the last alert: arrival accumulates
/// positive deltas, drain accumulates negative deltas. Fires only
/// when the pile is big AND still growing net-positive over at least
/// a minute — a draining firehose pages nothing. Returns the two
/// rates per minute for the alert message. Pure decision helper.
const PILE_ALERT_MIN_UNTRACKED: u64 = 500;
const PILE_ALERT_MIN_WINDOW_SECS: u64 = 60;

/// Fold one status sample into the repo's pile window. Positive
/// deltas accumulate as arrival (generator output), negative deltas
/// as drain (commits carrying files away). Returns the updated
/// (curr, arrival, drain, window_start) for the alert check.
fn pile_watch_sample(
    watch: &mut HashMap<PathBuf, (u64, u64, u64, Instant)>,
    repo: &Path,
    curr_untracked: u64,
    now: Instant,
) -> (u64, u64, u64, Instant) {
    let entry = watch
        .entry(repo.to_path_buf())
        .or_insert((curr_untracked, 0, 0, now));
    if curr_untracked > entry.0 {
        entry.1 += curr_untracked - entry.0;
    } else {
        entry.2 += entry.0 - curr_untracked;
    }
    entry.0 = curr_untracked;
    *entry
}

fn pile_alert_due(
    curr_untracked: u64,
    arrival_files: u64,
    drain_files: u64,
    window_secs: u64,
) -> Option<(f64, f64)> {
    if curr_untracked < PILE_ALERT_MIN_UNTRACKED || window_secs < PILE_ALERT_MIN_WINDOW_SECS {
        return None;
    }
    let window_min = window_secs as f64 / 60.0;
    let arrival_per_min = arrival_files as f64 / window_min;
    let drain_per_min = drain_files as f64 / window_min;
    if arrival_files > drain_files {
        Some((arrival_per_min, drain_per_min))
    } else {
        None
    }
}

/// Bound for a classification reservation without a result. The job's
/// own wall clock is [`crate::git::filter_aware_budget_secs`] (30s for a
/// small repo — the value the flat cap used to be), and this is 3x that.
/// A reservation older than the bound means the result path desynced (job
/// lost without a join error surfacing) and the repo would otherwise sit
/// dirty with no spawn and no eligibility log forever. Pure decision
/// helper for test.
///
/// v0.113.89: was a flat 90s tied to the old flat 30s job, and is now
/// derived per repo so that 3x ratio survives the budget scaling. A
/// small repo still loses a wedged job after exactly 90s; a 65-file
/// monorepo gets 540s — headroom without a global bump, which would
/// have pushed this past the 600s dispatch-starvation paging threshold.
fn classification_pending_watchdog_due(
    spawned_at: Instant,
    now: Instant,
    job_budget: Duration,
) -> bool {
    now.saturating_duration_since(spawned_at) >= job_budget * 3
}

const STUCK_REPO_EXPIRY_SECS: u64 = 24 * 60 * 60; // 24 hours

/// Collect completed work without cancelling or dropping pending jobs.
async fn next_ready_result<S: futures::Stream + Unpin>(tasks: &mut S) -> Option<S::Item> {
    use futures::FutureExt;
    tasks.next().now_or_never().flatten()
}

/// Keep pulses start-to-start: inspection time is part of the interval,
/// not an extra delay added to it. An overrun schedules the next scan now.
fn remaining_pulse(interval: Duration, elapsed: Duration) -> Duration {
    interval.saturating_sub(elapsed)
}

/// Decide whether a worktree classification must precede dispatch. A worker
/// with staged intent already has work to verify against the captured index.
fn needs_classification(
    status_is_clean: bool,
    ahead: usize,
    behind: usize,
    has_origin: bool,
    has_upstream: bool,
    staged_intent: bool,
) -> bool {
    !staged_intent && (!status_is_clean || ahead > 0 || behind > 0 || !has_origin || !has_upstream)
}

fn scheduler_unix_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

fn dispatch_due(
    now: Instant,
    changed_at: Instant,
    dirty_since: Option<Instant>,
    quiet: Duration,
) -> bool {
    dirty_since.is_some_and(|since| now.saturating_duration_since(since) >= Duration::from_secs(5))
        || now.saturating_duration_since(changed_at) >= quiet
}

/// Rank a repository before performing serial status/maintenance inspection.
fn scan_priority(due: bool, classification_ready: bool, established: bool) -> u8 {
    if due {
        0
    } else if classification_ready {
        1
    } else if established {
        3
    } else {
        2
    }
}

/// Reconcile filesystem evidence with a monotonic quiet clock. A repeated
/// snapshot retains its anchor, including unknown/future timestamps; it must
/// not postpone eligibility forever just because wall time is suspect.
#[derive(Default)]
struct QuietEvidence {
    snapshot: Option<Vec<(PathBuf, Option<std::time::SystemTime>)>>,
    anchor: Option<Instant>,
    status_fingerprint: Option<String>,
}

impl QuietEvidence {
    fn observe(
        &mut self,
        snapshot: Vec<(PathBuf, Option<std::time::SystemTime>)>,
        wall_now: std::time::SystemTime,
        now: Instant,
        epoch: Instant,
    ) -> Instant {
        if self.snapshot.as_ref() != Some(&snapshot) {
            let newest = snapshot.iter().try_fold(None, |latest, (_, stamp)| {
                stamp.map(|stamp| Some(latest.map_or(stamp, |old| std::cmp::max(old, stamp))))
            });
            let age = newest
                .flatten()
                .and_then(|stamp| wall_now.duration_since(stamp).ok());
            self.anchor = Some(
                age.and_then(|age| now.checked_sub(age))
                    .unwrap_or(now)
                    .max(epoch),
            );
            if debug_enabled() {
                eprintln!(
                    "scheduler: quiet_clock_assignment discovery_ms={} evidence_unix_ns={:?} anchor_ms={}",
                    now.saturating_duration_since(epoch).as_millis(),
                    newest.flatten().and_then(|stamp| stamp.duration_since(std::time::SystemTime::UNIX_EPOCH).ok()).map(|age| age.as_nanos()),
                    self.anchor.unwrap_or(now).saturating_duration_since(epoch).as_millis(),
                );
            }
            self.snapshot = Some(snapshot);
        }
        self.anchor.unwrap_or(now)
    }
}

/// Include ctime on Unix: restored/backdated mtimes must not make a new
/// write appear quiet. Missing files (deletions) use observation time.
fn quiet_evidence_snapshot(
    repo: &Path,
    entries: &[dracon_git::types::DiffFile],
) -> Vec<(PathBuf, Option<std::time::SystemTime>)> {
    let mut snapshot: Vec<_> = entries
        .iter()
        .map(|entry| {
            let safe = !entry.path.is_absolute()
                && !entry
                    .path
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir));
            let stamp = safe
                .then(|| std::fs::symlink_metadata(repo.join(&entry.path)).ok())
                .flatten()
                .and_then(|meta| {
                    let modified = meta.modified().ok()?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        let seconds = u64::try_from(meta.ctime()).ok()?;
                        let nanos = u32::try_from(meta.ctime_nsec()).ok()?;
                        let changed = std::time::SystemTime::UNIX_EPOCH
                            .checked_add(Duration::new(seconds, nanos))?;
                        Some(modified.max(changed))
                    }
                    #[cfg(not(unix))]
                    {
                        Some(modified)
                    }
                });
            (entry.path.clone(), stamp)
        })
        .collect();
    snapshot.sort_by(|a, b| a.0.cmp(&b.0));
    snapshot
}

/// Book provisional per-repo activity from the STATUS transition alone.
/// Called when classification is still pending so `changed_at`/`dirty_since`
/// anchor on the first status-dirty pulse. The fingerprint MUST use the same
/// format as the confirmed path: when the classification result arrives and
/// confirms dirtiness, the fingerprint is unchanged, so changed_at keeps the
/// status-transition anchor (a format mismatch reset it one pulse late —
/// observed 2026-09-17: quiet=39ms at the 2.2s pulse).
fn book_provisional_activity(
    activity: &mut HashMap<PathBuf, RepoActivity>,
    repo: &Path,
    fingerprint: String,
    provisional_dirty: bool,
    now: Instant,
) {
    match activity.get_mut(repo) {
        Some(entry) => {
            if entry.fingerprint != fingerprint {
                entry.fingerprint = fingerprint;
                entry.changed_at = now;
                entry.failure_count = 0;
            }
            if provisional_dirty && entry.dirty_since.is_none() {
                entry.dirty_since = Some(now);
            } else if !provisional_dirty {
                entry.dirty_since = None;
            }
        }
        None => {
            activity.insert(
                repo.to_path_buf(),
                RepoActivity {
                    fingerprint,
                    changed_at: now,
                    dirty_since: if provisional_dirty { Some(now) } else { None },
                    ahead_since: None,
                    ahead_count: 0,
                    behind_since: None,
                    mirror_consecutive_fails: HashMap::new(),
                    failure_count: 0,
                    remote_failures: HashMap::new(),
                    ownership: None,
                    ownership_at: None,
                    blocked_since: None,
                    unowned_since: None,
                },
            );
        }
    }
}

/// Reserve ownership at the dispatch boundary, independent of status branches.
fn request_worker_cancellation(workers: &HashMap<PathBuf, tokio::task::AbortHandle>, repo: &Path) {
    if let Some(worker) = workers.get(repo) {
        worker.abort();
    }
}

fn reserve_sync(in_flight: &mut HashSet<PathBuf>, repo: &Path) -> bool {
    in_flight.insert(repo.to_path_buf())
}

/// This cycle's dispatched-repo set for the trailing drain.
///
/// ADDED 2026-10-03 (audit R4-SC-17): the drain's "still running"
/// set must seed from THIS cycle's `to_sync` drain only — never from
/// `in_flight.clone()`, which still holds previous cycles'
/// detached-registry repos and inflated the per-cycle message. The
/// drain loop removes completions; the survivors are this cycle's
/// genuinely still-running tasks. Generic over the handle type so
/// tests can pin the contract without spawning join handles.
fn drained_repo_set<H>(to_sync: &[(PathBuf, H)]) -> HashSet<PathBuf> {
    to_sync.iter().map(|(repo, _)| repo.clone()).collect()
}

// REMOVED 2026-10-03 (audit R4-SC-07): the M1 per-generation
// `detached_discard` machinery (`should_discard_stale_detached_result`
// + `dispatch_gen` + the trailing-drain check) guarded a
// force-clear-and-redispatch race that no longer exists — ownership is
// retained until the worker joins, nothing is ever force-cleared or
// re-dispatched, and the wedged task's own result is the only one and
// MUST be applied (R4-SC-02 routes it to PushPaused). The marker map
// was never inserted anywhere, so the check was dead code; inserting
// a marker on abort would have discarded that sole result. If
// force-clearing ever returns, this design needs rethinking (including
// the PushPaused wedge semantics), not a revival of the marker.

/// MOVED 2026-11-01 to `crate::git` so the lock janitor and the abandoned
/// tmp_pack sweeper share ONE verdict; daemon tests call it via that path.
fn fuser_lock_is_in_use(lock: &Path) -> Result<bool> {
    crate::git::fuser_path_in_use(lock)
}

#[cfg(unix)]
fn remove_checked_stale_lock(path: &Path, scanned: &std::fs::Metadata) -> Result<bool> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

    // Open after fuser so its scan never counts the janitor as a user.
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let matches_scan = |metadata: &std::fs::Metadata| {
        metadata.is_file()
            && metadata.dev() == scanned.dev()
            && metadata.ino() == scanned.ino()
            && metadata.ctime() == scanned.ctime()
            && metadata.ctime_nsec() == scanned.ctime_nsec()
    };
    if !matches_scan(&file.metadata()?) {
        return Ok(false);
    }
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => return Ok(false),
        Err(error) => return Err(error.into()),
    }
    if !matches_scan(&std::fs::symlink_metadata(path)?) {
        return Ok(false);
    }
    std::fs::remove_file(path)?;
    Ok(true)
}

#[cfg(not(unix))]
fn remove_checked_stale_lock(_path: &Path, _scanned: &std::fs::Metadata) -> Result<bool> {
    Ok(false)
}

/// Minimum lock age before the index-lock sweeps may remove a
/// fuser-clean lock.
///
/// ADDED 2026-10-05 (stale-lock janitor): the sweep used to run at
/// startup only, so a lock created mid-session (crashed git, killed
/// stage task) sat until the next restart — dracon-platform stalled
/// 6h on 2026-10-05 with zero journal trace. The sweep now also runs
/// every pulse; the floor keeps a fuser blind spot (root holder,
/// pid namespace) or a create→scan race from yanking a live lock.
/// The age only controls when the janitor checks liveness. Epochs can
/// legitimately retain an index lock past this floor.
const STALE_INDEX_LOCK_AGE_SECS: u64 = 120;

/// Remove stale index locks from the discovered checkouts. The checker is
/// injected so the path-resolution behavior can be tested without relying on
/// the host's `fuser` binary.
///
/// Called at startup AND once per scheduler pulse (the per-cycle call
/// is what heals mid-session stalls). Locks younger than
/// STALE_INDEX_LOCK_AGE_SECS are retained without consulting fuser.
/// A negative result still requires the file ownership and identity checks.
/// An unmeasurable mtime proceeds to the fuser verdict (which itself
/// fails closed), since a skewed clock must not pin a repo forever.
fn remove_stale_index_locks<F>(repo_set: &BTreeSet<PathBuf>, fuser_check: F) -> u64
where
    F: Fn(&Path) -> Result<bool>,
{
    let mut locks_removed = 0u64;
    for repo in repo_set {
        for lock in stale_lock_candidates(repo) {
            if let Ok(scanned) = std::fs::symlink_metadata(&lock) {
                if !scanned.is_file() {
                    continue;
                }
                let age_secs = scanned
                    .modified()
                    .ok()
                    .and_then(|t| std::time::SystemTime::now().duration_since(t).ok())
                    .map(|d| d.as_secs());
                if age_secs.is_some_and(|s| s < STALE_INDEX_LOCK_AGE_SECS) {
                    veprintln!(
                        1,
                        "⏳ index.lock sweep: retaining fresh lock in {} (age under {}s)",
                        repo.display(),
                        STALE_INDEX_LOCK_AGE_SECS
                    );
                    continue;
                }
                eprintln!(
                    "🧹 index.lock sweep: found {} in {} (checking fuser...)",
                    lock.file_name()
                        .map(|n| n.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                    repo.display()
                );
                match fuser_check(&lock) {
                    Ok(false) => match remove_checked_stale_lock(&lock, &scanned) {
                        Ok(true) => {
                            eprintln!(
                                "🧹 index.lock sweep: removed stale lock {} in {} (fuser-clean, age over {}s)",
                                lock.display(),
                                repo.display(),
                                STALE_INDEX_LOCK_AGE_SECS
                            );
                            locks_removed += 1;
                        }
                        Ok(false) => veprintln!(
                            1,
                            "⏳ index.lock sweep: retaining {} because it is owned or changed",
                            lock.display()
                        ),
                        Err(error) => eprintln!(
                            "⚠️ index.lock sweep: could not verify or remove {}: {}",
                            lock.display(),
                            error
                        ),
                    },
                    Ok(true) => {
                        eprintln!(
                            "⏳ index.lock sweep: retaining {} because fuser reports it is in use",
                            lock.display()
                        );
                    }
                    Err(e) => {
                        eprintln!(
                        "⚠️ index.lock sweep: retaining {} because fuser could not verify it is stale: {}",
                        lock.display(),
                        e
                    );
                    }
                }
            }
        }
    }
    locks_removed
}

/// Lock files the janitor may consider, in gitdir-relative form.
///
/// ADDED 2026-11-01: the sweep originally handled ONLY `index.lock`, so a
/// 6.3-hour-old `refs/heads/main.lock` and then `HEAD.lock` wedged
/// dracon-platform with `cannot lock ref` while the janitor reported nothing
/// to do. A crashed or killed `git push`/`commit` leaves exactly these files.
/// Each candidate is still gated by the age floor and by `fuser`, so a live
/// ref update (which holds these for milliseconds) is never interrupted.
fn stale_lock_candidates(repo: &Path) -> Vec<PathBuf> {
    let gitdir = crate::git::path_gitdir(repo).unwrap_or_else(|| repo.join(".git"));
    let mut candidates = vec![
        gitdir.join("index.lock"),
        gitdir.join("HEAD.lock"),
        gitdir.join("packed-refs.lock"),
    ];
    for sub in ["refs/heads", "refs/tags", "refs/remotes"] {
        collect_lock_files(&gitdir.join(sub), &mut candidates, 0);
    }
    candidates
}

fn collect_lock_files(dir: &Path, out: &mut Vec<PathBuf>, depth: usize) {
    // Bounded depth: refs are shallow; refuse to walk an unexpected tree.
    if depth > 4 {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        // Symlinks are never lock files git created here; skip them so a
        // planted link cannot make the janitor delete something else.
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            collect_lock_files(&path, out, depth + 1);
        } else if path.extension().is_some_and(|e| e == "lock") {
            out.push(path);
        }
    }
}

/// ADDED 2026-07-27 (v0.113.5, audit M4): the canonical
/// classification of a `sync_repo` result against the activity
/// entry. Both the main apply phase and the trailing-drain path
/// route through this single function so divergence is
/// structurally impossible. Pre-fix, the two paths each had
/// their own `match sync_res { ... }` block with two divergence
/// bugs the audit caught. First, the trailing-drain `NothingToDo`
/// did nothing (no activity.remove / failure_count reset, leaking
/// entries across cycles). Second, the trailing-drain `Synced`
/// did not call `stuck_push_repos.remove + save` (ledger would
/// stay stale until a main-phase success).
/// Extracted to a `pub(crate)` free function + enum so the
/// classification matrix is independently testable from the
/// `daemon::tests` module via
/// `test_m4_helper_structurally_unified`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ApplyOutcome {
    /// The work succeeded in some sense (Synced / NothingToDo /
    /// FilterOnly). The caller removes the activity entry,
    /// resets failure_count, and clears stuck-ledger /
    /// max-fail-cooldown state.
    Success,
    /// Needs-human block (merge in progress, ownership guard,
    /// etc.). Retain the activity entry but DO NOT increment
    /// failure_count.
    Blocked,
    /// Auto-commit backstop skip (operator committing faster
    /// than the daemon can push). Retain the activity entry and
    /// DO NOT increment failure_count.
    BackstopSkipped,
    /// ADDED 2026-09-18 (v0.113.69, commit-despite-paused-push):
    /// push deliberately not attempted this cycle (commit-only mode
    /// for Backoff/Exhausted repos, or every remote individually
    /// paused). Not a failure, not a success: retain the activity
    /// entry, DO NOT increment failure_count, DO NOT touch the
    /// stuck ledger.
    PushPaused,
    /// Push failed or sync returned an error. Retain the
    /// activity entry and increment failure_count.
    Failure,
}

/// ADDED 2026-07-27 (v0.113.5, audit M4): single source of
/// truth for applying a `sync_repo` result to the activity
/// entry. Both the main apply phase and the trailing-drain path
/// call this function so divergence is structurally impossible.
/// Returns `ApplyOutcome` for the caller to use in the
/// cross-cutting bookkeeping (activity.remove / failure_count
/// adjustment / max_fail_cooldowns removal). The `is_late` flag
/// flips the human-readable log suffix from empty to ` (late)`
/// for the trailing-drain path.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_outcome(
    repo: &Path,
    sync_res: &Result<SyncOutcome, anyhow::Error>,
    remote_failures: HashMap<String, RemoteFailInfo>,
    entry: &mut RepoActivity,
    stage_cooldowns: &mut HashMap<PathBuf, Instant>,
    stuck_push_repos: &mut HashMap<PathBuf, StuckRepoEntry>,
    is_late: bool,
) -> ApplyOutcome {
    // FIXED 2026-10-03 (audit R4-SC-02): a wedged-task abort (or
    // daemon shutdown) arrives here as Err(JoinError{cancelled})
    // with an EMPTY remote_failures map (see the spawn wrapper).
    // The old code fell into the unconditional overwrite below —
    // wiping the sick remotes' pause counters, so the next cycle
    // re-hammered backing-off remotes — and returned Failure,
    // burning failure_count toward MAX_FAILURES for an outcome
    // that is unknown, not failed. Treat it like PushPaused
    // (retain activity, no count, no cooldown, no ledger touch),
    // mirroring the push-level R3-L13 cancellation mapping. A
    // panicked worker (JoinError, NOT cancelled) still falls
    // through to the genuine-Failure arm below.
    if let Err(e) = sync_res {
        if push_error_is_cancellation(e) {
            eprintln!(
                "⏭️ {} sync task cancelled{} (wedge abort or shutdown — outcome unknown, not failed; retaining pause memory)",
                repo.display(),
                if is_late { " (late)" } else { "" }
            );
            return ApplyOutcome::PushPaused;
        }
    }
    if !matches!(sync_res, Ok(SyncOutcome::OperationDeferred)) {
        entry.remote_failures = remote_failures;
        entry.mirror_consecutive_fails = entry.remote_failures.clone();
    }
    // CHANGED 2026-07-21 (v0.112.31, audit M1/F1.7+F3.9):
    // populate `mirror_consecutive_fails` from the per-remote
    // failure counts (see the main apply phase for the full
    // rationale).
    let late_tag = if is_late { " (late)" } else { "" };
    match sync_res {
        Ok(SyncOutcome::Synced) => {
            eprintln!("🔁 synced{} {}", late_tag, repo.display());
            let _ = std::io::stderr().flush();
            // CHANGED 2026-07-27 (v0.113.5, audit M4): both
            // phases now clear the stuck-ledger on success (was
            // trailing-drain-missing pre-fix).
            // R3-L11: reload-before-save — persisting the cycle-start
            // snapshot here would clobber same-cycle worker increments.
            stuck_push_repos.remove(repo);
            remove_stuck_repo_entry(repo);
            ApplyOutcome::Success
        }
        Ok(SyncOutcome::NothingToDo) => {
            if debug_enabled() {
                eprintln!("🐛 {} nothing to commit{}", repo.display(), late_tag);
            }
            // CHANGED 2026-07-27 (v0.113.5, audit M4):
            // trailing-drain NothingToDo now clears
            // stuck-ledger + failure_count + max-fail-
            // cooldown, matching the main phase. Pre-fix the
            // trailing-drain path silently dropped the result,
            // leaking activity entries across cycles for repos
            // that briefly appeared NothingToDo after a
            // successful cycle.
            // R3-L11: reload-before-save — persisting the cycle-start
            // snapshot here would clobber same-cycle worker increments.
            stuck_push_repos.remove(repo);
            remove_stuck_repo_entry(repo);
            ApplyOutcome::Success
        }
        Ok(SyncOutcome::FilterOnly) => {
            if debug_enabled() {
                eprintln!(
                    "🐛 {} filter-only dirty{}, cooldown 300s",
                    repo.display(),
                    late_tag
                );
            }
            stage_cooldowns.insert(
                repo.to_path_buf(),
                Instant::now() + Duration::from_secs(300),
            );
            // FIXED 2026-10-03 (audit R3-L12): this arm returns
            // Success, whose contract (see the enum doc) is "resets
            // failure_count AND clears stuck-ledger" — the old code
            // kept the ledger, so alternating push-fail/filter-only
            // cycles reset the accounting while the ledger survived,
            // defeating backoff. Clear like Synced/NothingToDo.
            stuck_push_repos.remove(repo);
            remove_stuck_repo_entry(repo);
            ApplyOutcome::Success
        }
        Ok(SyncOutcome::Blocked) => {
            if debug_enabled() {
                eprintln!(
                    "🐛 {} blocked{} (guard or manual intervention)",
                    repo.display(),
                    late_tag
                );
            }
            stage_cooldowns.insert(
                repo.to_path_buf(),
                Instant::now() + Duration::from_secs(300),
            );
            // ADDED 2026-07-22 (v0.112.37): sustained-block
            // tracking — matches both phases now.
            entry.blocked_since.get_or_insert(Instant::now());
            ApplyOutcome::Blocked
        }
        Ok(SyncOutcome::BackstopSkipped) => {
            if debug_enabled() {
                eprintln!(
                    "🐛 {} backstop skip{}, cooldown 60s",
                    repo.display(),
                    late_tag
                );
            }
            stage_cooldowns.insert(repo.to_path_buf(), Instant::now() + Duration::from_secs(60));
            ApplyOutcome::BackstopSkipped
        }
        Ok(SyncOutcome::StagedPending) => {
            eprintln!(
                "⏳ {} staged epoch has retained follow-up work{}",
                repo.display(),
                late_tag
            );
            // Real progress is not proof of clean publication: retain failure,
            // blocked and activity evidence without a filter-only cooldown.
            ApplyOutcome::PushPaused
        }
        Ok(SyncOutcome::PublicationPending) => {
            // A successful local pass is not evidence of publication. Keep
            // the activity, failure budget, blocked age and stuck ledger.
            eprintln!("⏳ {} publication pending{} (another publication owner; no transport failure recorded)", repo.display(), late_tag);
            ApplyOutcome::PushPaused
        }
        Ok(SyncOutcome::OperationDeferred) => {
            // No work was attempted. Retain failure/blocked evidence and the
            // activity entry; do not claim a commit or consume a push retry.
            stage_cooldowns.insert(repo.to_path_buf(), Instant::now() + Duration::from_secs(60));
            ApplyOutcome::BackstopSkipped
        }
        Ok(SyncOutcome::PushPaused) => {
            eprintln!(
                "⏸️ {} committed but push paused{} (Backoff/Exhausted or all remotes paused — will retry when unpaused; no failure recorded)",
                repo.display(),
                late_tag
            );
            entry.blocked_since = None;
            ApplyOutcome::PushPaused
        }
        Ok(SyncOutcome::PushFailed) => {
            eprintln!(
                "⚠️ {} committed but push failed{} (will retry)",
                repo.display(),
                late_tag
            );
            // A single failed push is transient by default. It remains
            // visible in the journal, incident ledger, and stuck-push
            // ledger; user-facing notification is deferred until the
            // persistent/stuck state machine says the failure survived
            // the retry budget.
            // ADDED 2026-07-22 (v0.112.37): no longer blocked.
            entry.blocked_since = None;
            ApplyOutcome::Failure
        }
        Err(e) => {
            eprintln!("⚠️ sync failed{} for {}: {:#}", late_tag, repo.display(), e);
            // As above, retain the detailed failure in the journal/ledger
            // and let sustained-state handling decide when to notify.
            // ADDED 2026-07-22 (v0.112.37): no longer blocked.
            entry.blocked_since = None;
            ApplyOutcome::Failure
        }
    }
}

/// Count unpushed commits by comparing local HEAD to configured remote HEADs.
/// This catches repos that have remotes but no upstream tracking branch and no
/// remote-tracking refs yet (e.g. a repo that just received mirror remotes).
pub(crate) fn count_unpushed_vs_configured_remotes(repo: &Path, remote_names: &[String]) -> u64 {
    if remote_names.is_empty() {
        return 0;
    }
    let branch = crate::git::current_branch(repo).unwrap_or_else(|| "main".to_string());
    let local_head = crate::policy::std_git_command()
        .args(["rev-parse", "HEAD"])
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
    let Some(local_head) = local_head else {
        return 0;
    };

    for remote in remote_names {
        let output = crate::policy::std_git_command()
            .args(["ls-remote", remote, &format!("refs/heads/{branch}")])
            .current_dir(repo)
            .output();
        let Ok(output) = output else {
            return 1;
        };
        if !output.status.success() {
            return 1;
        }
        let stdout = String::from_utf8_lossy(&output.stdout);
        let Some(remote_hash) = stdout
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().next())
        else {
            return 1;
        };
        if remote_hash != local_head {
            return 1;
        }
    }
    0
}

/// Configure standard mirror remotes only when the repo has no remotes yet.
pub(crate) fn configure_standard_remotes_if_missing(repo: &Path, policy: &SyncPolicy) -> bool {
    let has_any_remote = has_origin_remote(repo)
        || !policy.remotes.is_empty()
            && policy
                .remotes
                .iter()
                .any(|r| crate::git::multi_remote::get_remote_url(repo, &r.name).is_some());

    // ADDED 2026-07-19 (goal `4555eaf6`): if the repo has mirror
    // remotes (github/gitlab/codeberg) but no `origin`, ensure
    // `origin` is set to the github mirror. This is the case for
    // older repos that were added to the watch list before
    // `origin` was the convention. Without this, VS Code's
    // `git push` falls back to the alphabetically-first remote
    // (often codeberg) and the daemon's PUBLISH cell reads
    // `codeberg/main` for what is actually a github-primary repo.
    //
    // Only fires when mirrors exist but origin is absent. If the
    // repo has no mirrors at all (truly bare), we fall through to
    // the existing configure-mirrors-if-missing path below.
    if has_any_remote && !has_origin_remote(repo) {
        if let Err(error) =
            crate::git::multi_remote::ensure_origin_for_vscode(repo, &policy.remotes)
        {
            eprintln!(
                "⚠️ failed to configure origin for {}: {}",
                repo.display(),
                error
            );
        }
    }
    if !has_any_remote && !policy.remotes.is_empty() {
        let repo_name = repo
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        eprintln!("🔧 {} configuring standard mirror remotes", repo.display());
        // CHANGED 2026-06-23 (goal mqqsyzyd-qkvna5): honor
        // per-repo `exclude_remotes` so a repo can opt out of a
        // specific mirror at the very first auto-configure step.
        // Without this, the daemon would add the excluded remote
        // here and then `push_mirror_remotes` would skip it on
        // every push — leaving a useless remote entry in
        // `.git/config`.
        let repo_override = crate::policy::load_repo_override(repo);
        // R4-SR-04: unparsable override → configure nothing (the
        // intended exclude_remotes are unknown; adding remotes now
        // would cement config the operator tried to refuse). Retried
        // next cycle; self-heals when the typo is fixed.
        if repo_override.override_parse_error.is_some() {
            eprintln!(
                "🚫 {} skipping remote configure: unparsable .dracon/dracon-sync.toml",
                repo.display()
            );
            return false;
        }
        let mut combined_exclude = repo_override.exclude_remotes.clone();
        // ADDED 2026-07-17 (goal `codeberg-public-only`): also exclude
        // codeberg at auto-configure time when the public-only policy
        // is active AND the cached visibility says private. Without
        // this, the codeberg remote would be added to `.git/config`
        // even though the push path would skip it — leaving a dead
        // entry that confuses `git remote -v` and any other tooling
        // that walks the remote list. See
        // `docs/design/codeberg-public-only-policy-2026-07-17.md`.
        let codeberg_public_only_effective = repo_override
            .codeberg_public_only
            .unwrap_or(policy.codeberg_public_only);
        if codeberg_public_only_effective {
            let cached_priv = crate::visibility::cached_repo_visibility(
                repo,
                policy.sync_visibility_interval_hours,
            );
            let skip_codeberg = match cached_priv {
                Some(true) | None => true,
                Some(false) => false,
            };
            if skip_codeberg && !combined_exclude.iter().any(|e| e == "codeberg") {
                combined_exclude.push("codeberg".to_string());
            }
        }
        // ADDED 2026-07-21 (v0.112.30): also skip codeberg at
        // discovery when its effective auto_create is off (v0.112.28
        // quota posture) and the repo has no codeberg tracking ref.
        // Mirrors the push-level exclusion in `push_mirror_remotes`
        // so the dead remote is never added for new repos in the
        // first place (previously it was added here, then every push
        // failed with "Forgejo: Push to create is not enabled" until
        // `remove_stale_remotes` cleaned it up).
        if crate::git::multi_remote::codeberg_push_excluded_for_repo(
            &policy.remotes,
            repo_override.auto_create_on_codeberg,
            crate::git::multi_remote::has_codeberg_tracking_ref(repo),
            repo,
            policy.sync_visibility_interval_hours,
        ) && !combined_exclude.iter().any(|e| e == "codeberg")
        {
            combined_exclude.push("codeberg".to_string());
        }
        crate::git::multi_remote::configure_all_remotes(
            repo,
            &policy.remotes,
            &repo_name,
            &combined_exclude,
        );
        true
    } else {
        false
    }
}

/// Return the primary remote VS Code should use for Publish Branch.
///
/// `origin` wins when present for backwards compatibility. For mirror-only
/// repos, `github` is the conventional primary mirror because VS Code expects a
/// single publish remote and the daemon still pushes explicitly to all mirrors.
fn primary_publish_remote(repo: &Path, policy: &SyncPolicy) -> Option<String> {
    let remotes = crate::git::multi_remote::list_remotes(repo);
    let remote_set: HashSet<&str> = remotes.iter().map(String::as_str).collect();
    if remote_set.contains("origin") {
        return Some("origin".to_string());
    }
    if remote_set.contains("github") {
        return Some("github".to_string());
    }
    policy
        .remotes
        .iter()
        .find(|r| remote_set.contains(r.name.as_str()))
        .map(|r| r.name.clone())
}

/// Configure `branch.<current>.remote` and `branch.<current>.merge` when the
/// current branch has no upstream. This removes VS Code's "Publish Branch"
/// prompt for mirror-only repos while preserving daemon explicit mirror pushes.
pub(crate) fn configure_publish_upstream_if_missing(
    repo: &Path,
    policy: &SyncPolicy,
) -> Result<bool> {
    if has_tracking_upstream(repo) {
        return Ok(false);
    }
    let Some(branch) = current_branch(repo) else {
        return Ok(false);
    };
    if !is_safe_branch_name(&branch) {
        return Ok(false);
    }
    let Some(remote) = primary_publish_remote(repo, policy) else {
        return Ok(false);
    };
    let remote_key = format!("branch.{branch}.remote");
    let merge_key = format!("branch.{branch}.merge");
    crate::git::set_git_config(repo, &remote_key, &remote)
        .with_context(|| format!("failed to set {remote_key} in {}", repo.display()))?;
    crate::git::set_git_config(repo, &merge_key, &format!("refs/heads/{branch}"))
        .with_context(|| format!("failed to set {merge_key} in {}", repo.display()))?;
    eprintln!(
        "🔧 {} configured publish upstream for {branch} on {remote}",
        repo.display()
    );
    Ok(true)
}

/// Refresh the configured publish upstream after a successful push.
///
/// `configure_publish_upstream_if_missing` writes the branch config so VS Code
/// stops showing "Publish Branch" immediately. Once the branch exists on the
/// primary remote, this fetches that remote-tracking ref and points the local
/// upstream to it so `git status --branch` is clean rather than "gone".
///
/// We skip the refresh when the configured publish upstream is `origin` and
/// the repo also has SSH mirrors (the legacy pattern seen in `dracon-platform`):
/// fetching from an HTTPS `origin` every daemon cycle is slow and unreliable,
/// while the operator has already configured SSH mirror pushes for the actual
/// sync. The publish upstream config itself is still useful (VS Code stops
/// prompting "Publish Branch"), but pointing `@{u}` at an SSH mirror's ref
/// adds no value when the operator chose `origin` as publish.
pub(crate) async fn refresh_publish_upstream(repo: &Path, policy: &SyncPolicy) -> Result<bool> {
    if !has_tracking_upstream(repo) {
        return Ok(false);
    }
    let Some(branch) = current_branch(repo) else {
        return Ok(false);
    };
    if !is_safe_branch_name(&branch) {
        return Ok(false);
    }
    let remote = configured_branch_remote(repo, &branch)
        .or_else(|| primary_publish_remote(repo, policy))
        .unwrap_or_default();
    if remote.is_empty() {
        return Ok(false);
    }
    if remote == "origin" && has_ssh_mirrors(repo) {
        return Ok(false);
    }
    // Pruning compares source refs against advertised full ref names.
    // A short source (`main`) can make Git prune the destination it just
    // fetched; use the fully qualified source to preserve origin/main.
    let refspec = format!("refs/heads/{branch}:refs/remotes/{remote}/{branch}");
    let fetch = run_git_with_timeout(
        repo,
        &["fetch", "--prune", &remote, &refspec],
        30,
        &format!("fetch-publish-upstream-{remote}"),
    )
    .await;
    if let Err(e) = fetch {
        if debug_enabled() {
            eprintln!(
                "🐛 {} could not fetch publish upstream {remote}/{branch}: {}",
                repo.display(),
                e
            );
        }
        return Ok(false);
    }
    crate::git::set_upstream_to_remote_branch(repo, &remote, &branch)?;
    Ok(true)
}

fn has_ssh_mirrors(repo: &Path) -> bool {
    crate::git::multi_remote::list_remotes(repo)
        .iter()
        .any(|name| name == "github" || name == "gitlab" || name == "codeberg")
}

fn configured_branch_remote(repo: &Path, branch: &str) -> Option<String> {
    if !is_safe_branch_name(branch) {
        return None;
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
        })?;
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
        })?;
    let remote_branch = merge.strip_prefix("refs/heads/")?;
    if is_safe_branch_name(remote_branch) {
        Some(remote)
    } else {
        None
    }
}

fn stage_cooldown_remaining(
    stage_cooldowns: &mut HashMap<PathBuf, Instant>,
    repo: &Path,
    now: Instant,
) -> Option<Duration> {
    let until = stage_cooldowns.get(repo).copied()?;
    if now >= until {
        stage_cooldowns.remove(repo);
        return None;
    }
    Some(until.duration_since(now))
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(crate) struct StuckRepoEntry {
    path: PathBuf,
    pub(crate) stuck_since: u64,
    /// Number of consecutive push failures. Reset to 0 on
    /// successful push. Used to detect when the retry budget
    /// is exhausted and the daemon should stop auto-pushing
    /// (the operator can then intervene via `dracon-sync repair concerns`).
    /// Defaults to 0 for entries written before this field
    /// was added.
    #[serde(default)]
    pub(crate) consecutive_failures: u32,
    /// Last error message from the failed `git push`. Surfaced
    /// in the `repos` HINT column so the operator can see
    /// WHY the push is stuck (auth, non-FF, network, etc.)
    /// without grepping the daemon log.
    #[serde(default)]
    pub(crate) last_error: String,
    /// Epoch seconds of the last push failure.
    #[serde(default)]
    pub(crate) last_error_at: u64,
    /// ADDED 2026-07-21 (v0.112.31, audit H5/F1.2): epoch seconds of
    /// the last retry ATTEMPT. The pre-fix retry path deleted the
    /// ledger entry before dispatching, so a failed retry re-created
    /// it with `consecutive_failures = 1` — the budget reset every
    /// 5-minute cycle and `push_max_retries` could never engage.
    /// Now the entry persists and this field throttles attempts.
    #[serde(default)]
    pub(crate) last_retry_at: u64,
    /// Exact attempted commit for the last failure, if it can be attributed
    /// to one commit. Never infer this from HEAD after an upload.
    ///
    /// ADDED 2026-11-01: the retry budget counts consecutive failures for ONE
    /// revision. Live incident: browser-extensions-shared exhausted its budget
    /// on commit `2cf8c70e`, which declared bun workspaces whose directories
    /// were not yet committed — `bun install` refused with "Workspace not
    /// found". The daemon then committed 36 more commits, every one of which
    /// made the snapshot installable again, but the repo stayed paused forever
    /// because the ledger could not tell that the failing revision was gone.
    /// Auto-push only resumed after a manual `repair stuck-unstuck`.
    #[serde(default)]
    pub(crate) failed_tip: Option<String>,
    /// The destination queue controls retry eligibility for this observation.
    #[serde(default)]
    pub(crate) destination_managed: bool,
}

/// ADDED 2026-08-09 (v0.113.50, pi-goal-loop-audit divergence
/// incident): per-remote push failure tracking — consecutive failure
/// count plus the most recent raw error message. Replaces the
/// pre-fix `HashMap<String, usize>` counts so the Mirror Degraded
/// alert and the stuck-ledger hint can name the CAUSE (history
/// divergence vs transport vs policy) instead of the misleading
/// "mirror may be unreachable".
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RemoteFailInfo {
    /// Consecutive failures for this remote (reset on success).
    pub(crate) consecutive: usize,
    /// Most recent raw `git push` error text for this remote.
    pub(crate) last_error: String,
    /// Unix seconds of the last real push ATTEMPT (success or failure).
    /// ADDED 2026-09-18 (v0.113.69, per-remote pause scope): a skipped
    /// remote must not refresh this, or the re-probe below never fires.
    /// 0 = never attempted (synthetic guard entries) → always due.
    pub(crate) last_attempt_unix: u64,
}

/// Per-remote pause scope (ADDED 2026-09-18, v0.113.69): a remote with
/// ≥3 consecutive failures is skipped for 15 min, then re-probed. Sick
/// remotes back off independently while healthy mirrors push every cycle.
/// Never-attempted entries (last_attempt_unix = 0) are always due.
/// Pure helper for test.
const MIRROR_PAUSE_CONSECUTIVE: usize = 3;
pub(crate) const MIRROR_PAUSE_REPROBE_SECS: u64 = 900;

/// v0.113.73 forge-degraded: while the remote's host is under a
/// declared forge incident, the re-probe stretches 15 min -> 60 min
/// (`FORGE_INCIDENT_REPROBE_SECS`). A down forge must not be
/// re-hammered on the normal cadence by every repo; recovery
/// fail-opens (incident cleared -> normal window -> re-probe due).
pub(crate) fn mirror_push_paused_impl(
    fail: &RemoteFailInfo,
    now_unix: u64,
    incident: bool,
) -> bool {
    let window = if incident {
        crate::forge::FORGE_INCIDENT_REPROBE_SECS
    } else {
        MIRROR_PAUSE_REPROBE_SECS
    };
    fail.consecutive >= MIRROR_PAUSE_CONSECUTIVE
        && fail.last_attempt_unix != 0
        && now_unix.saturating_sub(fail.last_attempt_unix) < window
}

/// v0.113.69 commit-only steady-state throttle (pure, for test): skip
/// the dispatch only when the repo is commit-only AND clean. Dirty
/// commit-only repos must always dispatch (commits flow); non-
/// commit-only repos are unaffected (normal + Retry paths).
pub(crate) fn commit_only_idle_skip(commit_only: bool, is_clean: bool) -> bool {
    commit_only && is_clean
}

/// ADDED 2026-07-22 (v0.112.37): whether an `Option<Instant>`
/// "since" timestamp has been set AND at least `threshold` has
/// elapsed since it was set. Extracted so the sustained-state
/// notification thresholds (ahead/behind/blocked/unowned) are
/// unit-testable without spinning the daemon loop.
pub(crate) fn sustained_threshold_met(
    since: Option<Instant>,
    now: Instant,
    threshold: Duration,
) -> bool {
    match since {
        Some(t) => now.duration_since(t) >= threshold,
        None => false,
    }
}

/// ADDED 2026-11-06 (sync-stall fix): the floor for the "Stuck Ahead
/// (Unpushed)" alert, independent of the repo's publication budget.
pub(crate) const STUCK_AHEAD_FLOOR_SECS: u64 = 600;

/// ADDED 2026-11-06 (sync-stall fix): grace added on top of the daemon's own
/// publication budget, so a round that finishes exactly at its deadline is
/// not reported as stuck.
pub(crate) const STUCK_AHEAD_GRACE_SECS: u64 = 120;

/// ADDED 2026-11-06 (sync-stall fix): how long a repo may stay ahead of its
/// remotes before the daemon calls it stuck.
///
/// The daemon sizes every publication by the queue depth:
/// [`crate::sync::scale_push_timeout`] gives a repo 13 commits ahead 1800 s
/// at the live 900 s base, and 28 ahead 3600 s. The "Stuck Ahead" alert used
/// to fire on a FLAT 600 s of "queue non-empty", so a round the daemon had
/// explicitly permitted to run for half an hour was reported as "push may be
/// failing" after ten minutes.
///
/// That mismatch is what dragged the coding agents into a babysitting loop:
/// the alert said the push might be failing, the queue was visibly non-empty,
/// and the agents began verifying the push by hand — polling `git ls-remote`
/// and spawning duplicate test runs — while the daemon was publishing
/// normally.
///
/// The threshold is therefore the daemon's own budget for this queue depth,
/// plus a grace margin for the dispatch cycle around it. A genuinely broken
/// push still alerts: its budget expires, the attempt fails, and the
/// stuck-push ledger (`🛑 push-stuck`) takes over with the real cause.
pub(crate) fn stuck_ahead_threshold(base_secs: u64, ahead: u64) -> Duration {
    let permitted = crate::sync::scale_push_timeout(base_secs, ahead);
    Duration::from_secs(
        STUCK_AHEAD_FLOOR_SECS
            .max(permitted)
            .saturating_add(STUCK_AHEAD_GRACE_SECS),
    )
}

/// ADDED 2026-07-21 (v0.112.31, audit H1/F0.2): how long an
/// `Unowned`/`Unknown` verdict is cached before re-detection.
/// 10 minutes balances remediation responsiveness against the
/// cost of re-detection (4 git subprocess calls per unowned repo).
const OWNERSHIP_REDETECT_TTL: Duration = Duration::from_secs(600);

/// ADDED 2026-07-21 (v0.112.31, audit H1/F0.2): pure predicate —
/// should the cached ownership verdict be (re)computed? True when
/// never classified, or when the cached verdict is a NEGATIVE
/// classification (Unowned/Unknown) older than the TTL. Owned
/// verdicts are NOT handled here — they revalidate via
/// `ownership_owned_needs_revalidate` (R3-L14, two-strike flip).
/// Extracted for unit testing.
pub(crate) fn ownership_needs_redetect(
    ownership: &Option<crate::ownership::OwnershipReport>,
    detected_at: Option<Instant>,
    now: Instant,
    ttl: Duration,
) -> bool {
    match ownership {
        None => true,
        Some(crate::ownership::OwnershipReport::Owned { .. }) => false,
        Some(crate::ownership::OwnershipReport::Unowned { .. })
        | Some(crate::ownership::OwnershipReport::Unknown { .. }) => match detected_at {
            None => true,
            Some(t) => now.duration_since(t) >= ttl,
        },
    }
}

/// ADDED 2026-10-03 (audit R3-L14): should a cached OWNED verdict be
/// revalidated? True only when the verdict is Owned AND older than
/// the TTL. The dispatch gate runs detection again on the push path
/// (before every cycle's sync): a confirmed Owned refreshes the
/// timestamp, while a flipped verdict accrues a strike (see the
/// dispatch site) instead of flipping on one transient git error.
pub(crate) fn ownership_owned_needs_revalidate(
    ownership: &Option<crate::ownership::OwnershipReport>,
    detected_at: Option<Instant>,
    now: Instant,
    ttl: Duration,
) -> bool {
    match ownership {
        Some(crate::ownership::OwnershipReport::Owned { .. }) => match detected_at {
            None => true,
            Some(t) => now.duration_since(t) >= ttl,
        },
        _ => false,
    }
}

/// ADDED 2026-07-21 (v0.112.31, audit H5/F1.2): what the daemon loop
/// should do with a repo that has a stuck-push ledger entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StuckDecision {
    /// Inside the backoff window since the last failure/attempt — skip.
    Backoff,
    /// Allow this cycle through (a retry attempt). The caller MUST
    /// stamp `last_retry_at` so a non-push failure doesn't spin
    /// every cycle.
    Retry,
    /// `consecutive_failures >= push_max_retries` — stop auto-pushing
    /// until the cause is repaired and its targeted retry budget is reset
    /// (`dracon-sync repair stuck-unstuck <repo>`).
    /// This is the enforcement the pre-fix code never had
    /// (`push_max_retries` was report-display-only).
    Exhausted,
}

/// ADDED 2026-09-20 (v0.113.83): Stuck Ahead must not re-page a repo
/// whose push is already Exhausted-paused — the Push Stuck page (with
/// the repair command) is already in the tray; re-paging every 30 min
/// while the pause the daemon itself imposed holds is pure noise.
/// Under-budget retries keep the early warning (returns false).
pub(crate) fn stuck_ahead_covered_by_pause(consecutive_failures: u32, max_retries: u32) -> bool {
    push_failure_is_persistent(consecutive_failures, max_retries)
}

/// A failed attempt on a different (or unverified) revision is history,
/// not evidence that the current ahead tip has failed to publish.
pub(crate) fn current_publication_failure(info: &StuckRepoEntry, tip: Option<&str>) -> bool {
    info.last_error_at > 0 && tip.is_some() && info.failed_tip.as_deref() == tip
}

/// ADDED 2026-09-20 (v0.113.83): resolve a `repair stuck-unstuck`
/// argument that may be a bare repo name (what the daemon's own 🛑
/// message suggests) instead of the full path the ledger is keyed by.
/// Exact path hits pass through; otherwise match ledger keys by
/// file_name. Unique match resolves; ambiguous lists candidates;
/// no match passes through unchanged (preserves the "not in stuck
/// repos" behavior for genuinely unknown input).
pub(crate) fn resolve_stuck_repo_arg(
    keys: &[PathBuf],
    raw: &Path,
) -> Result<PathBuf, Vec<PathBuf>> {
    if keys.iter().any(|k| k == raw) {
        return Ok(raw.to_path_buf());
    }
    let wanted = raw.to_string_lossy();
    let matches: Vec<PathBuf> = keys
        .iter()
        .filter(|k| {
            k.file_name()
                .map(|f| f.to_string_lossy() == wanted)
                .unwrap_or(false)
        })
        .cloned()
        .collect();
    match matches.len() {
        1 => Ok(matches.into_iter().next().expect("len == 1")),
        0 => Ok(raw.to_path_buf()),
        _ => Err(matches),
    }
}

/// Whether a push failure has persisted long enough to warrant a
/// user-facing failure notification. A failed attempt is intentionally not
/// enough: transient forge/network errors are expected to recover through
/// the retry path. `max_retries = 0` means "never give up" and therefore
/// has no budget-exhaustion notification boundary.
pub(crate) fn push_failure_is_persistent(consecutive_failures: u32, max_retries: u32) -> bool {
    max_retries > 0 && consecutive_failures >= max_retries
}

/// ADDED 2026-07-21 (v0.112.31, audit H5/F1.2): pure decision —
/// extracted so the stuck-push state machine is unit-testable without
/// spinning up the daemon loop.
/// True when the failures recorded in `info` belong to a revision that is no
/// longer the repo's tip, so they say nothing about the current push.
///
/// A missing recorded tip (legacy entries, or a repo whose HEAD cannot be
/// read) is NOT treated as superseded: the budget stays in force.
pub(crate) fn stuck_tip_is_superseded(info: &StuckRepoEntry, current_tip: Option<&str>) -> bool {
    match (info.failed_tip.as_deref(), current_tip) {
        (Some(failed), Some(current)) => failed != current,
        _ => false,
    }
}

pub(crate) fn stuck_decision(
    info: &StuckRepoEntry,
    now_secs: u64,
    max_retries: u32,
    backoff_secs: u64,
    current_tip: Option<&str>,
) -> StuckDecision {
    // A new tip is a new attempt series: an exhausted budget earned on a
    // superseded revision must not pause publication of a different one.
    if push_failure_is_persistent(info.consecutive_failures, max_retries)
        && !stuck_tip_is_superseded(info, current_tip)
    {
        return StuckDecision::Exhausted;
    }
    if push_failure_is_persistent(info.consecutive_failures, max_retries) {
        // Superseded: retry immediately rather than waiting out a backoff
        // earned by a revision that no longer exists.
        return StuckDecision::Retry;
    }
    let last_activity = info
        .last_retry_at
        .max(info.last_error_at)
        .max(info.stuck_since);
    if now_secs.saturating_sub(last_activity) < backoff_secs {
        StuckDecision::Backoff
    } else {
        StuckDecision::Retry
    }
}

/// Default policy value: number of consecutive push failures
/// before the daemon stops auto-pushing and surfaces a
/// `🛑 push-stuck` state in the ACTIVITY column. The operator
/// can override via `push_max_retries` in the policy.
// NOTE: removed 2026-07-11 (audit AUDIT-3-UTILITIES-2026-07-10.md
// CONCERN #6). The canonical `default_push_max_retries` lives in
// `policy.rs` (used by `#[serde(default = "...")]` on
// `SyncPolicy::push_max_retries`). The duplicate here was dead code.
#[cfg(test)]
mod tests {
    /// A frozen daemon announces the freeze once, again on a changed reason,
    /// and otherwise only every `PAUSED_LOG_INTERVAL` — not on every ~1s wake.
    #[test]
    fn paused_log_is_throttled_but_not_silenced() {
        let t0 = Instant::now();
        assert!(super::paused_log_due(None, "marker a", t0));
        let seen = ("marker a".to_owned(), t0);
        assert!(!super::paused_log_due(
            Some(&seen),
            "marker a",
            t0 + Duration::from_secs(1)
        ));
        assert!(!super::paused_log_due(
            Some(&seen),
            "marker a",
            t0 + Duration::from_secs(299)
        ));
        assert!(super::paused_log_due(
            Some(&seen),
            "marker a",
            t0 + super::PAUSED_LOG_INTERVAL
        ));
        assert!(super::paused_log_due(
            Some(&seen),
            "marker b",
            t0 + Duration::from_secs(1)
        ));
    }

    /// Shutdown must finish promptly once the owned workers have stopped.
    /// Regression: counting the detached registry AND the worker map as
    /// "outstanding" double-counted the same tasks, so a stopped fleet always
    /// reported a task that "did not join" and burned the whole budget.
    #[tokio::test]
    async fn shutdown_drain_settles_when_owned_workers_have_stopped() {
        let mut workers: HashMap<PathBuf, tokio::task::AbortHandle> = HashMap::new();
        let mut joins: FuturesUnordered<SyncTrioJoin> = FuturesUnordered::new();
        let mut in_flight: HashSet<PathBuf> = HashSet::new();
        let mut detached_since: HashMap<PathBuf, Instant> = HashMap::new();
        for name in ["a", "b"] {
            let repo = PathBuf::from(name);
            in_flight.insert(repo.clone());
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            drop(tx); // worker already finished
            let handle = tokio::spawn(async move {
                let _ = rx.await;
                (HashMap::new(), Ok(SyncOutcome::NothingToDo))
            });
            workers.insert(repo.clone(), handle.abort_handle());
            joins.push(tagged_sync_join(repo, handle));
        }
        let started = Instant::now();
        let unjoined = drain_owned_workers(
            &mut workers,
            &mut joins,
            &mut in_flight,
            &mut detached_since,
            Instant::now() + Duration::from_secs(10),
        )
        .await;
        assert_eq!(unjoined, 0, "a stopped fleet must report a clean drain");
        assert!(workers.is_empty(), "joined workers must be released");
        assert!(
            in_flight.is_empty(),
            "ownership must be released after join"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "clean shutdown must not wait out the whole budget"
        );
    }

    /// A worker whose join future is gone can never report again; the drain
    /// must stop immediately instead of sleeping out the deadline.
    #[tokio::test]
    async fn shutdown_drain_does_not_burn_the_budget_without_join_results() {
        let mut workers: HashMap<PathBuf, tokio::task::AbortHandle> = HashMap::new();
        let mut joins: FuturesUnordered<SyncTrioJoin> = FuturesUnordered::new();
        let mut in_flight: HashSet<PathBuf> = HashSet::new();
        let mut detached_since: HashMap<PathBuf, Instant> = HashMap::new();
        let handle = tokio::spawn(async { std::future::pending::<()>().await });
        workers.insert(PathBuf::from("wedged"), handle.abort_handle());
        let started = Instant::now();
        let unjoined = drain_owned_workers(
            &mut workers,
            &mut joins,
            &mut in_flight,
            &mut detached_since,
            Instant::now() + Duration::from_secs(30),
        )
        .await;
        assert_eq!(
            unjoined, 1,
            "an unjoinable worker is reported, not swallowed"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "no pending join result means there is nothing to wait for"
        );
        handle.abort();
    }

    use super::*;
    use crate::policy::{AuthType, RemoteConfig};

    #[test]
    fn classification_cooldown_waits_then_releases_repo() {
        let now = Instant::now();
        let until = now + Duration::from_secs(300);
        assert!(classification_cooldown_elapsed(None, now));
        assert!(!classification_cooldown_elapsed(Some(&until), now));
        assert!(!classification_cooldown_elapsed(
            Some(&until),
            until - Duration::from_nanos(1)
        ));
        assert!(classification_cooldown_elapsed(Some(&until), until));
        assert!(classification_cooldown_elapsed(
            Some(&until),
            until + Duration::from_secs(1)
        ));
    }

    #[tokio::test]
    async fn classifier_completed_during_scan_is_available_at_repo_boundary() {
        let repo = PathBuf::from("ready-during-scan");
        let slow_repo = PathBuf::from("still-classifying");
        let mut jobs = FuturesUnordered::new();
        let mut pending = HashSet::from([repo.clone(), slow_repo.clone()]);
        let mut results = HashMap::new();
        let (release, wait) = tokio::sync::oneshot::channel::<()>();
        let (finished, finish_wait) = tokio::sync::oneshot::channel();
        let path = repo.clone();
        jobs.push(tokio::spawn(async move {
            wait.await.unwrap();
            finished.send(()).unwrap();
            (path, Ok(Vec::new()))
        }));
        let slow = tokio::spawn(async move {
            futures::future::pending::<()>().await;
            (slow_repo, Ok(Vec::new()))
        });
        let slow_abort = slow.abort_handle();
        jobs.push(slow);
        // At pulse start neither result exists.
        let mut pending_since = HashMap::new();
        pending_since.insert(repo.clone(), (Instant::now(), Duration::from_secs(30)));
        collect_ready_classifications(
            &mut jobs,
            &mut pending,
            &mut HashMap::new(),
            &mut pending_since,
            &mut results,
            &mut HashMap::new(),
        );
        assert!(results.is_empty());
        release.send(()).unwrap();
        finish_wait.await.unwrap();
        tokio::task::yield_now().await;
        // The per-repo boundary sees the result without waiting for the slow
        // classifier or a timer/next pulse, and retains empty success results.
        collect_ready_classifications(
            &mut jobs,
            &mut pending,
            &mut HashMap::new(),
            &mut pending_since,
            &mut results,
            &mut HashMap::new(),
        );
        assert!(results.get(&repo).unwrap().0.as_ref().unwrap().is_empty());
        assert!(!pending.contains(&repo));
        // v0.113.65: collection also releases the watchdog timestamp.
        assert!(!pending_since.contains_key(&repo));
        assert_eq!(pending.len(), 1);
        assert_eq!(jobs.len(), 1);
        slow_abort.abort();
        assert!(jobs.next().await.unwrap().unwrap_err().is_cancelled());
    }

    #[test]
    fn needs_classification_dirty_repo_with_ahead_override_classifies() {
        // The live wedge: status dirty + mirror-ahead override (ahead=3).
        // Classification must run or the dispatch gate starves forever.
        assert!(needs_classification(false, 3, 0, true, true, false));
        assert!(needs_classification(false, 0, 2, true, true, false));
        assert!(needs_classification(false, 0, 0, true, true, false));
        // Clean + synced + healthy remotes: fast path, no classification.
        assert!(!needs_classification(true, 0, 0, true, true, false));
        // Clean but remote issues: keep the dirty-entries check.
        assert!(needs_classification(true, 0, 0, false, true, false));
        assert!(needs_classification(true, 0, 0, true, false, false));
        // Clean divergence reaches the same result-gated dispatch path.
        assert!(needs_classification(true, 2, 0, true, true, false));
        assert!(needs_classification(true, 3, 0, true, true, false));
        assert!(needs_classification(true, 0, 2, true, true, false));
    }

    #[test]
    fn quiet_evidence_uses_change_time_not_discovery_time() {
        let epoch = Instant::now();
        let wall = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let mut evidence = QuietEvidence::default();
        let snapshot = vec![(
            PathBuf::from("c.txt"),
            Some(wall + Duration::from_millis(1200)),
        )];
        let anchor = evidence.observe(
            snapshot.clone(),
            wall + Duration::from_millis(2155),
            epoch + Duration::from_millis(2155),
            epoch,
        );
        assert_eq!(anchor, epoch + Duration::from_millis(1200));
        assert!(!dispatch_due(
            epoch + Duration::from_millis(3199),
            anchor,
            None,
            Duration::from_secs(2)
        ));
        assert!(dispatch_due(
            epoch + Duration::from_millis(3200),
            anchor,
            None,
            Duration::from_secs(2)
        ));
        assert_eq!(
            evidence.observe(
                snapshot,
                wall + Duration::from_secs(4),
                epoch + Duration::from_secs(4),
                epoch
            ),
            anchor
        );
    }

    #[test]
    fn quiet_evidence_future_missing_and_prestart_are_bounded() {
        let epoch = Instant::now();
        let wall = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        for stamp in [None, Some(wall + Duration::from_secs(3600))] {
            let mut evidence = QuietEvidence::default();
            let snapshot = vec![(PathBuf::from("file"), stamp)];
            let anchor = evidence.observe(snapshot.clone(), wall, epoch, epoch);
            assert_eq!(anchor, epoch);
            let later = evidence.observe(
                snapshot,
                wall + Duration::from_secs(3),
                epoch + Duration::from_secs(3),
                epoch,
            );
            assert_eq!(
                later, anchor,
                "future/unknown evidence must not reset every pulse"
            );
            assert!(dispatch_due(
                epoch + Duration::from_secs(3),
                later,
                None,
                Duration::from_secs(2)
            ));
        }
        let mut evidence = QuietEvidence::default();
        assert_eq!(
            evidence.observe(
                vec![(PathBuf::from("old"), Some(wall - Duration::from_secs(60)))],
                wall,
                epoch,
                epoch
            ),
            epoch
        );
    }

    #[test]
    fn quiet_evidence_repeated_edits_keep_maximum_dirty_age() {
        let epoch = Instant::now();
        let wall = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let mut evidence = QuietEvidence::default();
        for second in 0..=5 {
            let now = epoch + Duration::from_secs(second);
            let stamp = wall + Duration::from_secs(second);
            let anchor = evidence.observe(
                vec![(PathBuf::from("same-file"), Some(stamp))],
                stamp,
                now,
                epoch,
            );
            assert_eq!(anchor, now);
            assert_eq!(
                dispatch_due(now, anchor, Some(epoch), Duration::from_secs(2)),
                second == 5
            );
        }
    }

    #[tokio::test]
    async fn pending_result_collection_does_not_block_next_repo() {
        let (release, blocked) = tokio::sync::oneshot::channel::<()>();
        let mut tasks = FuturesUnordered::new();
        tasks.push(tokio::spawn(async move {
            blocked.await.unwrap();
            7
        }));
        let result =
            tokio::time::timeout(Duration::from_millis(100), next_ready_result(&mut tasks))
                .await
                .expect("pending push must not block the next scheduler pulse");
        assert!(result.is_none());
        assert_eq!(tasks.len(), 1, "retain pending ownership; no redispatch");
        release.send(()).unwrap();
        assert_eq!(tasks.next().await.unwrap().unwrap(), 7);
        assert!(tasks.is_empty());
    }

    #[test]
    fn pulse_accounts_for_scan_work_and_overruns() {
        let pulse = Duration::from_secs(1);
        assert_eq!(
            remaining_pulse(pulse, Duration::from_millis(350)),
            Duration::from_millis(650)
        );
        assert_eq!(remaining_pulse(pulse, pulse), Duration::ZERO);
        assert_eq!(
            remaining_pulse(pulse, Duration::from_secs(120)),
            Duration::ZERO
        );
    }

    #[test]
    fn eligibility_uses_dispatch_clock_and_bounds_continuous_work() {
        let start = Instant::now();
        let quiet = Duration::from_secs(2);
        assert!(!dispatch_due(
            start + Duration::from_millis(1999),
            start,
            Some(start),
            quiet
        ));
        assert!(dispatch_due(start + quiet, start, Some(start), quiet));
        let now = start + Duration::from_secs(5);
        assert!(dispatch_due(now, now, Some(start), quiet));
        assert!(!dispatch_due(start, now, Some(now), quiet));
    }

    #[test]
    fn pending_classification_preserves_status_transition_clock() {
        let repo = PathBuf::from("isolated-repo");
        let mut activity = HashMap::new();
        let start = Instant::now();
        let fingerprint = "main:1:0:0:0:1".to_owned();
        book_provisional_activity(&mut activity, &repo, fingerprint.clone(), true, start);
        book_provisional_activity(
            &mut activity,
            &repo,
            fingerprint.clone(),
            true,
            start + Duration::from_secs(1),
        );
        let entry = &activity[&repo];
        assert_eq!(entry.fingerprint, fingerprint);
        assert_eq!(entry.changed_at, start);
        assert_eq!(entry.dirty_since, Some(start));
        assert!(dispatch_due(
            start + Duration::from_secs(2),
            entry.changed_at,
            entry.dirty_since,
            Duration::from_secs(2),
        ));
        // A new status transition resets quiet time, not the starvation clock.
        let later = start + Duration::from_secs(2);
        book_provisional_activity(
            &mut activity,
            &repo,
            "main:1:0:0:0:2".to_owned(),
            true,
            later,
        );
        assert_eq!(activity[&repo].changed_at, later);
        assert_eq!(activity[&repo].dirty_since, Some(start));
    }

    #[test]
    fn ready_restart_work_precedes_unknown_inspection_with_fixed_pulse_budget() {
        // Restart: r3's classifier finished last cycle, but its provisional
        // STATUS anchor (1.2s) is newer than filesystem quiet evidence (0s).
        // At the 2s pulse it is not yet in `due`. Discovery-order inspection
        // of two unknown peers costs 600ms each; that must not delay r3.
        // Logical times test the production ordering helper, not OS latency.
        let epoch = Instant::now();
        let quiet = Duration::from_secs(2);
        assert!(!dispatch_due(
            epoch + quiet,
            epoch + Duration::from_millis(1200),
            Some(epoch + Duration::from_millis(1200)),
            quiet
        ));
        let mut repos = vec![("r1", false), ("r2", false), ("r3", true)];
        repos.sort_by_key(|(_, ready)| scan_priority(false, *ready, false));
        let mut elapsed = quiet;
        let mut dispatched = None;
        let mut owners = HashSet::new();
        for (name, ready) in repos {
            if ready {
                // Ready filesystem evidence resolves the true quiet anchor.
                assert!(dispatch_due(epoch + elapsed, epoch, Some(epoch), quiet));
                assert!(reserve_sync(&mut owners, Path::new(name)));
                dispatched = Some(elapsed);
                assert!(!reserve_sync(&mut owners, Path::new(name)));
            } else {
                elapsed += Duration::from_millis(600);
            }
        }
        assert!(
            dispatched.unwrap() - quiet <= Duration::from_secs(1),
            "ready work paid serial peer inspection: {dispatched:?}"
        );
        assert!(scan_priority(true, false, false) < scan_priority(false, true, false));
    }

    #[test]
    fn pre_start_dirty_activity_reaches_exact_quiet_boundary_once() {
        // Logical clock only: no sleeps or wall-clock timing tolerances.
        // This covers activity/eligibility/ownership helpers, not worker
        // execution time or the full daemon's scan-loop ordering.
        let repo = PathBuf::from("pre-start-b2");
        let start = Instant::now();
        let quiet = Duration::from_secs(2);
        let mut activity = HashMap::new();
        let mut owners = HashSet::new();
        let fingerprint = "main:1:0:0:0:1".to_owned();
        let mut dispatches = Vec::new();
        for millis in [0, 1000, 1999, 2000, 3000] {
            let now = start + Duration::from_millis(millis);
            book_provisional_activity(&mut activity, &repo, fingerprint.clone(), true, now);
            let entry = &activity[&repo];
            let classification_ready = millis >= 1000;
            if classification_ready
                && dispatch_due(now, entry.changed_at, entry.dirty_since, quiet)
                && reserve_sync(&mut owners, &repo)
            {
                dispatches.push(millis);
            }
            assert_eq!(entry.changed_at, start, "ready result must not reset quiet");
        }
        assert_eq!(dispatches, vec![2000]);
    }

    #[tokio::test]
    async fn stalled_worker_retains_exclusive_dispatch_ownership_across_cycles() {
        let repo = PathBuf::from("isolated-repo");
        let mut owners = HashSet::new();
        let (release, blocked) = tokio::sync::oneshot::channel::<()>();
        let mut tasks = FuturesUnordered::new();
        assert!(reserve_sync(&mut owners, &repo));
        tasks.push(tokio::spawn(async move { blocked.await.unwrap() }));
        // Simulate successive collector/dispatch cycles while a push stalls.
        for _ in 0..4 {
            assert!(next_ready_result(&mut tasks).await.is_none());
            assert!(!reserve_sync(&mut owners, &repo), "duplicate dispatch");
            assert_eq!(tasks.len(), 1);
        }
        release.send(()).unwrap();
        tasks.next().await.unwrap().unwrap();
        owners.remove(&repo); // only an observed completion releases ownership
        assert!(reserve_sync(&mut owners, &repo));
    }

    #[tokio::test]
    async fn wedge_cancellation_waits_for_worker_teardown_before_redispatch() {
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };
        struct Cleanup(Arc<AtomicBool>);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let repo = PathBuf::from("isolated-wedged-repo");
        let mut owners = HashSet::new();
        assert!(reserve_sync(&mut owners, &repo));
        let cleaned = Arc::new(AtomicBool::new(false));
        let worker_cleaned = cleaned.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let worker = tokio::spawn(async move {
            let _cleanup = Cleanup(worker_cleaned);
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        let workers = HashMap::from([(repo.clone(), worker.abort_handle())]);
        ready.await.unwrap();
        let wrapper = tokio::spawn(worker);
        request_worker_cancellation(&workers, &repo);
        assert!(
            !reserve_sync(&mut owners, &repo),
            "abort request must not release ownership"
        );
        let result = tokio::time::timeout(Duration::from_secs(1), wrapper)
            .await
            .unwrap()
            .unwrap();
        assert!(result.unwrap_err().is_cancelled());
        assert!(
            cleaned.load(Ordering::SeqCst),
            "worker cleanup precedes joined result"
        );
        owners.remove(&repo);
        assert!(reserve_sync(&mut owners, &repo));
    }

    #[tokio::test]
    async fn refresh_publish_preserves_successfully_pushed_tracking_ref() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = init_publish_upstream_repo(&tmp);
        let remote = tmp.path().join("remote.git");
        let run = |args: &[&str]| {
            let output = crate::git::git_cmd()
                .args(args)
                .current_dir(&repo)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        // Only a local remote: the refresh must actually run, not skip due
        // to the fixture helper's named SSH mirror.
        run(&["remote", "remove", "github"]);
        run(&["init", "--bare", remote.to_str().unwrap()]);
        run(&["remote", "add", "origin", remote.to_str().unwrap()]);
        run(&["push", "--no-verify", "-u", "origin", "main"]);
        assert!(!crate::git::upstream_tracking_ref_missing(&repo));
        let policy: SyncPolicy = toml::from_str("remotes = []").unwrap();
        let refreshed = refresh_publish_upstream(&repo, &policy).await;
        assert!(refreshed.is_ok(), "refresh failed: {refreshed:?}");
        assert!(
            !crate::git::upstream_tracking_ref_missing(&repo),
            "refresh removed a pushed tracking ref"
        );
        let status = GitService::new(&repo).unwrap().get_status().await.unwrap();
        assert_eq!(status.ahead, 0);
        assert_eq!(status.behind, 0);
    }

    fn git_config_value(repo: &Path, key: &str) -> String {
        String::from_utf8_lossy(
            &crate::git::git_cmd()
                .args(["config", "--get", key])
                .current_dir(repo)
                .output()
                .expect("git config")
                .stdout,
        )
        .trim()
        .to_string()
    }

    /// Create a small Git wrapper that delegates normally but simulates a
    /// nonzero `git config <key>` exit. This exercises the command's exit
    /// status rather than only its ability to spawn.
    fn fake_git_failing_config(tmp: &tempfile::TempDir, key: &str) -> PathBuf {
        fn shell_quote(value: &str) -> String {
            format!("'{}'", value.replace('\'', "'\\''"))
        }

        let fake_git = tmp.path().join("fake-git");
        let real_git = shell_quote(&crate::policy::git_binary().to_string_lossy());
        let script = format!(
            "#!/bin/sh\nif [ \"$1\" = \"config\" ] && [ \"$2\" = \"{key}\" ]; then\n    echo 'simulated git config failure' >&2\n    exit 42\nfi\nexec {real_git} \"$@\"\n"
        );
        std::fs::write(&fake_git, script).expect("write fake git");
        std::fs::set_permissions(
            &fake_git,
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .expect("chmod fake git");
        fake_git
    }

    fn init_publish_upstream_repo(tmp: &tempfile::TempDir) -> PathBuf {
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
        repo
    }

    #[tokio::test]
    async fn scheduler_refreshes_cold_entries_without_changing_staged_content() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = init_publish_upstream_repo(&tmp);
        let git = |args: &[&str]| {
            let out = crate::git::git_cmd()
                .args(args)
                .current_dir(&repo)
                .output()
                .unwrap();
            assert!(out.status.success());
            out.stdout
        };
        std::fs::write(repo.join("staged"), "intent").unwrap();
        git(&["add", "staged"]);
        let tree = git(&["write-tree"]);
        git(&["read-tree", "--empty"]);
        git(&["read-tree", std::str::from_utf8(&tree).unwrap().trim()]);
        let identities = git(&["ls-files", "--stage"]);
        let cold = git(&["diff-files", "--name-only"]);
        assert!(!cold.is_empty());
        inspect_worktree_status(&repo, &BTreeSet::new())
            .await
            .unwrap();
        assert_eq!(git(&["diff-files", "--name-only"]), cold);
        inspect_status_snapshot(&repo, &BTreeSet::new(), Some(Duration::from_secs(10)))
            .await
            .unwrap();
        assert!(git(&["diff-files", "--name-only"]).is_empty());
        assert_eq!(git(&["ls-files", "--stage"]), identities);
    }

    #[tokio::test]
    async fn scheduler_reuses_status_entries_for_unstaged_work_only() {
        use dracon_git::types::FileStatus;

        let tmp = tempfile::tempdir().unwrap();
        let repo = init_publish_upstream_repo(&tmp);
        std::fs::write(repo.join("README.md"), "changed").unwrap();
        std::fs::write(repo.join("new.txt"), "new").unwrap();

        let snapshot = inspect_worktree_status(&repo, &BTreeSet::new())
            .await
            .unwrap();
        let entries = snapshot.worktree_entries.unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].path, Path::new("README.md"));
        assert_eq!(entries[0].status, FileStatus::Modified);
        assert_eq!(entries[1].path, Path::new("new.txt"));
        assert_eq!(entries[1].status, FileStatus::Added);

        assert!(crate::git::git_cmd()
            .args(["add", "README.md"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success());
        let staged = inspect_worktree_status(&repo, &BTreeSet::new())
            .await
            .unwrap();
        assert_eq!(staged.status.staged_files, 1);
        assert!(staged.worktree_entries.is_none());
        // A later worktree revert cannot erase the staged version or make
        // the scheduler wait for a combined diff against HEAD.
        assert!(crate::git::git_cmd()
            .args(["restore", "--source=HEAD", "--worktree", "--", "README.md"])
            .current_dir(&repo)
            .status()
            .unwrap()
            .success());
        let reverted = inspect_worktree_status(&repo, &BTreeSet::new())
            .await
            .unwrap();
        assert_eq!(reverted.status.staged_files, 1);
        assert!(!needs_classification(
            reverted.status.is_clean,
            7,
            0,
            true,
            true,
            reverted.status.staged_files > 0
        ));
    }

    // REMOVED 2026-10-03 (audit R4-SC-07):
    // `test_m1_discard_matches_only_corresponding_generation` pinned the
    // M1 per-generation discard helper, which is deleted above with the
    // rest of the never-inserted marker machinery — see the REMOVED note
    // at the old helper site for why revival would be wrong.

    /// ADDED 2026-07-27 (v0.113.5, audit M4): the trailing-drain
    /// path's pre-fix `match sync_res` had two divergence bugs vs
    /// the main apply phase. First, `NothingToDo` did nothing
    /// (no activity.remove / failure_count reset, leaking entries
    /// across cycles). Second, `Synced` did not call
    /// `stuck_push_repos.remove + save` (ledger would stay stale
    /// until a main-phase success). The v0.113.5 refactor routes
    /// both phases through a single `apply_outcome` closure
    /// inside `run_daemon` that returns the closure-local
    /// `ApplyOutcome` enum. The M4 fix's correctness is verified
    /// by the existing 849-test suite (every daemon integration
    /// test exercises one of the two call sites) and a
    /// compile-time check: both call sites in `daemon.rs`
    /// reference `apply_outcome` by name; any refactor that
    /// removes it or changes its signature breaks the build.
    /// We deliberately do NOT add a trivial `let _: Option<...>`
    /// test here — the closure's enum is private to `run_daemon`
    /// and exposing it just for a unit test would weaken the
    /// encapsulation that makes the M4 fix correct (a single
    /// source of truth inside the function that uses it).
    #[tokio::test]
    async fn test_m4_helper_structurally_unified() {
        // R3-L11/L12: Success arms reload the ledger file — isolate
        // from real daemon state.
        let state = tempfile::tempdir().unwrap();
        let _ledger_guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            state.path().to_str().unwrap(),
        );
        // Build a minimal fixture for the helper:
        //   - empty RepoActivity
        //   - empty stuck_push_repos
        //   - empty stage_cooldowns
        // Then drive each SyncOutcome through `apply_outcome`
        // with `is_late=false` and verify:
        //   1. The returned `ApplyOutcome` matches the
        //      classification matrix.
        //   2. The entry's side effects match the contract
        //      (e.g. blocked_since set on Blocked; cleared on
        //      Failure).
        // Pre-fix, the trailing-drain path was a separate
        // match block and the divergence (NothingToDo leaking
        // activity entries; Synced not clearing stuck-ledger)
        // would have survived this test. Post-fix, the helper
        // runs the SAME logic for both call sites, so testing
        // it here proves the trailing-drain path gets the same
        // treatment.
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        std::fs::create_dir_all(&repo).unwrap();
        let mut entry = RepoActivity {
            fingerprint: String::new(),
            changed_at: std::time::Instant::now(),
            dirty_since: None,
            ahead_since: None,
            ahead_count: 0,
            behind_since: None,
            mirror_consecutive_fails: HashMap::new(),
            failure_count: 0,
            remote_failures: HashMap::new(),
            ownership: None,
            ownership_at: None,
            blocked_since: None,
            unowned_since: None,
        };
        let mut stage_cooldowns: HashMap<PathBuf, std::time::Instant> = HashMap::new();
        let mut stuck_push_repos: HashMap<PathBuf, StuckRepoEntry> = HashMap::new();

        // --- Synced -> ApplyOutcome::Success ---
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::Synced),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::Success);

        // --- NothingToDo -> ApplyOutcome::Success ---
        // The trailing-drain divergence was that NothingToDo
        // returned false / no-op there; post-fix the helper
        // returns Success uniformly so the caller can clear the
        // activity entry.
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::NothingToDo),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            true, // is_late=true exercises the trailing-drain log suffix
        );
        assert_eq!(outcome, ApplyOutcome::Success);

        // --- FilterOnly -> ApplyOutcome::Success (cooldown set) ---
        // R3-L12: a pre-existing stuck entry (in-memory AND on disk)
        // must be cleared, matching the Success contract.
        record_push_failure(&repo, None, "stale stuck entry");
        stuck_push_repos.insert(repo.clone(), load_stuck_push_repos()[&repo].clone());
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::FilterOnly),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::Success);
        assert!(stage_cooldowns.contains_key(&repo));
        assert!(
            !stuck_push_repos.contains_key(&repo),
            "FilterOnly must clear the in-memory stuck entry"
        );
        assert!(
            !load_stuck_push_repos().contains_key(&repo),
            "FilterOnly must clear the on-disk stuck entry (R3-L12)"
        );

        // --- Blocked -> ApplyOutcome::Blocked, blocked_since set ---
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::Blocked),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::Blocked);
        assert!(entry.blocked_since.is_some());

        // --- BackstopSkipped -> ApplyOutcome::BackstopSkipped ---
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::BackstopSkipped),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::BackstopSkipped);

        // Lease contention did not attempt work: preserve prior blockers,
        // failure count and remote backoff, but avoid an immediate spin.
        let blocked_since = entry.blocked_since;
        let original_failures = entry.failure_count;
        entry.failure_count = 4;
        let failures = entry.failure_count;
        let paused_remote = HashMap::from([(
            "gitlab".to_string(),
            RemoteFailInfo {
                consecutive: MIRROR_PAUSE_CONSECUTIVE,
                last_error: "fixture transport refusal".into(),
                last_attempt_unix: timestamp_secs(),
            },
        )]);
        entry.remote_failures = paused_remote.clone();
        entry.mirror_consecutive_fails = paused_remote.clone();
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::OperationDeferred),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::BackstopSkipped);
        assert_eq!(entry.blocked_since, blocked_since);
        assert_eq!(entry.failure_count, failures);
        assert_eq!(entry.remote_failures, paused_remote);
        assert_eq!(entry.mirror_consecutive_fails, paused_remote);
        assert!(stage_cooldowns[&repo] > Instant::now());

        // Publication owned elsewhere is not success, failure, or evidence
        // that an earlier blocker/backlog disappeared after a local pass.
        let cooldowns_before = stage_cooldowns.clone();
        let stuck_before = serde_json::to_value(&stuck_push_repos).unwrap();
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::PublicationPending),
            paused_remote.clone(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::PushPaused);
        assert_eq!(entry.blocked_since, blocked_since);
        assert_eq!(entry.failure_count, failures);
        assert_eq!(entry.remote_failures, paused_remote);
        assert_eq!(entry.mirror_consecutive_fails, paused_remote);
        assert_eq!(stage_cooldowns, cooldowns_before);
        assert_eq!(
            serde_json::to_value(&stuck_push_repos).unwrap(),
            stuck_before
        );
        entry.failure_count = original_failures;

        // --- PushFailed -> ApplyOutcome::Failure, blocked_since cleared ---
        entry.blocked_since = Some(std::time::Instant::now());
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::PushFailed),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::Failure);
        assert!(entry.blocked_since.is_none());

        // --- Err(_) -> ApplyOutcome::Failure ---
        entry.blocked_since = Some(std::time::Instant::now());
        let outcome = apply_outcome(
            &repo,
            &Err(anyhow::anyhow!("test error")),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::Failure);
        assert!(entry.blocked_since.is_none());
    }

    /// ADDED 2026-09-18 (v0.113.69, commit-despite-paused-push):
    /// PushPaused retains the activity entry, sets NO stage cooldown
    /// (commits must keep flowing), leaves the stuck ledger intact
    /// (the Backoff/Exhausted entry that caused commit-only dispatch
    /// survives for the Retry re-probe), and clears blocked_since.
    #[test]
    fn test_apply_outcome_push_paused_retains_without_cooldown() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        std::fs::create_dir_all(&repo).unwrap();
        let mut entry = RepoActivity {
            fingerprint: String::new(),
            changed_at: std::time::Instant::now(),
            dirty_since: None,
            ahead_since: None,
            ahead_count: 0,
            behind_since: None,
            mirror_consecutive_fails: HashMap::new(),
            failure_count: 0,
            remote_failures: HashMap::new(),
            ownership: None,
            ownership_at: None,
            blocked_since: Some(std::time::Instant::now()),
            unowned_since: None,
        };
        let mut stage_cooldowns: HashMap<PathBuf, std::time::Instant> = HashMap::new();
        let mut stuck_push_repos: HashMap<PathBuf, StuckRepoEntry> = HashMap::new();
        stuck_push_repos.insert(
            repo.clone(),
            StuckRepoEntry {
                path: repo.clone(),
                stuck_since: 1_000_000,
                consecutive_failures: 5,
                last_error: "boom".to_string(),
                last_error_at: 1_000_001,
                last_retry_at: 1_000_002,
                failed_tip: None,
                destination_managed: false,
            },
        );
        let outcome = apply_outcome(
            &repo,
            &Ok(SyncOutcome::PushPaused),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::PushPaused);
        assert!(
            !stage_cooldowns.contains_key(&repo),
            "PushPaused must not set a stage cooldown — commits keep flowing"
        );
        assert!(
            stuck_push_repos.contains_key(&repo),
            "PushPaused must leave the stuck entry for the Retry re-probe"
        );
        assert!(entry.blocked_since.is_none());
    }

    /// ADDED 2026-10-03 (audit R4-SC-02): a wedged-task abort (or
    /// shutdown) arrives at apply_outcome as Err(JoinError
    /// cancelled) with an EMPTY remote_failures map. Pre-fix the
    /// helper overwrote entry.remote_failures with the empty map
    /// (wiping sick-remote pause counters) and returned Failure
    /// (burning failure_count toward MAX_FAILURES for an outcome
    /// that is unknown, not failed). Post-fix it returns
    /// PushPaused with the pause memory intact — mirroring the
    /// push-level R3-L13 cancellation mapping. A genuine error
    /// still maps to Failure with the overwrite intact (control).
    #[tokio::test]
    async fn test_apply_outcome_wedge_abort_retains_pause_memory() {
        // A genuinely-cancelled JoinError, wrapped EXACTLY like
        // the spawn wrapper does (anyhow::Error::new + context).
        let handle = tokio::spawn(async { std::future::pending::<()>().await });
        handle.abort();
        let join_err = handle.await.unwrap_err();
        assert!(join_err.is_cancelled());
        let cancelled = anyhow::Error::new(join_err).context("join error");

        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        std::fs::create_dir_all(&repo).unwrap();
        let mut paused = HashMap::new();
        paused.insert(
            "github".to_string(),
            RemoteFailInfo {
                consecutive: 3,
                last_error: "ssh: timeout".to_string(),
                last_attempt_unix: 1_000_000,
            },
        );
        let mut entry = RepoActivity {
            fingerprint: String::new(),
            changed_at: std::time::Instant::now(),
            dirty_since: None,
            ahead_since: None,
            ahead_count: 0,
            behind_since: None,
            mirror_consecutive_fails: paused.clone(),
            failure_count: 2,
            remote_failures: paused,
            ownership: None,
            ownership_at: None,
            blocked_since: None,
            unowned_since: None,
        };
        let mut stage_cooldowns: HashMap<PathBuf, std::time::Instant> = HashMap::new();
        let mut stuck_push_repos: HashMap<PathBuf, StuckRepoEntry> = HashMap::new();
        stuck_push_repos.insert(
            repo.clone(),
            StuckRepoEntry {
                path: repo.clone(),
                stuck_since: 1_000_000,
                consecutive_failures: 2,
                last_error: "boom".to_string(),
                last_error_at: 1_000_001,
                last_retry_at: 1_000_002,
                failed_tip: None,
                destination_managed: false,
            },
        );

        // --- cancelled task -> PushPaused, pause memory intact ---
        let outcome = apply_outcome(
            &repo,
            &Err(cancelled),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::PushPaused);
        assert_eq!(
            entry.remote_failures.get("github").map(|i| i.consecutive),
            Some(3),
            "abort must not overwrite pause memory with the empty map"
        );
        assert_eq!(
            entry
                .mirror_consecutive_fails
                .get("github")
                .map(|i| i.consecutive),
            Some(3),
            "mirror pause counters must survive the abort too"
        );
        assert_eq!(
            entry.failure_count, 2,
            "helper must not touch failure_count"
        );
        assert!(
            !stage_cooldowns.contains_key(&repo),
            "abort must not set a cooldown"
        );
        assert!(
            stuck_push_repos.contains_key(&repo),
            "abort must leave the stuck entry alone"
        );

        // --- control: genuine error -> Failure, overwrite intact ---
        let outcome = apply_outcome(
            &repo,
            &Err(anyhow::anyhow!("boom")),
            HashMap::new(),
            &mut entry,
            &mut stage_cooldowns,
            &mut stuck_push_repos,
            false,
        );
        assert_eq!(outcome, ApplyOutcome::Failure);
        assert!(
            entry.remote_failures.is_empty(),
            "genuine errors keep the canonical overwrite"
        );
    }

    #[test]
    fn test_fuser_failure_is_not_treated_as_unused() {
        assert!(crate::git::classify_fuser_status(Some(0), b"").unwrap());
        assert!(!crate::git::classify_fuser_status(Some(1), b"").unwrap());

        // Exit codes other than fuser's documented "no users" result,
        // diagnostics accompanying that result, and a signalled process are
        // all verification failures. The cleanup caller removes a lock only
        // for Ok(false), so each case is fail-closed.
        assert!(crate::git::classify_fuser_status(Some(1), b"permission denied").is_err());
        assert!(crate::git::classify_fuser_status(Some(2), b"").is_err());
        assert!(crate::git::classify_fuser_status(None, b"").is_err());
    }

    #[test]
    fn test_unavailable_fuser_cannot_remove_index_lock() {
        let temp = tempfile::TempDir::new().unwrap();
        let lock = temp.path().join("index.lock");
        std::fs::write(&lock, b"active").unwrap();

        let result = crate::git::fuser_path_in_use_with_command(
            "/definitely/missing/dracon-sync-fuser-test",
            &lock,
        );
        assert!(result.is_err());
        assert!(
            !matches!(result, Ok(false)),
            "startup cleanup must remove locks only after an explicit no-users result"
        );
        assert!(
            lock.exists(),
            "an unavailable fuser must leave the lock intact"
        );
    }

    /// The cyclic janitor must NOT remove a fresh lock even when fuser
    /// reports no users: the fuser scan races lock creation, and a
    /// blind spot (root holder, pid namespace) must not yank a live
    /// lock. Only locks older than STALE_INDEX_LOCK_AGE_SECS are
    /// eligible for removal.
    #[test]
    fn test_cyclic_lock_sweep_retains_fresh_lock() {
        let temp = tempfile::TempDir::new().unwrap();
        let gitdir = temp.path().join(".git");
        std::fs::create_dir_all(&gitdir).unwrap();
        let lock = gitdir.join("index.lock");
        std::fs::write(&lock, b"fresh").unwrap();
        let repo_set = [temp.path().to_path_buf()]
            .into_iter()
            .collect::<BTreeSet<_>>();

        let removed = remove_stale_index_locks(&repo_set, |_| Ok(false));

        assert_eq!(removed, 0);
        assert!(lock.exists(), "fresh lock must survive the sweep");
    }

    /// REGRESSION (2026-11-01): the sweep must also reclaim REF locks.
    ///
    /// The janitor originally handled only `index.lock`. dracon-platform was
    /// then wedged for 6.3 hours by `refs/heads/main.lock`, and immediately
    /// after by `HEAD.lock`, while the sweep reported nothing to do. Those are
    /// exactly what a killed `git push`/`commit` leaves behind.
    #[test]
    fn test_stale_lock_sweep_reclaims_ref_and_head_locks() {
        let temp = tempfile::TempDir::new().unwrap();
        let gitdir = temp.path().join(".git");
        std::fs::create_dir_all(gitdir.join("refs/heads")).unwrap();
        std::fs::create_dir_all(gitdir.join("refs/remotes/origin")).unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(22_000);
        let mut locks = Vec::new();
        for rel in [
            "index.lock",
            "HEAD.lock",
            "refs/heads/main.lock",
            "refs/remotes/origin/main.lock",
        ] {
            let path = gitdir.join(rel);
            std::fs::write(&path, b"stale").unwrap();
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(old)
                .unwrap();
            locks.push(path);
        }
        let repo_set = [temp.path().to_path_buf()]
            .into_iter()
            .collect::<BTreeSet<_>>();
        let removed = remove_stale_index_locks(&repo_set, |_| Ok(false));
        assert_eq!(
            removed,
            locks.len() as u64,
            "every stale lock kind must be reclaimed"
        );
        for lock in &locks {
            assert!(!lock.exists(), "{} survived the sweep", lock.display());
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_stale_lock_sweep_retains_owned_index_when_fuser_misses_it() {
        let temp = tempfile::TempDir::new().unwrap();
        let gitdir = temp.path().join(".git");
        std::fs::create_dir(&gitdir).unwrap();
        let owner = crate::git::IndexLock::acquire(temp.path()).unwrap();
        let path = gitdir.join("index.lock");
        std::fs::File::open(&path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(3600))
            .unwrap();
        let repos = BTreeSet::from([temp.path().to_path_buf()]);

        assert_eq!(remove_stale_index_locks(&repos, |_| Ok(false)), 0);
        assert!(owner.is_owned());
        drop(owner);
        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn test_stale_lock_sweep_retains_path_replaced_during_fuser_scan() {
        let temp = tempfile::TempDir::new().unwrap();
        let gitdir = temp.path().join(".git");
        std::fs::create_dir(&gitdir).unwrap();
        let path = gitdir.join("index.lock");
        std::fs::write(&path, b"old").unwrap();
        let original = std::fs::File::open(&path).unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        original.set_modified(old).unwrap();
        let repos = BTreeSet::from([temp.path().to_path_buf()]);

        let removed = remove_stale_index_locks(&repos, |scanned| {
            assert_eq!(scanned, path);
            std::fs::remove_file(scanned)?;
            std::fs::write(scanned, b"replacement")?;
            std::fs::File::open(scanned)?.set_modified(old)?;
            Ok(false)
        });

        assert_eq!(removed, 0);
        assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
    }

    /// Safety controls must hold for the new candidates too: a fresh ref lock
    /// and an in-use ref lock both survive, and a planted symlink is never
    /// followed or removed.
    #[test]
    fn test_stale_lock_sweep_retains_fresh_and_in_use_ref_locks() {
        let temp = tempfile::TempDir::new().unwrap();
        let gitdir = temp.path().join(".git");
        std::fs::create_dir_all(gitdir.join("refs/heads")).unwrap();
        let fresh = gitdir.join("refs/heads/main.lock");
        std::fs::write(&fresh, b"fresh").unwrap();
        let held = gitdir.join("HEAD.lock");
        std::fs::write(&held, b"held").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&held)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(22_000))
            .unwrap();
        let outside = temp.path().join("outside-target");
        std::fs::write(&outside, b"do not delete").unwrap();
        let link = gitdir.join("refs/heads/planted.lock");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        let repo_set = [temp.path().to_path_buf()]
            .into_iter()
            .collect::<BTreeSet<_>>();

        let removed = remove_stale_index_locks(&repo_set, |p| {
            Ok(p == held.as_path()) // report the HEAD lock as in use
        });

        assert_eq!(removed, 0, "no candidate is safely removable");
        assert!(fresh.exists(), "fresh ref lock must survive the age floor");
        assert!(held.exists(), "in-use lock must survive the fuser verdict");
        assert!(
            outside.exists(),
            "a planted symlink target must never be removed"
        );
    }

    /// A stale lock whose holder is still alive must survive even
    /// though its age is past the floor: age gates the fuser call,
    /// fuser decides liveness.
    #[test]
    fn test_cyclic_lock_sweep_retains_in_use_lock() {
        let temp = tempfile::TempDir::new().unwrap();
        let gitdir = temp.path().join(".git");
        std::fs::create_dir_all(&gitdir).unwrap();
        let lock = gitdir.join("index.lock");
        std::fs::write(&lock, b"held").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&lock)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(3600))
            .unwrap();
        let repo_set = [temp.path().to_path_buf()]
            .into_iter()
            .collect::<BTreeSet<_>>();

        let removed = remove_stale_index_locks(&repo_set, |_| Ok(true));

        assert_eq!(removed, 0);
        assert!(lock.exists(), "in-use lock must survive the sweep");
    }

    /// A fuser failure fails closed: the lock stays, nothing is
    /// removed, and the sweep reports zero.
    #[test]
    fn test_cyclic_lock_sweep_retains_on_fuser_error() {
        let temp = tempfile::TempDir::new().unwrap();
        let gitdir = temp.path().join(".git");
        std::fs::create_dir_all(&gitdir).unwrap();
        let lock = gitdir.join("index.lock");
        std::fs::write(&lock, b"stale").unwrap();
        std::fs::File::options()
            .write(true)
            .open(&lock)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(3600))
            .unwrap();
        let repo_set = [temp.path().to_path_buf()]
            .into_iter()
            .collect::<BTreeSet<_>>();

        let removed = remove_stale_index_locks(&repo_set, |_| anyhow::bail!("fuser missing"));

        assert_eq!(removed, 0);
        assert!(lock.exists(), "unverifiable lock must survive the sweep");
    }

    /// Cost contract for the per-pulse call: repos without a lock
    /// file must not pay for a fuser spawn. The checker is never
    /// invoked when there is nothing to check.
    #[test]
    fn test_cyclic_lock_sweep_skips_fuser_when_no_lock() {
        let temp = tempfile::TempDir::new().unwrap();
        let gitdir = temp.path().join(".git");
        std::fs::create_dir_all(&gitdir).unwrap();
        let repo_set = [temp.path().to_path_buf()]
            .into_iter()
            .collect::<BTreeSet<_>>();
        let calls = std::sync::Mutex::new(0u32);

        let removed = remove_stale_index_locks(&repo_set, |_| {
            *calls.lock().unwrap() += 1;
            Ok(false)
        });

        assert_eq!(removed, 0);
        assert_eq!(
            *calls.lock().unwrap(),
            0,
            "fuser must not run when no lock exists"
        );
    }

    /// Startup cleanup must remove a stale lock from the per-worktree gitdir,
    /// not look below the checkout's `.git` pointer file.
    #[test]
    fn test_startup_lock_cleanup_resolves_linked_worktree_gitdir() {
        let temp = tempfile::TempDir::new().unwrap();
        let primary_gitdir = temp.path().join("primary").join(".git");
        let checkout = temp.path().join("linked");
        let worktree_gitdir = primary_gitdir.join("worktrees").join("linked");
        std::fs::create_dir_all(&worktree_gitdir).unwrap();
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::write(
            checkout.join(".git"),
            format!("gitdir: {}\n", worktree_gitdir.display()),
        )
        .unwrap();
        let real_lock = worktree_gitdir.join("index.lock");
        std::fs::write(&real_lock, b"stale").unwrap();
        // Backdate: the sweep only removes locks older than
        // STALE_INDEX_LOCK_AGE_SECS; this fixture tests the stale path.
        std::fs::File::options()
            .write(true)
            .open(&real_lock)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(3600))
            .unwrap();
        let repo_set = [checkout.clone()].into_iter().collect::<BTreeSet<_>>();

        let removed = remove_stale_index_locks(&repo_set, |_| Ok(false));

        assert_eq!(removed, 1);
        assert!(
            !real_lock.exists(),
            "resolved worktree lock must be removed"
        );
        assert!(
            !checkout.join(".git/index.lock").exists(),
            "cleanup must not treat the .git pointer file as a directory"
        );
    }

    /// The same startup path must work for a nested submodule whose `.git`
    /// pointer resolves into the parent's `.git/modules` directory.
    #[test]
    fn test_startup_lock_cleanup_resolves_nested_submodule_gitdir() {
        let temp = tempfile::TempDir::new().unwrap();
        let parent = temp.path().join("parent");
        let checkout = parent.join("sub");
        let submodule_gitdir = parent.join(".git").join("modules").join("sub");
        std::fs::create_dir_all(&submodule_gitdir).unwrap();
        std::fs::create_dir_all(&checkout).unwrap();
        std::fs::write(checkout.join(".git"), "gitdir: ../.git/modules/sub\n").unwrap();
        let real_lock = submodule_gitdir.join("index.lock");
        std::fs::write(&real_lock, b"stale").unwrap();
        // Backdate: the sweep only removes locks older than
        // STALE_INDEX_LOCK_AGE_SECS; this fixture tests the stale path.
        std::fs::File::options()
            .write(true)
            .open(&real_lock)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(3600))
            .unwrap();
        let repo_set = [checkout.clone()].into_iter().collect::<BTreeSet<_>>();

        let removed = remove_stale_index_locks(&repo_set, |_| Ok(false));

        assert_eq!(removed, 1);
        assert!(
            !real_lock.exists(),
            "resolved submodule lock must be removed"
        );
        assert!(
            !checkout.join(".git/index.lock").exists(),
            "cleanup must not treat the .git pointer file as a directory"
        );
    }

    #[test]
    fn test_configure_standard_remotes_if_missing_adds_remotes() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        assert!(crate::git::git_cmd()
            .args(["init", "-q", "-b", "master"])
            .arg(&repo)
            .status()
            .expect("git init")
            .success());
        let mut policy = crate::policy::test_sync_policy();
        policy.remotes = vec![RemoteConfig {
            name: "github".to_string(),
            push_url: "git@github.com:DraconDev/{repo}.git".to_string(),
            auto_create: false,
            auto_create_account: "DraconDev".to_string(),
            auth_type: AuthType::GitHub,
            priority: 50,
            api_endpoint: None,
            auto_create_token_var: None,
            repo_name_map: Default::default(),
            force_push_when_behind: false,
        }];

        assert!(configure_standard_remotes_if_missing(&repo, &policy));
        assert_eq!(
            crate::git::multi_remote::get_remote_url(&repo, "github"),
            Some("git@github.com:DraconDev/test-repo.git".to_string())
        );
    }

    #[test]
    fn test_configure_standard_remotes_if_missing_preserves_existing_remote() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        assert!(crate::git::git_cmd()
            .args(["init", "-q", "-b", "master"])
            .arg(&repo)
            .status()
            .expect("git init")
            .success());
        assert!(crate::git::git_cmd()
            .args([
                "remote",
                "add",
                "origin",
                "git@github.com:Other/test-repo.git"
            ])
            .current_dir(&repo)
            .status()
            .expect("git remote add")
            .success());
        let mut policy = crate::policy::test_sync_policy();
        policy.remotes = vec![RemoteConfig {
            name: "github".to_string(),
            push_url: "git@github.com:DraconDev/{repo}.git".to_string(),
            auto_create: false,
            auto_create_account: "DraconDev".to_string(),
            auth_type: AuthType::GitHub,
            priority: 50,
            api_endpoint: None,
            auto_create_token_var: None,
            repo_name_map: Default::default(),
            force_push_when_behind: false,
        }];

        assert!(!configure_standard_remotes_if_missing(&repo, &policy));
        assert_eq!(
            crate::git::multi_remote::get_remote_url(&repo, "origin"),
            Some("git@github.com:Other/test-repo.git".to_string())
        );
        assert_eq!(
            crate::git::multi_remote::get_remote_url(&repo, "github"),
            None
        );
    }

    #[test]
    fn test_configure_publish_upstream_if_missing_adds_github_upstream() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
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

        let policy = crate::policy::test_sync_policy();
        assert!(configure_publish_upstream_if_missing(&repo, &policy).expect("configure upstream"));
        assert_eq!(git_config_value(&repo, "branch.main.remote"), "github");
        assert_eq!(
            git_config_value(&repo, "branch.main.merge"),
            "refs/heads/main"
        );
        assert!(!configure_publish_upstream_if_missing(&repo, &policy).expect("already configured"));
    }

    #[test]
    fn test_configure_publish_upstream_reports_nonzero_remote_config() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = init_publish_upstream_repo(&tmp);
        let fake_git = fake_git_failing_config(&tmp, "branch.main.remote");
        let _git_guard =
            crate::test_helpers::GitBinRestorer::new(fake_git.to_str().expect("fake git path"));

        let error =
            configure_publish_upstream_if_missing(&repo, &crate::policy::test_sync_policy())
                .expect_err("nonzero git config must be returned as an error");
        assert!(
            error.to_string().contains("branch.main.remote"),
            "error should identify the failed config key: {error:#}"
        );
        let remote = crate::git::git_cmd()
            .args(["config", "--get", "branch.main.remote"])
            .current_dir(&repo)
            .output()
            .expect("query remote config");
        assert!(
            !remote.status.success(),
            "a failed config command must not be reported as configured"
        );
    }

    #[test]
    fn test_configure_publish_upstream_reports_nonzero_merge_config() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = init_publish_upstream_repo(&tmp);
        let fake_git = fake_git_failing_config(&tmp, "branch.main.merge");
        let _git_guard =
            crate::test_helpers::GitBinRestorer::new(fake_git.to_str().expect("fake git path"));

        let error =
            configure_publish_upstream_if_missing(&repo, &crate::policy::test_sync_policy())
                .expect_err("nonzero git config must be returned as an error");
        assert!(
            error.to_string().contains("branch.main.merge"),
            "error should identify the failed config key: {error:#}"
        );
        assert_eq!(
            git_config_value(&repo, "branch.main.remote"),
            "github",
            "the first config should remain visible when the second config fails"
        );
        let merge = crate::git::git_cmd()
            .args(["config", "--get", "branch.main.merge"])
            .current_dir(&repo)
            .output()
            .expect("query merge config");
        assert!(
            !merge.status.success(),
            "a failed merge config command must not be reported as configured"
        );
    }

    #[test]
    fn test_configure_publish_upstream_if_missing_preserves_existing_upstream() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        assert!(crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .arg(&repo)
            .status()
            .expect("git init")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "branch.main.remote", "origin"])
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

        let policy = crate::policy::test_sync_policy();
        assert!(!configure_publish_upstream_if_missing(&repo, &policy).expect("preserve upstream"));
        assert_eq!(git_config_value(&repo, "branch.main.remote"), "origin");
    }

    #[tokio::test]
    async fn test_refresh_publish_upstream_fetches_primary_remote_ref() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let repo = tmp.path().join("test-repo");
        let bare = tmp.path().join("remote.git");
        assert!(crate::git::git_cmd()
            .args(["init", "-q", "--bare"])
            .arg(&bare)
            .status()
            .expect("bare init")
            .success());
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
            .args(["remote", "add", "github"])
            .arg(&bare)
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
        assert!(crate::git::git_cmd()
            .args(["push", "github", "main"])
            .current_dir(&repo)
            .status()
            .expect("initial push")
            .success());
        crate::git::git_cmd()
            .args(["update-ref", "-d", "refs/remotes/github/main"])
            .current_dir(&repo)
            .status()
            .ok();

        let policy = crate::policy::test_sync_policy();
        assert!(refresh_publish_upstream(&repo, &policy)
            .await
            .expect("refresh upstream"));
        let upstream = crate::git::git_cmd()
            .args(["rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"])
            .current_dir(&repo)
            .output()
            .expect("upstream")
            .stdout;
        assert_eq!(String::from_utf8_lossy(&upstream).trim(), "github/main");
    }

    #[tokio::test]
    async fn test_refresh_publish_upstream_skips_origin_when_ssh_mirrors_exist() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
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
                "origin",
                "https://github.com/DraconDev/test-repo.git"
            ])
            .current_dir(&repo)
            .status()
            .expect("git remote add origin")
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
            .expect("git remote add github")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "branch.main.remote", "origin"])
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

        let policy = crate::policy::test_sync_policy();
        // Should skip cleanly (return false) without attempting HTTPS fetch.
        assert!(!refresh_publish_upstream(&repo, &policy)
            .await
            .expect("skip origin"));
    }

    #[test]
    fn test_count_unpushed_vs_configured_remotes_detects_new_remote_head() {
        let tmp = tempfile::TempDir::new().expect("temp dir");
        let bare = tmp.path().join("remote.git");
        let repo = tmp.path().join("work");
        let bare_path = bare.to_str().expect("bare path");
        assert!(crate::git::git_cmd()
            .args(["init", "--bare", "-q", bare_path])
            .status()
            .expect("git init --bare")
            .success());
        assert!(crate::git::git_cmd()
            .args(["init", "-q", "-b", "master"])
            .arg(&repo)
            .status()
            .expect("git init work")
            .success());
        std::fs::write(repo.join("file.txt"), "hello\n").expect("write file");
        assert!(crate::git::git_cmd()
            .args(["config", "user.email", "test@example.com"])
            .current_dir(&repo)
            .status()
            .expect("git config email")
            .success());
        assert!(crate::git::git_cmd()
            .args(["config", "user.name", "Test User"])
            .current_dir(&repo)
            .status()
            .expect("git config name")
            .success());
        assert!(crate::git::git_cmd()
            .args(["add", "file.txt"])
            .current_dir(&repo)
            .status()
            .expect("git add")
            .success());
        assert!(crate::git::git_cmd()
            .args(["commit", "--no-verify", "-q", "-m", "init"])
            .current_dir(&repo)
            .status()
            .expect("git commit")
            .success());
        assert!(crate::git::git_cmd()
            .args(["remote", "add", "github", bare_path])
            .current_dir(&repo)
            .status()
            .expect("git remote add")
            .success());

        let remotes = vec!["github".to_string()];
        assert_eq!(
            count_unpushed_vs_configured_remotes(&repo, &remotes),
            1,
            "local HEAD should be unpushed before the first push"
        );
        assert!(crate::git::git_cmd()
            .args([
                "push",
                "--no-verify",
                "-q",
                "github",
                "master:refs/heads/master"
            ])
            .current_dir(&repo)
            .status()
            .expect("git push")
            .success());
        assert_eq!(
            count_unpushed_vs_configured_remotes(&repo, &remotes),
            0,
            "local HEAD should match remote branch after push"
        );
    }

    #[test]
    fn test_stuck_repo_entry_serialization() {
        let entry = StuckRepoEntry {
            path: PathBuf::from("/test/repo"),
            stuck_since: 1000,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        let json = serde_json::to_string(&entry).unwrap();
        assert!(json.contains("\"/test/repo\""));
        assert!(json.contains("1000"));
    }

    #[test]
    fn test_stuck_repo_entry_deserialization() {
        let json = r#"{"path":"/test/repo","stuck_since":1000}"#;
        let entry: StuckRepoEntry = serde_json::from_str(json).unwrap();
        assert_eq!(entry.path, PathBuf::from("/test/repo"));
        assert_eq!(entry.stuck_since, 1000);
    }

    #[test]
    fn test_stuck_repo_expiry_constant() {
        assert_eq!(STUCK_REPO_EXPIRY_SECS, 24 * 60 * 60);
    }

    #[test]
    fn test_stuck_repo_expiry_one_day() {
        assert_eq!(STUCK_REPO_EXPIRY_SECS, 86400);
    }

    #[test]
    #[allow(clippy::assertions_on_constants)]
    fn test_stuck_repo_expiry_not_zero() {
        assert!(STUCK_REPO_EXPIRY_SECS > 0);
    }

    #[test]
    fn test_stage_cooldown_remaining_removes_expired_and_keeps_active() {
        let repo = PathBuf::from("/tmp/repo");
        let now = Instant::now();
        let mut cooldowns = HashMap::new();
        cooldowns.insert(repo.clone(), now + Duration::from_secs(60));
        let active = stage_cooldown_remaining(&mut cooldowns, &repo, now).expect("active");
        assert!(active <= Duration::from_secs(60));
        assert!(cooldowns.contains_key(&repo));

        let expired =
            stage_cooldown_remaining(&mut cooldowns, &repo, now + Duration::from_secs(61));
        assert!(expired.is_none());
        assert!(!cooldowns.contains_key(&repo));
    }

    #[test]
    fn test_stage_cooldown_remaining_missing_is_none() {
        let repo = PathBuf::from("/tmp/repo");
        let mut cooldowns = HashMap::new();
        let remaining = stage_cooldown_remaining(&mut cooldowns, &repo, Instant::now());
        assert!(remaining.is_none());
    }

    #[test]
    fn test_stuck_repo_entry_debug() {
        let entry = StuckRepoEntry {
            path: PathBuf::from("/test/repo"),
            stuck_since: 1000,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        let debug = format!("{:?}", entry);
        assert!(debug.contains("/test/repo"));
        assert!(debug.contains("1000"));
    }

    #[test]
    fn test_stuck_repo_entry_clone() {
        let entry = StuckRepoEntry {
            path: PathBuf::from("/test/repo"),
            stuck_since: 1000,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        let cloned = entry.clone();
        assert_eq!(cloned.path, entry.path);
        assert_eq!(cloned.stuck_since, entry.stuck_since);
    }

    #[test]
    fn test_stuck_repo_entry_equality() {
        let entry1 = StuckRepoEntry {
            path: PathBuf::from("/test/repo"),
            stuck_since: 1000,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        let entry2 = StuckRepoEntry {
            path: PathBuf::from("/test/repo"),
            stuck_since: 1000,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        let entry3 = StuckRepoEntry {
            path: PathBuf::from("/other/repo"),
            stuck_since: 1000,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        assert_eq!(entry1.path, entry2.path);
        assert_ne!(entry1.path, entry3.path);
    }

    #[test]
    fn test_stuck_repo_entry_path_stored_correctly() {
        let path = PathBuf::from("/home/user/code/my-project");
        let entry = StuckRepoEntry {
            path: path.clone(),
            stuck_since: 12345,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        assert_eq!(entry.path, path);
        assert_eq!(entry.path.to_string_lossy(), "/home/user/code/my-project");
    }

    #[test]
    fn test_stuck_repo_entry_timestamp_ordering() {
        let old = StuckRepoEntry {
            path: PathBuf::from("/old"),
            stuck_since: 1000,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        let new = StuckRepoEntry {
            path: PathBuf::from("/new"),
            stuck_since: 2000,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        };
        assert!(old.stuck_since < new.stuck_since);
    }

    // ============================================================
    // record_push_failure / record_push_success / get_stuck_push_info
    // ============================================================

    /// Use a unique fake repo path so tests don't interfere with
    /// each other or with real daemon state.
    fn make_test_repo_path(name: &str) -> std::path::PathBuf {
        std::path::PathBuf::from(format!(
            "/tmp/dracon-sync-test-{}-{}",
            name,
            std::process::id()
        ))
    }

    #[test]
    fn test_stuck_ledger_concurrent_increments_lose_no_updates() {
        // R3-L11: N threads incrementing the same repo must total
        // exactly N*M — the old unlocked RMW dropped increments.
        let state = tempfile::tempdir().unwrap();
        let _guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            state.path().to_str().unwrap(),
        );
        let repo = make_test_repo_path("ledger-race");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
        std::thread::scope(|s| {
            for _ in 0..4 {
                let b = barrier.clone();
                let r = repo.clone();
                s.spawn(move || {
                    b.wait();
                    for _ in 0..5 {
                        record_push_failure(&r, None, "race probe");
                    }
                });
            }
        });
        assert_eq!(
            load_stuck_push_repos()[&repo].consecutive_failures,
            20,
            "lost ledger increments under concurrency"
        );
        assert!(remove_stuck_repo_entry(&repo));
        assert!(load_stuck_push_repos().is_empty());
    }

    #[tokio::test]
    async fn push_aggregation_cancellation_does_not_arm_backoff() {
        let state = tempfile::tempdir().unwrap();
        let _guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            state.path().to_str().unwrap(),
        );
        let repo = PathBuf::from("fixture/abort-mid-push");
        let handle = tokio::spawn(std::future::pending::<()>());
        handle.abort();
        let joined = handle.await.unwrap_err();
        assert!(joined.is_cancelled());
        // Fault injection: the old producer erased the JoinError type.
        // The same real cancellation then looked like a transport failure.
        let erased = anyhow::anyhow!("join error: {}", joined);
        let mut old_failures = HashMap::new();
        let old_result = crate::sync::aggregate_push_results(
            &repo,
            vec![("origin".into(), Err(erased))],
            false,
            Some(&mut old_failures),
        );
        assert!(!old_result.unwrap());
        record_push_failure(&repo, None, &old_failures["origin"].last_error);
        assert_eq!(load_stuck_push_repos()[&repo].consecutive_failures, 1);
        record_push_success(&repo);
        assert!(load_stuck_push_repos().is_empty());

        // Fixed producer retains the very same JoinError through anyhow.
        let error = anyhow::Error::new(joined).context("join error");
        let mut failures = HashMap::new();
        let result = crate::sync::aggregate_push_results(
            &repo,
            vec![("origin".into(), Err(error))],
            false,
            Some(&mut failures),
        );
        let error = result.expect_err("interruption must not claim success");
        assert!(push_error_is_cancellation(&error));
        record_push_attempt_error(&repo, &error);
        assert!(failures.is_empty());
        assert!(load_stuck_push_repos().is_empty());
        // Cancellation must also leave an existing genuine failure unchanged.
        record_push_failure(&repo, None, "Connection refused");
        let before = load_stuck_push_repos()[&repo].clone();
        record_push_attempt_error(&repo, &error);
        let after = load_stuck_push_repos();
        assert_eq!(
            after[&repo].consecutive_failures,
            before.consecutive_failures
        );
        assert_eq!(after[&repo].last_error_at, before.last_error_at);
        assert_eq!(after[&repo].last_error, before.last_error);
    }

    #[tokio::test]
    async fn push_aggregation_mixed_failure_still_arms_backoff() {
        let state = tempfile::tempdir().unwrap();
        let _guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            state.path().to_str().unwrap(),
        );
        let repo = PathBuf::from("fixture/mixed-push");
        let handle = tokio::spawn(std::future::pending::<()>());
        handle.abort();
        let error = anyhow::Error::new(handle.await.unwrap_err()).context("join error");
        let mut failures = HashMap::new();
        let result = crate::sync::aggregate_push_results(
            &repo,
            vec![
                ("cancelled".into(), Err(error)),
                ("origin".into(), Err(anyhow::anyhow!("Connection refused"))),
            ],
            false,
            Some(&mut failures),
        );
        assert!(!result.unwrap());
        assert_eq!(failures.len(), 1);
        assert_eq!(failures["origin"].consecutive, 1);
        record_push_failure(&repo, None, &failures["origin"].last_error);
        assert_eq!(load_stuck_push_repos()[&repo].consecutive_failures, 1);
        // Text from a remote is not proof of cancellation.
        let spoof = anyhow::anyhow!("join error: task 50 was cancelled");
        assert!(!push_error_is_cancellation(&spoof));
        record_push_attempt_error(&repo, &spoof);
        assert_eq!(load_stuck_push_repos()[&repo].consecutive_failures, 2);
    }

    #[test]
    fn test_record_push_failure_increments_counter() {
        // Use a temp state dir so this test does NOT pollute the
        // real stuck-push ledger at
        // ~/.local/state/dracon/dracon-sync-stuck-push-repos.json.
        // Regression: previously this test wrote to the real
        // ledger with the fake repo path
        // `/tmp/dracon-sync-test-failure-increments-{pid}`, which
        // then appeared as a junk entry in the live daemon's
        // `dracon-sync repos` report.
        let temp_dir = tempfile::tempdir().unwrap();
        let _state_guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            temp_dir.path().to_string_lossy().as_ref(),
        );
        let repo = make_test_repo_path("failure-increments");
        // Ensure clean state
        let _ = crate::daemon::unstuck_repo(&repo);

        record_push_failure(&repo, None, "permission denied");
        let info = get_stuck_push_info(&repo).expect("entry should exist");
        assert_eq!(info.consecutive_failures, 1);
        assert_eq!(info.last_error, "permission denied");

        record_push_failure(&repo, None, "connection timeout");
        let info = get_stuck_push_info(&repo).expect("entry should still exist");
        assert_eq!(info.consecutive_failures, 2);
        assert_eq!(info.last_error, "connection timeout");

        // Cleanup
        let _ = crate::daemon::unstuck_repo(&repo);
    }

    #[test]
    fn test_transient_forge_outage_does_not_burn_stuck_budget() {
        // Live 2026-09-18: GitLab Gitaly outage failed doomtap's origin
        // push while identical commits reached github + gitlab `doomtap`.
        // An infra outage must throttle (Backoff via last_error_at) but
        // never consume the needs-human stuck budget, and the ledger
        // must name the true cause instead of "policy rejection".
        // See `test_record_push_failure_increments_counter` for the
        // temp-state-dir rationale.
        let temp_dir = tempfile::tempdir().unwrap();
        let _state_guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            temp_dir.path().to_string_lossy().as_ref(),
        );
        let repo = make_test_repo_path("transient-outage-budget");
        let _ = crate::daemon::unstuck_repo(&repo);

        let gitaly = anyhow::anyhow!(
            "git push failed with status exit status: 128: remote: ERROR: The git server, Gitaly, is not available at this time."
        );
        record_push_attempt_error(&repo, &gitaly);
        let info = get_stuck_push_info(&repo).expect("outage entry should exist");
        assert_eq!(info.consecutive_failures, 0);
        assert!(crate::git::classify_push_failure(&info.last_error).contains("forge-side outage"));
        // Fresh outage throttles retries (Backoff), never hot-loops.
        let now = timestamp_secs();
        assert!(matches!(
            stuck_decision(&info, now, 5, 300, None),
            StuckDecision::Backoff
        ));
        // A repeat outage still burns nothing ...
        record_push_attempt_error(&repo, &gitaly);
        assert_eq!(get_stuck_push_info(&repo).unwrap().consecutive_failures, 0);
        // ... while a genuine policy failure still counts.
        record_push_attempt_error(&repo, &anyhow::anyhow!("protected branch hook declined"));
        assert_eq!(get_stuck_push_info(&repo).unwrap().consecutive_failures, 1);

        let _ = crate::daemon::unstuck_repo(&repo);
    }

    /// REGRESSION (2026-11-01, T1.3): the gate-failure artifact is written,
    /// atomically, and names the detail a producing loop needs.
    #[test]
    fn gate_failure_artifact_is_written_atomically_and_names_the_cause() {
        let temp = tempfile::tempdir().unwrap();
        let _guard = crate::test_helpers::EnvRestorer::new(
            "XDG_STATE_HOME",
            temp.path().to_string_lossy().as_ref(),
        );
        let repo = PathBuf::from("/tmp/artifact-repo");
        let detail = "extensions/standalones/x TEST failed; logs dracon-pre-push.AbC";
        record_gate_failure_artifact(
            &repo,
            "git push returned non-zero — local pre-push hook failed",
            Some(detail),
        );
        let path = temp.path().join("dracon/gate-failures/artifact-repo.json");
        let text = std::fs::read_to_string(&path).expect("artifact must exist");
        let value: serde_json::Value = serde_json::from_str(&text).unwrap();
        assert_eq!(value["detail"], detail);
        assert_eq!(value["repo"], "/tmp/artifact-repo");
        assert!(value["observed_at"].is_number());
        // No temp file is left behind.
        let leftovers: Vec<_> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "atomic write left {leftovers:?}");
        // A missing detail writes nothing (no empty artifacts).
        let other = PathBuf::from("/tmp/artifact-repo-2");
        record_gate_failure_artifact(&other, "x", None);
        assert!(!temp
            .path()
            .join("dracon/gate-failures/artifact-repo-2.json")
            .exists());
    }

    /// REGRESSION (2026-11-01): an exhausted budget earned on a SUPERSEDED tip
    /// must not pause publication of the current one.
    ///
    /// Live incident: browser-extensions-shared burned 5 failures on commit
    /// `2cf8c70e`, whose declared bun workspaces were not yet committed, so
    /// `bun install` refused ("Workspace not found"). The daemon then added 36
    /// commits that made the snapshot installable again, yet the repo stayed
    /// paused until a manual `repair stuck-unstuck`.
    #[test]
    fn exhausted_budget_on_a_superseded_tip_does_not_pause_the_current_one() {
        let now = 10_000u64;
        let mut info = StuckRepoEntry {
            path: PathBuf::from("/tmp/superseded-tip"),
            stuck_since: 1_000,
            consecutive_failures: 5,
            last_error: "local pre-push hook failed".into(),
            last_error_at: 9_000,
            last_retry_at: 9_000,
            failed_tip: Some("aaaaaaaa".into()),
            destination_managed: false,
        };
        // Same tip: the budget still binds.
        assert_eq!(
            stuck_decision(&info, now, 5, 300, Some("aaaaaaaa")),
            StuckDecision::Exhausted
        );
        // An unknown current tip must not be assumed superseded.
        assert_eq!(
            stuck_decision(&info, now, 5, 300, None),
            StuckDecision::Exhausted
        );
        // New tip: retry immediately, with no backoff to wait out.
        assert_eq!(
            stuck_decision(&info, now, 5, 300, Some("bbbbbbbb")),
            StuckDecision::Retry
        );
        assert!(stuck_tip_is_superseded(&info, Some("bbbbbbbb")));
        assert!(!stuck_tip_is_superseded(&info, Some("aaaaaaaa")));
        // Legacy entries without a recorded tip keep the old semantics.
        info.failed_tip = None;
        assert_eq!(
            stuck_decision(&info, now, 5, 300, Some("bbbbbbbb")),
            StuckDecision::Exhausted
        );
        assert!(!stuck_tip_is_superseded(&info, Some("bbbbbbbb")));
    }

    /// v0.113.89: the per-repo gates are not global bounds. On 2026-09-27
    /// the whole dracon-platform family logged `status inspection wedged
    /// over 60s` at the same second while a hand-run `git status` on the
    /// same repos took 0.885s / 0.018s — a concurrency stampede, not 11
    /// independent hangs. These caps bound work in flight; they are NOT
    /// timeouts.
    #[test]
    fn v011389_inflight_caps_are_pinned_and_ordered() {
        // Values are pinned deliberately (a constant assertion is what
        // this replaces): a reviewer changing a cap should have to come
        // here and say why. Invariants, not tuning knobs.
        assert_eq!(
            crate::daemon::MAX_INFLIGHT_STATUS_TASKS,
            4,
            "cheap libgit2 status walks: 4 overlaps the monorepo's expensive \
             walk without stampeding a 34-repo fleet"
        );
        assert_eq!(
            crate::daemon::MAX_INFLIGHT_CLASSIFICATION_JOBS,
            1,
            "filter-aware diff retains the complete path set, so only one \
             large classification may run before MemoryHigh admission closes"
        );
        // The expensive pipeline gets fewer slots than the cheap one —
        // that relationship is carried by the two pinned values above, so
        // it needs no assertion of its own (and clippy rejects one on
        // constants anyway).
    }

    #[test]
    fn test_classification_pending_watchdog_due() {
        let now = Instant::now();
        let ago = |secs: u64| now - Duration::from_secs(secs);
        // v0.113.89: the bound is 3x the job's OWN (scaled) budget. A
        // small repo's budget is still 30s, so its 90s bound is
        // unchanged from the flat constant this replaced.
        let small = Duration::from_secs(30);
        assert!(!classification_pending_watchdog_due(ago(30), now, small));
        assert!(!classification_pending_watchdog_due(ago(89), now, small));
        assert!(classification_pending_watchdog_due(ago(90), now, small));
        assert!(classification_pending_watchdog_due(ago(3600), now, small));

        // The live incident: dracon-platform (65 modified, 25
        // age-filtered, 67.7s measured) gets a 180s budget, so the
        // watchdog must NOT kill its job at 90s — that abort was one
        // of the reasons its classification never completed.
        let big = crate::git::filter_aware_budget_secs(65);
        assert_eq!(big, Duration::from_secs(180));
        assert!(!classification_pending_watchdog_due(ago(120), now, big));
        assert!(!classification_pending_watchdog_due(ago(539), now, big));
        assert!(classification_pending_watchdog_due(ago(540), now, big));
        // ... and the bound stays under the 600s dispatch-starvation
        // paging threshold, which is why this scales per repo rather
        // than being bumped globally.
        assert!(
            (big * 3) < Duration::from_secs(600),
            "watchdog bound must stay below the 600s starvation page"
        );
    }

    // ADDED 2026-09-20 (v0.113.85, freeport 34-min stall): the
    // status pipeline had no wedge bound at all — max-1-in-flight
    // plus ready-only collect meant one hung `git status` pinned
    // its repo in status-pending with zero info-level trace.
    #[test]
    fn test_status_inspection_wedged_bound() {
        let now = Instant::now();
        let ago = |secs: u64| now - Duration::from_secs(secs);
        assert!(!status_inspection_wedged(ago(10), now));
        assert!(!status_inspection_wedged(
            ago(STATUS_TASK_TIMEOUT_SECS - 1),
            now
        ));
        assert!(status_inspection_wedged(ago(STATUS_TASK_TIMEOUT_SECS), now));
        assert!(status_inspection_wedged(ago(3600), now));
    }

    #[test]
    fn test_hold_warn_due_gates_on_sixty_seconds() {
        let now = Instant::now();
        let ago = |secs: u64| now - Duration::from_secs(secs);
        assert!(!hold_warn_due(ago(10), now));
        assert!(!hold_warn_due(ago(59), now));
        assert!(hold_warn_due(ago(60), now));
        assert!(hold_warn_due(ago(599), now));
    }

    #[test]
    fn test_warn_aging_hold_throttles_per_episode() {
        let repo = PathBuf::from("held-repo");
        let now = Instant::now();
        let mut holds = HashMap::new();
        let mut cooldowns: HashMap<String, Instant> = HashMap::new();
        // Fresh hold: silent, no throttle key.
        holds.insert(repo.clone(), ("status-pending".to_string(), now));
        warn_aging_hold(&holds, &mut cooldowns, &repo, now);
        assert!(cooldowns.is_empty(), "fresh hold must not warn");
        // Aged hold: warns once, then throttled for 5 min.
        holds.insert(
            repo.clone(),
            ("status-pending".to_string(), now - Duration::from_secs(61)),
        );
        warn_aging_hold(&holds, &mut cooldowns, &repo, now);
        assert_eq!(cooldowns.len(), 1, "aged hold must warn once");
        warn_aging_hold(&holds, &mut cooldowns, &repo, now);
        assert_eq!(cooldowns.len(), 1, "warn must throttle within cooldown");
        // Unknown repo: no hold, no warn, no key.
        warn_aging_hold(&holds, &mut cooldowns, &PathBuf::from("other-repo"), now);
        assert_eq!(cooldowns.len(), 1, "missing hold must stay silent");
    }

    #[tokio::test]
    async fn wedged_status_task_aborted_and_slot_freed() {
        // Fail-before shape (pre-0.113.85): a status task that never
        // returns pins its repo — no timeout existed, so the pending
        // reservation survived every cycle and the repo never
        // re-probed. Post-fix the sweep aborts the task and frees
        // the task. The slot stays reserved until the collector observes
        // teardown, so a delayed abort cannot overlap a replacement.
        let repo = PathBuf::from("wedged-repo");
        let now = Instant::now();
        let mut pending = HashSet::new();
        let mut spawned_at = HashMap::new();
        let mut aborts = HashMap::new();
        let handle = tokio::spawn(async {
            std::future::pending::<()>().await;
        });
        aborts.insert(repo.clone(), handle.abort_handle().into());
        pending.insert(repo.clone());
        spawned_at.insert(
            repo.clone(),
            now - Duration::from_secs(STATUS_TASK_TIMEOUT_SECS + 1),
        );
        assert!(abort_wedged_status_inspection(
            &mut pending,
            &mut spawned_at,
            &mut aborts,
            &repo,
            now
        ));
        assert!(
            pending.contains(&repo),
            "abort request must retain ownership until joined"
        );
        assert!(
            spawned_at.contains_key(&repo),
            "late normal result must keep its original age"
        );
        assert!(aborts.contains_key(&repo), "join error needs task identity");
        tokio::task::yield_now().await;
        assert!(handle.is_finished(), "wedged task must be aborted");
        let err = handle.await.unwrap_err();
        assert!(err.is_cancelled(), "abort must be typed cancellation");
    }

    #[tokio::test]
    async fn healthy_status_task_spared_by_sweep() {
        let repo = PathBuf::from("healthy-repo");
        let now = Instant::now();
        let mut pending = HashSet::new();
        let mut spawned_at = HashMap::new();
        let mut aborts = HashMap::new();
        let handle = tokio::spawn(async { 42u8 });
        aborts.insert(repo.clone(), handle.abort_handle().into());
        pending.insert(repo.clone());
        spawned_at.insert(repo.clone(), now);
        assert!(!abort_wedged_status_inspection(
            &mut pending,
            &mut spawned_at,
            &mut aborts,
            &repo,
            now
        ));
        assert!(pending.contains(&repo), "healthy slot must survive");
        assert_eq!(handle.await.unwrap(), 42u8);
    }

    #[tokio::test]
    async fn completed_status_is_collected_before_wedge_sweep() {
        let repo = PathBuf::from("completed-but-not-collected");
        let now = Instant::now();
        let task_repo = repo.clone();
        let handle: StatusJoin =
            tokio::spawn(async move { (task_repo, Ok(StatusSnapshot::empty())) });
        let mut aborts = HashMap::from([(repo.clone(), handle.abort_handle().into())]);
        let mut pending = HashSet::from([repo.clone()]);
        let mut spawned = HashMap::from([(
            repo.clone(),
            now - Duration::from_secs(STATUS_TASK_TIMEOUT_SECS + 1),
        )]);
        tokio::time::timeout(Duration::from_secs(3), async {
            while !handle.is_finished() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let mut jobs = FuturesUnordered::new();
        jobs.push(handle);
        let mut results = HashMap::new();
        collect_ready_status(
            &mut jobs,
            &mut pending,
            &mut aborts,
            &mut spawned,
            &mut results,
        );
        assert!(!abort_wedged_status_inspection(
            &mut pending,
            &mut spawned,
            &mut aborts,
            &repo,
            now
        ));
        assert!(pending.is_empty());
        assert!(spawned.is_empty());
        assert!(results.remove(&repo).unwrap().0.is_ok());
    }

    #[tokio::test]
    async fn orphan_cancelled_status_join_inserts_no_result() {
        // An unregistered orphan cannot fabricate a result or release a
        // different task's reservation. Registered cancellations are tested
        // with their retained task IDs in recovery_tests.
        use futures::stream::FuturesUnordered;
        let mut jobs: FuturesUnordered<StatusJoin> = FuturesUnordered::new();
        let mut pending = HashSet::new();
        let mut spawned_at = HashMap::new();
        let mut results = HashMap::new();
        let handle: StatusJoin = tokio::spawn(async {
            std::future::pending::<()>().await;
            unreachable!("wedged task must never complete")
        });
        handle.abort();
        jobs.push(handle);
        collect_ready_status(
            &mut jobs,
            &mut pending,
            &mut HashMap::new(),
            &mut spawned_at,
            &mut results,
        );
        tokio::task::yield_now().await;
        collect_ready_status(
            &mut jobs,
            &mut pending,
            &mut HashMap::new(),
            &mut spawned_at,
            &mut results,
        );
        assert!(results.is_empty(), "cancelled join must insert no result");
        assert!(pending.is_empty());
    }

    #[test]
    fn test_dispatch_starved_needs_dirty_and_no_dispatch() {
        let mins = Duration::from_secs;
        // Fresh dirt: never starved, dispatched or not.
        assert!(!dispatch_starved(mins(60), None));
        assert!(!dispatch_starved(mins(60), Some(mins(3600))));
        // Old dirt with a recent dispatch (steady-but-slow repo): not
        // starved. This is the ai-auto-writer case (dispatches ~1/min
        // while dirt never fully drains) — must not page.
        assert!(!dispatch_starved(mins(3600), Some(mins(60))));
        // Old dirt, never dispatched: starved (the 2026-09-18 16-min
        // dracon-platform window pages at the 10-min mark).
        assert!(dispatch_starved(mins(601), None));
        // Old dirt, last dispatch also old: starved.
        assert!(dispatch_starved(mins(3600), Some(mins(601))));
        // Boundary: exactly at threshold trips (>= semantics).
        assert!(dispatch_starved(mins(600), Some(mins(600))));
    }

    /// Starvation must not page inside the post-restart grace
    /// window (2026-09-19: fleet-wide re-inspection storm paged
    /// two repos with identical 681s ages 11 min after boot).
    #[test]
    fn test_dispatch_starved_boot_grace() {
        use crate::daemon::dispatch_starved_past_boot_grace;
        let secs = Duration::from_secs;
        assert!(!dispatch_starved_past_boot_grace(secs(0)));
        assert!(!dispatch_starved_past_boot_grace(secs(600)));
        assert!(!dispatch_starved_past_boot_grace(secs(899)));
        assert!(dispatch_starved_past_boot_grace(secs(900)));
        assert!(dispatch_starved_past_boot_grace(secs(3600)));
    }

    /// ADDED 2026-09-18 (v0.113.74, firehose fairness): the scan
    /// must collect a ready status without waiting for a slow
    /// repo's task. Fails on the pre-fix architecture (inline await
    /// = head-of-line blocking); passes with pipelined collection.
    #[tokio::test]
    async fn test_status_pipeline_collects_ready_while_slow_pending() {
        let fast_repo: PathBuf = "/tmp/fast-repo".into();
        let slow_repo: PathBuf = "/tmp/slow-repo".into();
        let mut jobs: FuturesUnordered<StatusJoin> = FuturesUnordered::new();
        let mut pending: HashSet<PathBuf> = HashSet::new();
        let mut spawned_at: HashMap<PathBuf, Instant> = HashMap::new();
        let mut results: HashMap<PathBuf, (Result<StatusSnapshot, anyhow::Error>, Instant)> =
            HashMap::new();
        let now = Instant::now();
        // Fast repo: already-finished task. Slow repo: never-resolving
        // task (stands in for a slow index/worktree inspection).
        let fast = fast_repo.clone();
        jobs.push(tokio::spawn(
            async move { (fast, Ok(StatusSnapshot::empty())) },
        ));
        pending.insert(fast_repo.clone());
        spawned_at.insert(fast_repo.clone(), now);
        let slow = slow_repo.clone();
        jobs.push(tokio::spawn(async move {
            futures::future::pending::<()>().await;
            #[allow(unreachable_code)]
            (slow, Ok(StatusSnapshot::empty()))
        }));
        pending.insert(slow_repo.clone());
        spawned_at.insert(slow_repo.clone(), now);
        // Let the spawned tasks run: the fast task completes, the slow
        // task parks on pending forever (the point of the test).
        tokio::task::yield_now().await;
        collect_ready_status(
            &mut jobs,
            &mut pending,
            &mut HashMap::new(),
            &mut spawned_at,
            &mut results,
        );
        // Fast result collected immediately; slow repo still pending
        // (its task untouched, still owned by the job set).
        assert!(results.contains_key(&fast_repo));
        assert!(!pending.contains(&fast_repo));
        assert!(!results.contains_key(&slow_repo));
        assert!(pending.contains(&slow_repo));
        assert_eq!(jobs.len(), 1);
    }

    #[test]
    fn failed_status_inspectors_yield_capacity_and_retry_at_deadline() {
        let now = Instant::now();
        let repos: Vec<PathBuf> = (0..8).map(|n| PathBuf::from(format!("repo-{n}"))).collect();
        let cooldowns: HashMap<PathBuf, Instant> = repos[..MAX_INFLIGHT_STATUS_TASKS]
            .iter()
            .map(|repo| (repo.clone(), now + STATUS_RETRY_COOLDOWN))
            .collect();
        // The four early repos all hung. Their retries cannot monopolize
        // the four slots again while later, healthy repos remain uninspected.
        let admitted: Vec<_> = repos
            .iter()
            .filter(|repo| status_retry_ready(cooldowns.get(*repo), now))
            .take(MAX_INFLIGHT_STATUS_TASKS)
            .cloned()
            .collect();
        assert_eq!(admitted, repos[4..]);
        assert!(!status_retry_ready(
            cooldowns.get(&repos[0]),
            now + STATUS_RETRY_COOLDOWN - Duration::from_nanos(1)
        ));
        assert!(status_retry_ready(
            cooldowns.get(&repos[0]),
            now + STATUS_RETRY_COOLDOWN
        ));
    }

    /// Collection retains the original spawn clock, even for snapshots
    /// older than the allowed inspection plus collection window.
    #[test]
    fn slow_status_within_execution_budget_can_make_progress() {
        let now = Instant::now();
        for secs in [0, 29, 30, 31, 45, 59, STATUS_TASK_TIMEOUT_SECS] {
            assert!(
                !status_result_is_stale(now - Duration::from_secs(secs), now),
                "successful {secs}s inspection must not be discarded solely for execution time"
            );
        }
        let max = STATUS_RESULT_MAX_AGE_SECS;
        assert!(!status_result_is_stale(
            now - Duration::from_secs(max - 1),
            now
        ));
        assert!(status_result_is_stale(now - Duration::from_secs(max), now));
        assert!(status_result_is_stale(
            now - Duration::from_secs(max + 1),
            now
        ));
    }

    #[tokio::test]
    async fn test_status_pipeline_result_carries_spawn_instant() {
        let repo: PathBuf = "/tmp/stale-repo".into();
        let mut jobs: FuturesUnordered<StatusJoin> = FuturesUnordered::new();
        let mut pending: HashSet<PathBuf> = HashSet::new();
        let mut spawned_at: HashMap<PathBuf, Instant> = HashMap::new();
        let mut results: HashMap<PathBuf, (Result<StatusSnapshot, anyhow::Error>, Instant)> =
            HashMap::new();
        let old = Instant::now() - Duration::from_secs(STATUS_RESULT_MAX_AGE_SECS + 15);
        let r = repo.clone();
        jobs.push(tokio::spawn(
            async move { (r, Ok(StatusSnapshot::empty())) },
        ));
        pending.insert(repo.clone());
        spawned_at.insert(repo.clone(), old);
        tokio::task::yield_now().await;
        collect_ready_status(
            &mut jobs,
            &mut pending,
            &mut HashMap::new(),
            &mut spawned_at,
            &mut results,
        );
        let (_, at) = results.get(&repo).unwrap();
        // Collection must not relabel an old snapshot as fresh merely
        // because the task was joined now.
        assert!(
            Instant::now().saturating_duration_since(*at)
                >= Duration::from_secs(STATUS_RESULT_MAX_AGE_SECS)
        );
        // Reservation released even for stale results (no leak).
        assert!(!pending.contains(&repo));
    }

    /// ADDED 2026-09-18 (v0.113.74, firehose fairness): backoff
    /// matrix. Streak 1 preserves the old flat 1s (no behavior
    /// change for the occasional timeout); repeat offenders scale
    /// to the 5-min cap. Fails on the pre-fix flat-1s arm.
    #[test]
    fn test_classification_backoff_secs_matrix() {
        assert_eq!(classification_backoff_secs(0), Duration::from_secs(1));
        assert_eq!(classification_backoff_secs(1), Duration::from_secs(1));
        assert_eq!(classification_backoff_secs(2), Duration::from_secs(2));
        assert_eq!(classification_backoff_secs(3), Duration::from_secs(4));
        assert_eq!(classification_backoff_secs(5), Duration::from_secs(16));
        assert_eq!(classification_backoff_secs(9), Duration::from_secs(256));
        assert_eq!(classification_backoff_secs(10), Duration::from_secs(300));
        assert_eq!(classification_backoff_secs(100), Duration::from_secs(300));
        assert_eq!(
            CLASSIFICATION_BACKOFF_CAP_SECS, 300,
            "cap is the documented 5-min bound"
        );
    }

    /// ADDED 2026-09-19 (v0.113.76, stale-result pin): a kept
    /// non-empty classification result expires past its max age so a
    /// dirty repo re-probes instead of filter-clean-skipping on a dead
    /// snapshot forever (observed live: capture-anime-girls pinned 30+
    /// min on an 815-entry snapshot whose files were already gone).
    #[test]
    fn test_classification_result_expired_matrix() {
        let now = Instant::now();
        // Fresh result: kept.
        assert!(!classification_result_expired(now, now));
        assert!(!classification_result_expired(
            now - Duration::from_secs(119),
            now
        ));
        // At and past the bound: re-probe.
        assert!(classification_result_expired(
            now - Duration::from_secs(120),
            now
        ));
        assert!(classification_result_expired(
            now - Duration::from_secs(3600),
            now
        ));
        assert_eq!(
            CLASSIFICATION_RESULT_MAX_AGE_SECS, 120,
            "120s dwarfs the 2s quiet window, trails the 600s starvation threshold"
        );
    }

    /// Pin-scenario regression: a stale non-empty result for a STILL-DIRTY
    /// repo must refresh (the spawn gate requires no result, so keeping it
    /// suppresses all future probes). A fresh result, an empty result, or
    /// a clean repo must keep the old keep-behavior.
    #[test]
    fn test_stale_result_refresh_only_when_dirty_and_expired() {
        let now = Instant::now();
        let stale = now - Duration::from_secs(3600);
        let fresh = now;
        // The exact predicate used at the staleness pass.
        let due = |non_empty: bool, is_clean: bool, taken_at: Instant| {
            non_empty && !is_clean && classification_result_expired(taken_at, now)
        };
        // Live pin: stale + non-empty + dirty -> refresh.
        assert!(due(true, false, stale));
        // Fresh stale-candidate: keep (quiet window does not churn).
        assert!(!due(true, false, fresh));
        // Empty result: keep (clean-divergence path owns it).
        assert!(!due(false, false, stale));
        // Clean repo: keep (nothing to re-probe for).
        assert!(!due(true, true, stale));
    }

    /// ADDED 2026-09-18 (v0.113.74, firehose fairness): pile-rate
    /// verdict matrix. Only a big AND net-growing pile pages, with
    /// arrival-vs-drain rates for the message.
    #[test]
    fn test_pile_alert_due_matrix() {
        // Small pile, however fast-growing: silent.
        assert!(pile_alert_due(499, 1000, 0, 3600).is_none());
        // Big pile but draining faster than arriving: silent.
        assert!(pile_alert_due(800, 100, 500, 600).is_none());
        // Big pile, balanced: silent.
        assert!(pile_alert_due(800, 200, 200, 600).is_none());
        // Window under a minute: silent (rates not yet meaningful).
        assert!(pile_alert_due(800, 50, 0, 30).is_none());
        // Big and growing: fires with per-minute rates.
        let (arr, dr) = pile_alert_due(1200, 600, 60, 600).unwrap();
        assert!((arr - 60.0).abs() < f64::EPSILON);
        assert!((dr - 6.0).abs() < f64::EPSILON);
    }

    /// ADDED 2026-09-18 (v0.113.74): window accumulation. Positive
    /// deltas feed arrival, negative feed drain, prev tracks curr.
    #[test]
    fn test_pile_watch_sample_accumulates_arrival_and_drain() {
        let repo: PathBuf = "/tmp/pile-repo".into();
        let mut watch: HashMap<PathBuf, (u64, u64, u64, Instant)> = HashMap::new();
        let now = Instant::now();
        let (c, a, d, _) = pile_watch_sample(&mut watch, &repo, 100, now);
        assert_eq!((c, a, d), (100, 0, 0));
        let (c, a, d, _) = pile_watch_sample(&mut watch, &repo, 350, now);
        assert_eq!((c, a, d), (350, 250, 0));
        let (c, a, d, _) = pile_watch_sample(&mut watch, &repo, 200, now);
        assert_eq!((c, a, d), (200, 250, 150));
    }

    #[test]
    fn test_prune_repo_liveness_drops_dead_repos() {
        let live: PathBuf = "/tmp/live-repo".into();
        let dead: PathBuf = "/tmp/dead-repo".into();
        let now = Instant::now();
        let mut holds: HashMap<PathBuf, (String, Instant)> = HashMap::new();
        holds.insert(live.clone(), ("in-flight".to_string(), now));
        holds.insert(dead.clone(), ("filter-clean".to_string(), now));
        let mut dispatches: HashMap<PathBuf, Instant> = HashMap::new();
        dispatches.insert(live.clone(), now);
        dispatches.insert(dead.clone(), now);
        let mut activity: HashMap<PathBuf, RepoActivity> = HashMap::new();
        activity.insert(
            live.clone(),
            RepoActivity {
                fingerprint: String::new(),
                changed_at: now,
                dirty_since: Some(now),
                ahead_since: None,
                ahead_count: 0,
                behind_since: None,
                mirror_consecutive_fails: HashMap::new(),
                failure_count: 0,
                remote_failures: HashMap::new(),
                ownership: None,
                ownership_at: None,
                blocked_since: None,
                unowned_since: None,
            },
        );
        prune_repo_liveness(&mut holds, &activity);
        prune_repo_liveness(&mut dispatches, &activity);
        assert!(holds.contains_key(&live));
        assert!(!holds.contains_key(&dead));
        assert!(dispatches.contains_key(&live));
        assert!(!dispatches.contains_key(&dead));
    }

    #[test]
    fn test_commit_only_idle_skip_matrix() {
        assert!(commit_only_idle_skip(true, true));
        assert!(!commit_only_idle_skip(true, false));
        assert!(!commit_only_idle_skip(false, true));
        assert!(!commit_only_idle_skip(false, false));
    }

    #[test]
    fn test_mirror_push_paused_skips_sick_reprobes_stale() {
        let now = 1_800_000_000u64;
        let fail = |consecutive: usize, ago_secs: u64| RemoteFailInfo {
            consecutive,
            last_error: "boom".to_string(),
            last_attempt_unix: now - ago_secs,
        };
        // Healthy / few failures: push every cycle.
        assert!(!mirror_push_paused_impl(&fail(0, 0), now, false));
        assert!(!mirror_push_paused_impl(&fail(2, 10), now, false));
        // 3+ failures, recent attempt: paused.
        assert!(mirror_push_paused_impl(&fail(3, 60), now, false));
        assert!(mirror_push_paused_impl(&fail(9, 899), now, false));
        // 3+ failures, last attempt 15+ min ago: re-probe due.
        assert!(!mirror_push_paused_impl(&fail(3, 900), now, false));
        assert!(!mirror_push_paused_impl(&fail(9, 3600), now, false));
        // Never attempted (synthetic guard entries): always due — the
        // guard's own exclusion governs those, not this gate.
        assert!(!mirror_push_paused_impl(
            &RemoteFailInfo {
                consecutive: 5,
                last_error: String::new(),
                last_attempt_unix: 0,
            },
            now,
            false
        ));
    }

    #[test]
    fn test_prune_expired_cooldowns_keeps_owed_backoff() {
        let now = Instant::now();
        let mut map: HashMap<PathBuf, Instant> = HashMap::new();
        map.insert("/tmp/owed".into(), now + Duration::from_secs(600));
        map.insert("/tmp/spent".into(), now - Duration::from_secs(1));
        prune_expired_cooldowns(&mut map, now);
        assert!(map.contains_key(&PathBuf::from("/tmp/owed")));
        assert!(!map.contains_key(&PathBuf::from("/tmp/spent")));
    }

    #[test]
    fn test_record_push_success_clears_entry() {
        // See `test_record_push_failure_increments_counter`
        // for the rationale on using a temp state dir.
        let temp_dir = tempfile::tempdir().unwrap();
        let _state_guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            temp_dir.path().to_string_lossy().as_ref(),
        );
        let repo = make_test_repo_path("success-clears");
        let _ = crate::daemon::unstuck_repo(&repo);

        // First record some failures
        record_push_failure(&repo, None, "err 1");
        record_push_failure(&repo, None, "err 2");
        assert!(get_stuck_push_info(&repo).is_some());

        // Now record success
        record_push_success(&repo);
        assert!(
            get_stuck_push_info(&repo).is_none(),
            "success should clear the entry"
        );
    }

    #[test]
    fn test_record_push_failure_redacts_url_credentials() {
        // Audit LOW 2026-08-11: an error message carrying a
        // credential-bearing remote URL must be redacted before it is
        // stored in the stuck-push ledger (the report HINT column
        // surfaces `last_error` verbatim).
        let temp_dir = tempfile::tempdir().unwrap();
        let _state_guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            temp_dir.path().to_string_lossy().as_ref(),
        );
        let repo = make_test_repo_path("redact-ledger");
        let _ = crate::daemon::unstuck_repo(&repo);

        record_push_failure(
            &repo,
            None,
            "fatal: unable to access 'https://user:sup3rsecret@github.com/a/b.git/': connection refused",
        );
        let info = get_stuck_push_info(&repo).expect("entry should exist");
        // D7 (2026-09-09): the ENTIRE userinfo is stripped — a bare
        // "user" may be a token.
        assert!(
            info.last_error.contains("https://github.com/a/b.git/"),
            "ledger must store the redacted URL, got: {}",
            info.last_error
        );
        assert!(
            !info.last_error.contains("sup3rsecret"),
            "ledger must NOT contain the password, got: {}",
            info.last_error
        );
        assert!(
            !info.last_error.contains("user@github.com"),
            "ledger must NOT contain the userinfo either (D7), got: {}",
            info.last_error
        );

        // Cleanup
        let _ = crate::daemon::unstuck_repo(&repo);
    }

    #[test]
    fn test_record_push_failure_returns_repo_state() {
        // See `test_record_push_failure_increments_counter`
        // for the rationale on using a temp state dir.
        let temp_dir = tempfile::tempdir().unwrap();
        let _state_guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            temp_dir.path().to_string_lossy().as_ref(),
        );
        let repo = make_test_repo_path("first-call-stuck-since");
        let _ = crate::daemon::unstuck_repo(&repo);

        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        record_push_failure(&repo, None, "first err");
        let after = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);

        let info = get_stuck_push_info(&repo).expect("entry should exist");
        assert!(
            info.stuck_since >= before && info.stuck_since <= after,
            "stuck_since should be set to current time on first failure: {} not in [{}, {}]",
            info.stuck_since,
            before,
            after
        );

        let _ = crate::daemon::unstuck_repo(&repo);
    }
}

#[cfg(test)]
mod daemon_tests {
    use super::*;

    #[test]
    fn test_stuck_repos_path_format() {
        let path = stuck_repos_path();
        assert!(path.to_string_lossy().contains(".local"));
    }

    /// Smoke test: confirm the policy field `sem_max_concurrent_sync`
    /// is wired into the daemon. This is a static check that the
    /// field exists and the default is 4 (so concurrent sync_repo
    /// calls are bounded to 4 at a time). The actual parallel
    /// dispatch is exercised by the live daemon cycle and tested
    /// in the integration suite.
    #[test]
    fn test_sem_max_concurrent_sync_default_is_four() {
        use crate::policy::default_sem_max_concurrent_sync;
        assert_eq!(default_sem_max_concurrent_sync(), 4);
    }

    /// ADDED 2026-10-03 (audit R4-SC-03): the daemon enforces
    /// `sem_max_concurrent_sync` via a life-long semaphore; a
    /// zero config must clamp to 1 (zero permits would wedge
    /// every worker forever).
    #[test]
    fn test_sync_concurrency_limit_clamps_zero() {
        let mut policy = SyncPolicy::default();
        // Bare Default gives 0 (real loads get 4 from the serde
        // default fn) — the clamp is what keeps that safe.
        assert_eq!(policy.sem_max_concurrent_sync, 0);
        assert_eq!(sync_concurrency_limit(&policy), 1);
        policy.sem_max_concurrent_sync = 8;
        assert_eq!(sync_concurrency_limit(&policy), 8);
    }

    #[test]
    fn test_stuck_repos_path_format_full() {
        let path = stuck_repos_path();
        assert!(path
            .to_string_lossy()
            .contains("dracon-sync-stuck-push-repos.json"));
    }

    /// Unit test for the no-redispatch invariant: a repo with an
    /// in-flight `sync_repo` task is NOT re-dispatched. The
    /// `in_flight: HashSet<PathBuf>` is consulted by the COLLECT
    /// phase's eligibility check. This test verifies the
    /// invariant by simulating the data structure: a repo inserted
    /// into `in_flight` is "skipped" in the next cycle's
    /// eligibility check, and only after removal from
    /// `in_flight` is the repo eligible again.
    #[test]
    fn test_no_redispatch_invariant() {
        use std::path::PathBuf;
        let mut in_flight: std::collections::HashSet<PathBuf> = std::collections::HashSet::new();
        let repo = PathBuf::from("/tmp/test-repo");

        // Initially, the repo is NOT in flight and IS eligible.
        assert!(!in_flight.contains(&repo));

        // Dispatch: insert into in_flight. Now the repo is NOT
        // eligible for re-dispatch in the next cycle.
        in_flight.insert(repo.clone());
        assert!(in_flight.contains(&repo));

        // The apply phase removes the repo from in_flight when
        // the task completes. After removal, the repo is
        // eligible again.
        in_flight.remove(&repo);
        assert!(!in_flight.contains(&repo));

        // Verify the set can hold multiple repos concurrently
        // (the daemon processes up to `sem_max_concurrent_sync`
        // repos in parallel).
        let repo2 = PathBuf::from("/tmp/test-repo-2");
        let repo3 = PathBuf::from("/tmp/test-repo-3");
        in_flight.insert(repo.clone());
        in_flight.insert(repo2.clone());
        in_flight.insert(repo3.clone());
        assert_eq!(in_flight.len(), 3);

        // Removing one repo does not affect the others.
        in_flight.remove(&repo2);
        assert_eq!(in_flight.len(), 2);
        assert!(in_flight.contains(&repo));
        assert!(!in_flight.contains(&repo2));
        assert!(in_flight.contains(&repo3));
    }

    /// A trailing-drain boundary is not permission to replace a live worker.
    /// Only an observed completion releases its reservation and age records.
    #[test]
    fn test_trailing_drain_retains_unfinished_owners() {
        let done = PathBuf::from("done");
        let live = PathBuf::from("still-running");
        let mut in_flight = HashSet::from([done.clone(), live.clone()]);
        let mut dispatched = in_flight.clone();
        let mut ages = HashMap::from([
            (done.clone(), Instant::now()),
            (live.clone(), Instant::now()),
        ]);
        release_sync_owner(
            &done,
            &mut in_flight,
            &mut HashMap::new(),
            &mut dispatched,
            &mut ages,
        );
        assert_eq!(in_flight, HashSet::from([live.clone()]));
        assert_eq!(dispatched, HashSet::from([live.clone()]));
        assert_eq!(ages.len(), 1);
        assert!(!reserve_sync(&mut in_flight, &live));
    }

    /// Regression test for R4-SC-17: the trailing-drain seed holds
    /// ONLY this cycle's drained repos — previous cycles'
    /// detached-registry leftovers lingering in `in_flight` must not
    /// inflate the "still running" count. `drained_repo_set` takes
    /// only `to_sync`, so staleness cannot enter by construction;
    /// this test pins that contract (reverting production to
    /// `in_flight.clone()` orphans the helper → dead_code failure).
    #[test]
    fn test_trailing_drain_seed_excludes_previous_cycle_pending() {
        use std::path::PathBuf;
        let stale = PathBuf::from("/tmp/stale-repo");
        let fresh_a = PathBuf::from("/tmp/fresh-repo-a");
        let fresh_b = PathBuf::from("/tmp/fresh-repo-b");
        // Previous cycle's detached leftover still in flight…
        let in_flight: std::collections::HashSet<PathBuf> = [stale.clone()].into_iter().collect();
        // …while this cycle drains two fresh repos (handle type is
        // generic — the seed only reads repo paths).
        let to_sync: Vec<(PathBuf, u8)> = vec![(fresh_a.clone(), 0), (fresh_b.clone(), 0)];
        let seed = super::drained_repo_set(&to_sync);
        assert_eq!(seed.len(), 2, "seed must hold exactly this cycle's drain");
        assert!(seed.contains(&fresh_a) && seed.contains(&fresh_b));
        assert!(
            !seed.contains(&stale),
            "previous-cycle in_flight leftover must not inflate the count (in_flight={in_flight:?})"
        );
        // Empty drain (quiet cycle with only detached pending) seeds empty.
        let empty: Vec<(PathBuf, u8)> = Vec::new();
        assert!(super::drained_repo_set(&empty).is_empty());
    }

    #[test]
    fn test_load_stuck_push_repos_nonexistent() {
        let temp_dir = tempfile::tempdir().unwrap();
        let _guard = crate::test_helpers::EnvRestorer::new(
            "DRACON_SYNC_STATE_DIR",
            temp_dir.path().to_string_lossy().as_ref(),
        );
        let repos = load_stuck_push_repos();
        assert!(repos.is_empty());
    }

    #[test]
    fn test_unstuck_repo_nonexistent() {
        let result = unstuck_repo(Path::new("/nonexistent/path"));
        assert!(!result);
    }

    #[test]
    fn test_list_stuck_repos_empty() {
        list_stuck_repos();
    }

    #[test]
    fn test_is_repo_stuck_false() {
        assert!(!is_repo_stuck(Path::new("/nonexistent/path")));
    }

    #[test]
    fn test_stuck_repos_path_home() {
        let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
        let expected_base = home.join(".local").join("state").join("dracon");
        let path = stuck_repos_path();
        assert!(path.starts_with(expected_base));
    }

    #[test]
    fn test_skips_nonexistent_repo() {
        // If a repo is deleted between discovery and processing, the daemon
        // should skip it gracefully rather than panicking or erroring.
        use crate::git::discover_git_repos;
        use crate::policy::SyncPolicy;

        let policy = SyncPolicy::default();
        let excluded = crate::exclude::excluded_dir_names_set(&policy);

        // Nonexistent repo should not be discovered
        let repos = discover_git_repos(&[PathBuf::from("/nonexistent/path")], &excluded, &[], None);
        assert!(repos.is_empty(), "should not discover nonexistent paths");
    }

    #[test]
    fn test_is_repo_ready_nonexistent_path() {
        // is_repo_ready should return false for a repo path that doesn't exist
        assert!(!is_repo_ready(Path::new("/nonexistent/repo")));
    }

    #[test]
    fn test_policy_clone_at_repo_iteration() {
        // Verifies that a cloned SyncPolicy is an independent snapshot:
        // each repo iteration should clone the policy to avoid race conditions
        // from mid-cycle policy reloads (e.g., SIGHUP).
        use crate::policy::SyncPolicy;

        let policy = SyncPolicy::default();
        let cloned = policy.clone();

        // Debug format should match — same field values
        assert_eq!(format!("{:?}", policy), format!("{:?}", cloned));

        // Verify key fields are carried over
        assert_eq!(policy.auto_commit, cloned.auto_commit);
        assert_eq!(policy.auto_pull, cloned.auto_pull);
        assert_eq!(policy.auto_push, cloned.auto_push);
        assert_eq!(policy.pulse_interval_secs, cloned.pulse_interval_secs);
        assert_eq!(policy.push_retries, cloned.push_retries);
        assert_eq!(policy.max_stage_file_bytes, cloned.max_stage_file_bytes);
    }

    #[tokio::test]
    async fn test_get_status_refreshes_index() {
        // Verify that get_status() calls git update-index --refresh
        // by checking that a newly created repo returns correct status.
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("test-repo");

        // Initialize repo with a commit
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .arg(&repo)
            .status()
            .unwrap();
        std::fs::write(repo.join("file.txt"), "content").unwrap();
        crate::git::git_cmd()
            .args(["-C", repo.to_str().unwrap(), "add", "."])
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args([
                "-C",
                repo.to_str().unwrap(),
                "commit",
                "-m",
                "init",
                "--no-verify",
            ])
            .status()
            .unwrap();

        // Get status should work and return clean repo with ahead=0
        let svc = GitService::new(&repo).unwrap();
        let status = svc.get_status().await.unwrap();
        assert!(status.is_clean, "repo should be clean");
        assert_eq!(status.ahead, 0, "ahead should be 0");
        assert_eq!(status.branch, "main");
    }

    #[tokio::test]
    async fn test_get_status_detects_unpushed_commits() {
        // Verify that get_status() correctly detects unpushed commits
        // after git update-index --refresh.
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("test-repo");

        // Initialize repo with remote
        crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .arg(&repo)
            .status()
            .unwrap();
        let remote = tmp.path().join("remote.git");
        crate::git::git_cmd()
            .args(["init", "--bare", "-q"])
            .arg(&remote)
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args([
                "-C",
                repo.to_str().unwrap(),
                "remote",
                "add",
                "origin",
                remote.to_str().unwrap(),
            ])
            .status()
            .unwrap();

        // Initial commit and push
        std::fs::write(repo.join("file.txt"), "v1").unwrap();
        crate::git::git_cmd()
            .args(["-C", repo.to_str().unwrap(), "add", "."])
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args([
                "-C",
                repo.to_str().unwrap(),
                "commit",
                "-m",
                "init",
                "--no-verify",
            ])
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args(["-C", repo.to_str().unwrap(), "push", "-u", "origin", "main"])
            .status()
            .unwrap();

        // Unpushed commit
        std::fs::write(repo.join("file.txt"), "v2").unwrap();
        crate::git::git_cmd()
            .args(["-C", repo.to_str().unwrap(), "add", "."])
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args([
                "-C",
                repo.to_str().unwrap(),
                "commit",
                "-m",
                "unpushed",
                "--no-verify",
            ])
            .status()
            .unwrap();

        let svc = GitService::new(&repo).unwrap();
        let status = svc.get_status().await.unwrap();
        assert_eq!(status.ahead, 1, "should detect 1 unpushed commit");
        assert!(
            !status.is_clean || status.ahead > 0,
            "repo should not be fully synced"
        );
    }

    #[tokio::test]
    async fn test_get_status_after_push() {
        // Verify that get_status() returns ahead=0 after pushing,
        // confirming git update-index --refresh works correctly.
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("test-repo");

        crate::git::git_cmd()
            .args(["init", "-q", "-b", "main"])
            .arg(&repo)
            .status()
            .unwrap();
        let remote = tmp.path().join("remote.git");
        crate::git::git_cmd()
            .args(["init", "--bare", "-q"])
            .arg(&remote)
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args([
                "-C",
                repo.to_str().unwrap(),
                "remote",
                "add",
                "origin",
                remote.to_str().unwrap(),
            ])
            .status()
            .unwrap();

        // Initial commit and push
        std::fs::write(repo.join("file.txt"), "v1").unwrap();
        crate::git::git_cmd()
            .args(["-C", repo.to_str().unwrap(), "add", "."])
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args([
                "-C",
                repo.to_str().unwrap(),
                "commit",
                "-m",
                "init",
                "--no-verify",
            ])
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args(["-C", repo.to_str().unwrap(), "push", "-u", "origin", "main"])
            .status()
            .unwrap();

        // Create and push another commit
        std::fs::write(repo.join("file.txt"), "v2").unwrap();
        crate::git::git_cmd()
            .args(["-C", repo.to_str().unwrap(), "add", "."])
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args([
                "-C",
                repo.to_str().unwrap(),
                "commit",
                "-m",
                "second",
                "--no-verify",
            ])
            .status()
            .unwrap();
        crate::git::git_cmd()
            .args(["-C", repo.to_str().unwrap(), "push"])
            .status()
            .unwrap();

        let svc = GitService::new(&repo).unwrap();
        let status = svc.get_status().await.unwrap();
        assert_eq!(status.ahead, 0, "ahead should be 0 after push");
        assert!(status.is_clean, "repo should be clean after push");
    }
}

fn stuck_repos_path() -> PathBuf {
    if let Ok(state_dir) = std::env::var("DRACON_SYNC_STATE_DIR") {
        if !state_dir.is_empty() {
            return PathBuf::from(state_dir).join("dracon-sync-stuck-push-repos.json");
        }
    }
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".local")
        .join("state")
        .join("dracon")
        .join("dracon-sync-stuck-push-repos.json")
}

// v0.113.69: pub(crate) so the sync-layer commit-only regression test
// can assert the stuck ledger is untouched (was private; the only
// other readers are daemon-internal).
pub(crate) fn load_stuck_push_repos() -> HashMap<PathBuf, StuckRepoEntry> {
    let path = stuck_repos_path();
    if !path.exists() {
        return HashMap::new();
    }
    let content = match std::fs::read_to_string(&path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("⚠️ failed reading stuck repos ({}): {}", path.display(), e);
            return HashMap::new();
        }
    };
    let entries: Vec<StuckRepoEntry> = serde_json::from_str(&content).unwrap_or_else(|e| {
        eprintln!("⚠️ failed parsing stuck repos ({}): {}", path.display(), e);
        Vec::new()
    });
    let now = timestamp_secs();
    let cutoff = now.saturating_sub(STUCK_REPO_EXPIRY_SECS);
    entries
        .into_iter()
        .filter(|e| e.stuck_since > cutoff)
        .map(|e| (e.path.clone(), e))
        .collect()
}

// ── Tests for the commit-interval default ──
// (R3-L15 removed the settling knobs; only min_commit_interval_secs remains.)

/// Verify the commit-interval default stays 5s. A regression here
/// would change the user-visible auto-commit pacing.
#[test]
fn test_min_commit_interval_default_is_5() {
    use crate::policy::default_min_commit_interval_secs;
    assert_eq!(default_min_commit_interval_secs(), 5);
}

// ── stale-dirty pile-up alert (v0.113.42) ──

/// The pile-up alert must only fire when the OLDEST committable
/// change is older than the threshold, and the per-repo cooldown
/// must throttle re-alerts. Threshold 0 disables the alert.
#[test]
fn test_stale_dirty_alert_due_throttle_and_disable() {
    use crate::daemon::stale_dirty_alert_due;
    let mut cooldowns = HashMap::new();
    let mut streaks = HashMap::new();
    let repo = PathBuf::from("/tmp/test-repo");
    // Below threshold → never fires, no streak armed.
    assert!(!stale_dirty_alert_due(
        &repo,
        90,
        600,
        &mut cooldowns,
        &mut streaks
    ));
    assert!(!streaks.contains_key(&format!("stale-dirty-{}", repo.display())));
    // Over threshold → fires, streak starts.
    assert!(stale_dirty_alert_due(
        &repo,
        601,
        600,
        &mut cooldowns,
        &mut streaks
    ));
    // Re-alert within the (escalated) cooldown → throttled.
    assert!(!stale_dirty_alert_due(
        &repo,
        3600,
        600,
        &mut cooldowns,
        &mut streaks
    ));
    // Disabled (0) → never, even far over the threshold.
    let mut c2 = HashMap::new();
    let mut s2 = HashMap::new();
    assert!(!stale_dirty_alert_due(&repo, 3600, 0, &mut c2, &mut s2));
    // Different repo → independent cooldown.
    let repo2 = PathBuf::from("/tmp/other-repo");
    assert!(stale_dirty_alert_due(
        &repo2,
        601,
        600,
        &mut cooldowns,
        &mut streaks
    ));
    // Condition cleared (back under threshold) → streak resets so
    // the next incident pages promptly instead of backed-off.
    assert!(!stale_dirty_alert_due(
        &repo,
        90,
        600,
        &mut cooldowns,
        &mut streaks
    ));
    assert!(
        !streaks.contains_key(&format!("stale-dirty-{}", repo.display())),
        "cleared condition must reset the streak"
    );
}

/// Escalation math: base on the first consecutive fire, doubling
/// per consecutive fire, capped. v0.113.77.
#[test]
fn test_escalating_cooldown_matrix() {
    use crate::daemon::escalating_cooldown;
    use std::time::Duration;
    assert_eq!(
        escalating_cooldown(Duration::from_secs(30), 1, Duration::from_secs(100)),
        Duration::from_secs(30)
    );
    assert_eq!(
        escalating_cooldown(Duration::from_secs(30), 2, Duration::from_secs(100)),
        Duration::from_secs(60)
    );
    assert_eq!(
        escalating_cooldown(Duration::from_secs(30), 3, Duration::from_secs(100)),
        Duration::from_secs(100)
    );
    assert_eq!(
        escalating_cooldown(Duration::from_secs(30), 9, Duration::from_secs(100)),
        Duration::from_secs(100)
    );
    // Production shape: 30m → 1h → 2h → 4h → 8h cap.
    let cap = Duration::from_secs(28_800);
    let seq: Vec<u64> = (1..=6)
        .map(|n| escalating_cooldown(Duration::from_secs(1800), n, cap).as_secs())
        .collect();
    assert_eq!(seq, vec![1800, 3600, 7200, 14400, 28800, 28800]);
}

/// The escalating throttle: consecutive fires advance the streak
/// (even across expired cooldowns), an active cooldown suppresses
/// without touching the streak, and reset restores base cadence.
#[test]
fn test_notify_throttled_escalating_streak_and_reset() {
    use crate::daemon::{notify_throttled_escalating, reset_notify_streak};
    use std::time::{Duration, Instant};
    let mut cooldowns: HashMap<String, Instant> = HashMap::new();
    let mut streaks: HashMap<String, usize> = HashMap::new();
    let key = "stale-dirty-/tmp/r";
    // First fire → true, streak 1.
    assert!(notify_throttled_escalating(
        &mut cooldowns,
        &mut streaks,
        key,
        Duration::from_secs(60),
        Duration::from_secs(3600)
    ));
    assert_eq!(streaks.get(key), Some(&1));
    // Active cooldown → suppressed, streak untouched.
    assert!(!notify_throttled_escalating(
        &mut cooldowns,
        &mut streaks,
        key,
        Duration::from_secs(60),
        Duration::from_secs(3600)
    ));
    assert_eq!(streaks.get(key), Some(&1));
    // Expire the cooldown manually → fires again, streak 2.
    cooldowns.insert(key.to_string(), Instant::now());
    assert!(notify_throttled_escalating(
        &mut cooldowns,
        &mut streaks,
        key,
        Duration::from_secs(60),
        Duration::from_secs(3600)
    ));
    assert_eq!(streaks.get(key), Some(&2));
    // Reset (condition cleared) → next fire starts back at streak 1.
    reset_notify_streak(&mut streaks, key);
    cooldowns.insert(key.to_string(), Instant::now());
    assert!(notify_throttled_escalating(
        &mut cooldowns,
        &mut streaks,
        key,
        Duration::from_secs(60),
        Duration::from_secs(3600)
    ));
    assert_eq!(streaks.get(key), Some(&1));
}

/// Persisted throttle state round-trips live entries, drops
/// expired deadlines and orphan streaks, and fails open on
/// garbage. v0.113.79 (restart must not re-arm throttled alerts).
#[test]
fn test_notify_state_round_trip_and_expiry() {
    use crate::daemon::{build_notify_state_json, parse_notify_state};
    use std::time::{Duration, Instant};
    let now = Instant::now();
    let mut cds: HashMap<String, Instant> = HashMap::new();
    cds.insert("a".to_string(), now + Duration::from_secs(3600));
    cds.insert("dead".to_string(), now);
    let mut sts: HashMap<String, usize> = HashMap::new();
    sts.insert("a".to_string(), 2);
    sts.insert("orphan".to_string(), 5);
    let raw = build_notify_state_json(&cds, &sts, 1_000_000, now);
    let (cds2, sts2) = parse_notify_state(&raw, 1_000_000, now);
    assert_eq!(cds2.len(), 1);
    assert!(cds2.contains_key("a"));
    assert_eq!(sts2.get("a"), Some(&2));
    assert!(!sts2.contains_key("orphan"));
    assert!(parse_notify_state("not json", 0, now).0.is_empty());
    let (cds3, sts3) = parse_notify_state(&raw, 1_000_000 + 7200, now);
    assert!(cds3.is_empty());
    assert!(sts3.is_empty());
}

/// The age computation must be mtime-based (oldest file wins),
/// skip `Deleted` entries (no worktree mtime) and skip oversized
/// files (never staged, so they must not trigger pile-up alerts).
#[tokio::test]
async fn test_oldest_dirty_change_secs_core_mtime_based() {
    use crate::daemon::oldest_dirty_change_secs_core;
    use dracon_git::types::{DiffFile, FileStatus};
    use std::fs::File;
    use std::time::{Duration as StdDuration, SystemTime};
    let dir = std::env::temp_dir().join(format!(
        "dracon-sync-stale-dirty-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let old_path = dir.join("old.txt");
    let new_path = dir.join("new.txt");
    std::fs::write(&old_path, b"old").unwrap();
    std::fs::write(&new_path, b"new").unwrap();
    // old.txt's mtime sits 120s in the past; new.txt stays "now".
    let past = SystemTime::now() - StdDuration::from_secs(120);
    File::options()
        .write(true)
        .open(&old_path)
        .unwrap()
        .set_modified(past)
        .unwrap();
    let entries = vec![
        DiffFile::new(PathBuf::from("old.txt"), FileStatus::Modified),
        DiffFile::new(PathBuf::from("new.txt"), FileStatus::Added),
    ];
    let names = crate::exclude::excluded_dir_names_set(&crate::policy::test_sync_policy());
    let (age, count, oldest_rel, _) =
        oldest_dirty_change_secs_core(&dir, &entries, &names, &[], 100_000_000, &[])
            .await
            .unwrap();
    assert_eq!(oldest_rel, PathBuf::from("old.txt"));
    // The oldest file (old.txt) drives the age; tolerate skew.
    assert!((110..=130).contains(&age), "expected ~120s, got {age}");
    assert_eq!(count, 2, "both stageable files must be counted");
    // Deletions have no mtime → no age → None (caller stays silent).
    let del = vec![DiffFile::new(PathBuf::from("old.txt"), FileStatus::Deleted)];
    assert_eq!(
        oldest_dirty_change_secs_core(&dir, &del, &names, &[], 100_000_000, &[]).await,
        None
    );
    // Oversized files are never staged → excluded from aging.
    let big = vec![DiffFile::new(PathBuf::from("new.txt"), FileStatus::Added)];
    assert_eq!(
        oldest_dirty_change_secs_core(&dir, &big, &names, &[], 1, &[]).await,
        None
    );
    // Excluded patterns → not committable → no age.
    assert_eq!(
        oldest_dirty_change_secs_core(
            &dir,
            &entries,
            &names,
            &[],
            100_000_000,
            &["*.txt".to_string()],
        )
        .await,
        None
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Same-entry persistence gate: the same oldest entry across
/// evaluations persists its window; rotation or mtime change
/// resets; unknown repos start fresh. v0.113.80.
#[test]
fn test_stale_entry_persisted_matrix() {
    use crate::daemon::stale_entry_persisted;
    use std::time::Instant;
    let mut seen: HashMap<PathBuf, (PathBuf, u64, Instant)> = HashMap::new();
    let repo = PathBuf::from("/tmp/r");
    let a = PathBuf::from("a.txt");
    let b = PathBuf::from("b.txt");
    // First sight → None (fresh, caller stays silent).
    assert!(stale_entry_persisted(&mut seen, &repo, &a, 100, Instant::now()).is_none());
    // Same entry again → Some (window persists).
    assert!(stale_entry_persisted(&mut seen, &repo, &a, 100, Instant::now()).is_some());
    // Rotation to another path → None (new incident).
    assert!(stale_entry_persisted(&mut seen, &repo, &b, 200, Instant::now()).is_none());
    // Same path, new mtime (re-edited) → None.
    assert!(stale_entry_persisted(&mut seen, &repo, &b, 201, Instant::now()).is_none());
    // Other repos are independent.
    let repo2 = PathBuf::from("/tmp/r2");
    assert!(stale_entry_persisted(&mut seen, &repo2, &a, 100, Instant::now()).is_none());
    assert!(stale_entry_persisted(&mut seen, &repo, &b, 201, Instant::now()).is_some());
}

/// Submodule entries must be aged by the parent's last gitlink
/// update, not by the submodule DIRECTORY's mtime (which only
/// moves on file create/delete inside, so it fabricates huge
/// ages for healthy, actively-committing submodules). v0.113.45.
#[tokio::test]
async fn test_oldest_dirty_change_secs_core_submodule_uses_gitlink_age() {
    use crate::daemon::oldest_dirty_change_secs_core;
    use dracon_git::types::{DiffFile, FileStatus};
    use std::time::SystemTime;
    let td = tempfile::tempdir().unwrap();
    let parent = td.path().join("parent");
    std::fs::create_dir_all(&parent).unwrap();
    let git_c = |repo: &std::path::Path, args: &[&str]| {
        std::process::Command::new("git")
            .arg("-C")
            .arg(repo)
            .args(args)
            .output()
            .unwrap()
    };
    let init_repo = |repo: &std::path::Path| {
        git_c(repo, &["init", "-q", "-b", "main"]);
        git_c(repo, &["config", "user.email", "t@t"]);
        git_c(repo, &["config", "user.name", "t"]);
        // Global warden hooks reject non-hardened temp repos.
        git_c(repo, &["config", "core.hooksPath", "/dev/null"]);
    };
    init_repo(&parent);

    // Real nested submodule.
    let sub = parent.join("sub");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(sub.join("f.txt"), b"x").unwrap();
    init_repo(&sub);
    git_c(&sub, &["add", "."]);
    git_c(&sub, &["commit", "-q", "-m", "init"]);

    // Register the gitlink in the parent with a BACKDATED commit:
    // the parent last absorbed submodule work 300s ago.
    git_c(&parent, &["add", "sub"]);
    let past_secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs()
        .saturating_sub(300);
    std::process::Command::new("git")
        .arg("-C")
        .arg(&parent)
        .env("GIT_COMMITTER_DATE", format!("@{past_secs}"))
        .args(["commit", "-q", "-m", "register sub"])
        .output()
        .unwrap();

    // Sanity: the submodule dir mtime is NOW (just created) — any
    // dir-mtime-based aging would report ~0s. Only the gitlink
    // absorption age (300s) is meaningful.
    let dir_age = SystemTime::now()
        .duration_since(std::fs::metadata(&sub).unwrap().modified().unwrap())
        .unwrap()
        .as_secs();
    assert!(dir_age < 30, "test precondition: dir mtime must be fresh");

    // Make the submodule advance past the parent's gitlink — the
    // committable state the alert exists for. (A synced gitlink
    // is correctly filtered as not-committable by
    // `should_stage_entry`.)
    std::fs::write(sub.join("g.txt"), b"y").unwrap();
    git_c(&sub, &["add", "."]);
    git_c(&sub, &["commit", "-q", "-m", "advance"]);

    let entries = vec![DiffFile::new(PathBuf::from("sub"), FileStatus::Modified)];
    let names = crate::exclude::excluded_dir_names_set(&crate::policy::test_sync_policy());
    let (age, count, oldest_rel, _) =
        oldest_dirty_change_secs_core(&parent, &entries, &names, &[], 100_000_000, &[])
            .await
            .unwrap();
    assert_eq!(oldest_rel, PathBuf::from("sub"));
    assert!(
        (260..=340).contains(&age),
        "expected gitlink age ~300s (not dir mtime ~0s), got {age}"
    );
    assert_eq!(count, 1);
}

/// A never-committed nested standalone repo (dir with `.git`, no
/// parent history) must NOT age the parent's pile-up alert: the
/// worker never absorbs it, so paging on its dir mtime spams
/// forever (observed live: `.dracon/convos/` paged a 70h pile-up
/// every 30 min). Tracked submodules keep gitlink-age behavior
/// (previous test). v0.113.77.
#[tokio::test]
async fn test_oldest_dirty_change_secs_core_skips_never_committed_nested_repo() {
    use crate::daemon::oldest_dirty_change_secs_core;
    use dracon_git::types::{DiffFile, FileStatus};
    use std::fs::File;
    use std::time::{Duration as StdDuration, SystemTime};
    let td = tempfile::tempdir().unwrap();
    // Plain tempdir parent: NOT a git repo, mirroring "no parent
    // history for this path" (`git log -- <path>` fails).
    let parent = td.path();
    // Nested standalone repo with ANCIENT content — if counted,
    // the age would be huge; the fix must skip it entirely.
    let nested = parent.join("nested");
    std::fs::create_dir_all(nested.join(".git")).unwrap();
    let old_file = nested.join("old-notes.md");
    std::fs::write(&old_file, b"stale").unwrap();
    let past = SystemTime::now() - StdDuration::from_secs(250_000);
    File::options()
        .write(true)
        .open(&old_file)
        .unwrap()
        .set_modified(past)
        .unwrap();
    let entries = vec![DiffFile::new(PathBuf::from("nested"), FileStatus::Added)];
    let names = crate::exclude::excluded_dir_names_set(&crate::policy::test_sync_policy());
    assert_eq!(
        oldest_dirty_change_secs_core(parent, &entries, &names, &[], 100_000_000, &[]).await,
        None,
        "never-committed nested repo must not age the parent alert"
    );
    // Control: a plain old file alongside is still counted.
    let top = parent.join("top.txt");
    std::fs::write(&top, b"t").unwrap();
    File::options()
        .write(true)
        .open(&top)
        .unwrap()
        .set_modified(past)
        .unwrap();
    let entries2 = vec![
        DiffFile::new(PathBuf::from("nested"), FileStatus::Added),
        DiffFile::new(PathBuf::from("top.txt"), FileStatus::Modified),
    ];
    let (age, count, oldest_rel, _) =
        oldest_dirty_change_secs_core(parent, &entries2, &names, &[], 100_000_000, &[])
            .await
            .unwrap();
    assert_eq!(oldest_rel, PathBuf::from("top.txt"));
    assert!(age > 249_000, "plain old file must still age, got {age}");
    assert_eq!(
        count, 1,
        "only the stageable file counts, not the nested repo"
    );
}

/// The policy knob must default to 600 and round-trip through
/// TOML on both the global policy and the per-repo override.
#[test]
fn test_stale_dirty_alert_policy_default_and_serde() {
    use crate::policy::{RepoPolicyOverride, SyncPolicy};
    assert_eq!(crate::policy::default_stale_dirty_alert_secs(), 600);
    assert_eq!(
        crate::policy::test_sync_policy().stale_dirty_alert_secs,
        600
    );
    let parsed: SyncPolicy = toml::from_str("stale_dirty_alert_secs = 120\n").unwrap();
    assert_eq!(parsed.stale_dirty_alert_secs, 120);
    let disabled: SyncPolicy = toml::from_str("stale_dirty_alert_secs = 0\n").unwrap();
    assert_eq!(disabled.stale_dirty_alert_secs, 0);
    let over: RepoPolicyOverride = toml::from_str("stale_dirty_alert_secs = 900\n").unwrap();
    assert_eq!(over.stale_dirty_alert_secs, Some(900));
}

/// Verify `auto_skip_unowned` defaults to `true` (safety
/// first). A regression here would silently disable the
/// ownership safety guard rail.
#[test]
fn test_auto_skip_unowned_default_is_true() {
    use crate::policy::default_true;
    assert!(default_true());
}

// ---- sustained_threshold_met (v0.112.37) ----

/// The sustained-state notification thresholds (ahead/behind/
/// blocked/unowned) must fire only after the threshold elapses,
/// and never when the timestamp is unset.
#[test]
fn test_sustained_threshold_met() {
    let now = Instant::now();
    let threshold = Duration::from_secs(1800);
    // Unset → never fires.
    assert!(!sustained_threshold_met(None, now, threshold));
    // Just set → not yet.
    assert!(!sustained_threshold_met(Some(now), now, threshold));
    // Before threshold → no.
    assert!(!sustained_threshold_met(
        Some(now - Duration::from_secs(60)),
        now,
        threshold
    ));
    // At/over threshold → fires.
    assert!(sustained_threshold_met(
        Some(now - Duration::from_secs(1800)),
        now,
        threshold
    ));
    assert!(sustained_threshold_met(
        Some(now - Duration::from_secs(7200)),
        now,
        threshold
    ));
}

// ---- ownership_needs_redetect TTL (v0.112.31, audit H1/F0.2) ----

/// The ownership verdict must (a) compute when never classified,
/// (b) stay STICKY when Owned (a transient git error must not
/// flip a good repo into skip mode), (c) re-detect an
/// Unowned/Unknown verdict after the TTL (the regression: pre-fix
/// the verdict was cached forever and operator remediation was
/// invisible until restart/SIGHUP).
#[test]
fn test_ownership_needs_redetect_ttl() {
    use crate::ownership::OwnershipReport;
    let ttl = Duration::from_secs(600);
    let now = Instant::now();

    // (a) never classified → detect.
    assert!(ownership_needs_redetect(&None, None, now, ttl));

    // (b) Owned verdict → sticky forever, even past TTL.
    let owned = Some(OwnershipReport::Owned {
        reason: "trusted_email".to_string(),
    });
    assert!(!ownership_needs_redetect(&owned, None, now, ttl));
    assert!(!ownership_needs_redetect(
        &owned,
        Some(now - Duration::from_secs(86_400)),
        now,
        ttl
    ));

    // (c) Unowned verdict: fresh → keep cached; past TTL → re-detect.
    let unowned = Some(OwnershipReport::Unowned {
        reason: "untrusted_email".to_string(),
        detail: "x".to_string(),
    });
    assert!(!ownership_needs_redetect(
        &unowned,
        Some(now - Duration::from_secs(60)),
        now,
        ttl
    ));
    assert!(ownership_needs_redetect(
        &unowned,
        Some(now - Duration::from_secs(601)),
        now,
        ttl
    ));
    // Unowned with missing timestamp → detect (defensive).
    assert!(ownership_needs_redetect(&unowned, None, now, ttl));

    // Unknown verdict follows the same TTL path.
    let unknown = Some(OwnershipReport::Unknown {
        detail: "no signals".to_string(),
    });
    assert!(ownership_needs_redetect(
        &unknown,
        Some(now - Duration::from_secs(601)),
        now,
        ttl
    ));
}

/// R3-L14: stale Owned verdicts revalidate past the TTL (the push
/// path must not trust origin/identity forever); fresh Owned, all
/// negatives (handled by `ownership_needs_redetect`), and
/// never-classified (handled by the detect arm) stay out.
#[test]
fn test_ownership_owned_needs_revalidate_ttl() {
    use crate::ownership::OwnershipReport;
    let ttl = Duration::from_secs(600);
    let now = Instant::now();
    let owned = Some(OwnershipReport::Owned {
        reason: "trusted_email".to_string(),
    });
    assert!(ownership_owned_needs_revalidate(
        &owned,
        Some(now - Duration::from_secs(601)),
        now,
        ttl
    ));
    assert!(ownership_owned_needs_revalidate(&owned, None, now, ttl));
    assert!(!ownership_owned_needs_revalidate(
        &owned,
        Some(now - Duration::from_secs(60)),
        now,
        ttl
    ));
    let unowned = Some(OwnershipReport::Unowned {
        reason: "untrusted_email".to_string(),
        detail: "x".to_string(),
    });
    assert!(!ownership_owned_needs_revalidate(
        &unowned,
        Some(now - Duration::from_secs(3600)),
        now,
        ttl
    ));
    assert!(!ownership_owned_needs_revalidate(&None, None, now, ttl));
}

// ---- stuck_decision + ledger accumulation (v0.112.31, audit H5/F1.2) ----

#[cfg(test)]
fn stuck_entry(
    failures: u32,
    stuck_since: u64,
    last_error_at: u64,
    last_retry_at: u64,
) -> StuckRepoEntry {
    StuckRepoEntry {
        path: std::path::PathBuf::from("/tmp/test-repo"),
        stuck_since,
        consecutive_failures: failures,
        last_error: "boom".to_string(),
        last_error_at,
        last_retry_at,
        failed_tip: None,
        destination_managed: false,
    }
}

#[test]
fn test_stuck_decision_backoff_inside_window() {
    let info = stuck_entry(2, 1000, 1900, 0);
    // now = 2000, last activity 1900 → 100s < 300s backoff
    assert_eq!(
        stuck_decision(&info, 2000, 5, 300, None),
        StuckDecision::Backoff
    );
}

#[test]
fn test_stuck_decision_retry_after_window() {
    let info = stuck_entry(2, 1000, 1500, 0);
    // 500s since last failure → retry
    assert_eq!(
        stuck_decision(&info, 2000, 5, 300, None),
        StuckDecision::Retry
    );
}

#[test]
fn test_stuck_decision_retry_respects_last_retry_stamp() {
    // A retry was attempted recently (last_retry_at = 1950) —
    // even though the last FAILURE is old, the backoff runs from
    // the attempt so a non-push failure doesn't spin every cycle.
    let info = stuck_entry(2, 1000, 1500, 1950);
    assert_eq!(
        stuck_decision(&info, 2000, 5, 300, None),
        StuckDecision::Backoff
    );
    assert_eq!(
        stuck_decision(&info, 2300, 5, 300, None),
        StuckDecision::Retry
    );
}

#[test]
fn test_stuck_decision_exhausted_at_budget() {
    // Regression: pre-fix, the retry path deleted the entry and
    // the budget reset to 1 every 5 minutes, so Exhausted could
    // never fire. Now consecutive_failures accumulates.
    let info = stuck_entry(5, 1000, 1999, 0);
    assert_eq!(
        stuck_decision(&info, 2000, 5, 300, None),
        StuckDecision::Exhausted,
        "consecutive_failures >= push_max_retries must stop auto-push"
    );
    // Exhausted wins even inside the backoff window.
    let info2 = stuck_entry(6, 1000, 1999, 1999);
    assert_eq!(
        stuck_decision(&info2, 2000, 5, 300, None),
        StuckDecision::Exhausted
    );
    // Just below budget → normal retry flow.
    let info3 = stuck_entry(4, 1000, 1500, 0);
    assert_eq!(
        stuck_decision(&info3, 2000, 5, 300, None),
        StuckDecision::Retry
    );
}

#[test]
fn test_push_failure_notification_requires_persistent_budget_exhaustion() {
    assert!(!push_failure_is_persistent(1, 5));
    assert!(!push_failure_is_persistent(4, 5));
    assert!(push_failure_is_persistent(5, 5));
    assert!(push_failure_is_persistent(6, 5));
    // A zero budget means "never give up", so there is no exhaustion-based
    // notification boundary; sustained-state checks still provide visibility.
    assert!(!push_failure_is_persistent(100, 0));
}

#[test]
fn test_record_push_failure_accumulates_across_calls() {
    // Regression for the budget-reset defect: consecutive
    // failures must ACCUMULATE (the old loop deleted the entry
    // before each retry, so record_push_failure re-created it
    // with consecutive_failures = 1 every 5 minutes).
    let state_dir = tempfile::tempdir().unwrap();
    let _guard = crate::test_helpers::EnvRestorer::new(
        "DRACON_SYNC_STATE_DIR",
        state_dir.path().to_string_lossy().as_ref(),
    );
    let repo = std::path::Path::new("/tmp/h5-accum-test-repo");
    record_push_failure(repo, None, "fail 1");
    record_push_failure(repo, None, "fail 2");
    record_push_failure(repo, None, "fail 3");
    let repos = load_stuck_push_repos();
    let entry = repos.get(repo).expect("entry must exist");
    assert_eq!(entry.consecutive_failures, 3);
    assert_eq!(entry.last_error, "fail 3");
    assert!(entry.last_error_at > 0);
    // Success clears the entry.
    record_push_success(repo);
    assert!(!load_stuck_push_repos().contains_key(repo));
}

/// ADDED 2026-07-21 (v0.112.31, audit H4/F1.1): the notification
/// throttle must (a) allow the FIRST notification, (b) suppress
/// repeats inside the cooldown, and (c) RE-FIRE after the
/// deadline. The previous `Entry::Vacant` pattern never expired —
/// (c) is the regression this guards.
#[test]
fn test_transient_dns_does_not_burn_stuck_budget() {
    // v0.113.83 fail-before: a DNS outage error incremented
    // consecutive_failures (fell through to record_push_failure);
    // post-fix it records visibility-only with the budget untouched.
    let state_dir = tempfile::tempdir().unwrap();
    let _guard = crate::test_helpers::EnvRestorer::new(
        "DRACON_SYNC_STATE_DIR",
        state_dir.path().to_string_lossy().as_ref(),
    );
    let repo = std::path::Path::new("/tmp/dns-budget-test-repo");
    let err = anyhow::anyhow!(
        "git push-to-github failed with status exit status: 128: ssh: Could not resolve hostname github.com: Temporary failure in name resolution"
    );
    record_push_attempt_error(repo, &err);
    record_push_attempt_error(repo, &err);
    let entry = load_stuck_push_repos()
        .get(repo)
        .cloned()
        .expect("entry must exist");
    assert_eq!(entry.consecutive_failures, 0, "DNS must not burn budget");
    assert!(entry.last_error.contains("Could not resolve hostname"));
    assert!(entry.last_error_at > 0, "backoff anchor still stamped");
}

// ADDED 2026-11-06 (sync-stall fix): the per-commit "N unpushed commits"
// alert must not repeat on every commit cycle. The first alert for a repo is
// due; a repeat is only due after the repeat window.
#[test]
fn test_unpushed_alert_throttles_per_repo() {
    let repo = std::path::PathBuf::from("/tmp/dracon-unpushed-alert-throttle-fixture");
    let other = std::path::PathBuf::from("/tmp/dracon-unpushed-alert-throttle-fixture-other");
    assert!(
        unpushed_alert_due(&repo),
        "the first alert for a repo is always due"
    );
    assert!(
        !unpushed_alert_due(&repo),
        "an immediate repeat must be suppressed"
    );
    assert!(
        unpushed_alert_due(&other),
        "the throttle is per repo, not fleet-wide"
    );
}

#[test]
fn test_stuck_ahead_threshold_follows_the_publication_budget() {
    // ADDED 2026-11-06 (sync-stall fix). A repo the daemon has granted 1800 s
    // must not be reported as stuck after 600 s: the alert used to fire on a
    // flat 10 minutes and called a permitted, in-progress round "push may be
    // failing".
    let base = 900;
    // Shallow queue: the daemon's own budget is the base, and the floor plus
    // grace applies.
    assert_eq!(stuck_ahead_threshold(base, 1).as_secs(), 900 + 120);
    // 13 commits ahead: the daemon scales the budget to 2x, and the alert
    // follows it instead of the old flat 600 s.
    assert_eq!(stuck_ahead_threshold(base, 13).as_secs(), 1800 + 120);
    assert!(stuck_ahead_threshold(base, 13).as_secs() > 600);
    // 28 ahead: 4x the base.
    assert_eq!(stuck_ahead_threshold(base, 28).as_secs(), 3600 + 120);
    // The floor still holds when the configured budget is tiny.
    assert_eq!(stuck_ahead_threshold(60, 1).as_secs(), 600 + 120);
    // The threshold never falls below the old flat floor.
    for ahead in [0u64, 1, 5, 13, 28, 50, 500] {
        assert!(stuck_ahead_threshold(base, ahead).as_secs() >= STUCK_AHEAD_FLOOR_SECS);
    }
}

#[test]
fn test_stuck_ahead_covered_by_pause_matrix() {
    // v0.113.83: Exhausted-paused repos skip the Stuck Ahead
    // duplicate; under-budget retries keep the early warning.
    assert!(!stuck_ahead_covered_by_pause(0, 5));
    assert!(!stuck_ahead_covered_by_pause(4, 5));
    assert!(stuck_ahead_covered_by_pause(5, 5));
    assert!(stuck_ahead_covered_by_pause(9, 5));
    assert!(
        !stuck_ahead_covered_by_pause(100, 0),
        "never-give-up has no pause"
    );
}

#[test]
fn retrying_a_superseded_tip_does_not_relabel_the_failure() {
    let state = tempfile::tempdir().unwrap();
    let _state = crate::test_helpers::EnvRestorer::new(
        "DRACON_SYNC_STATE_DIR",
        state.path().to_str().unwrap(),
    );
    let repo = state.path().join("repo");
    record_push_failure(&repo, Some("old"), "hook refused old tip");
    let reset = reset_superseded_push_budget(&repo, Some("new")).unwrap();
    assert_eq!(reset.consecutive_failures, 0);
    let saved = get_stuck_push_info(&repo).unwrap();
    assert!(current_publication_failure(&saved, Some("old")));
    assert!(!current_publication_failure(&saved, Some("new")));
    assert_eq!(saved.last_error, "hook refused old tip");

    record_push_failure(&repo, Some("new"), "hook also refused new tip");
    let saved = get_stuck_push_info(&repo).unwrap();
    assert!(current_publication_failure(&saved, Some("new")));
    assert_eq!(saved.consecutive_failures, 1);
}

#[test]
fn stuck_ahead_requires_a_failure_on_the_current_verified_tip() {
    let mut info = StuckRepoEntry {
        path: PathBuf::from("repo"),
        stuck_since: 10,
        consecutive_failures: 1,
        last_error: "local hook rejected the old snapshot".into(),
        last_error_at: 10,
        last_retry_at: 0,
        failed_tip: Some("old".into()),
        destination_managed: true,
    };
    assert!(!current_publication_failure(&info, Some("new")));
    assert!(!current_publication_failure(&info, None));
    assert!(current_publication_failure(&info, Some("old")));
    info.last_error_at = 0;
    assert!(!current_publication_failure(&info, Some("old")));
}

#[test]
fn test_resolve_stuck_repo_arg_matrix() {
    // v0.113.83: bare names (what the 🛑 message suggests) resolve
    // against ledger keys by file_name.
    let keys = vec![
        PathBuf::from("/home/dracon/Dev/dracon-platform/web/games/wip/deathrun"),
        PathBuf::from("/home/dracon/Dev/dracon-platform/web/games/released/come-get-me"),
    ];
    // Exact path passes through.
    assert_eq!(resolve_stuck_repo_arg(&keys, &keys[0]).unwrap(), keys[0]);
    // Unique bare name resolves.
    assert_eq!(
        resolve_stuck_repo_arg(&keys, Path::new("deathrun")).unwrap(),
        keys[0]
    );
    // Unknown input passes through (preserves "not in stuck repos").
    assert_eq!(
        resolve_stuck_repo_arg(&keys, Path::new("nope")).unwrap(),
        PathBuf::from("nope")
    );
    // Ambiguous names list candidates instead of guessing.
    let dupes = vec![PathBuf::from("/a/deathrun"), PathBuf::from("/b/deathrun")];
    let err = resolve_stuck_repo_arg(&dupes, Path::new("deathrun")).unwrap_err();
    assert_eq!(err.len(), 2);
}

#[test]
fn test_notify_throttled_fires_then_suppresses_then_refires() {
    let mut map: HashMap<String, Instant> = HashMap::new();
    let cooldown = Duration::from_secs(1800);

    // (a) first call fires.
    assert!(notify_throttled(&mut map, "k1", cooldown));
    // (b) immediate repeat is suppressed.
    assert!(!notify_throttled(&mut map, "k1", cooldown));
    assert!(!notify_throttled(&mut map, "k1", cooldown));
    // Different key still fires.
    assert!(notify_throttled(&mut map, "k2", cooldown));

    // (c) after the deadline, the notification re-fires.
    // Simulate an expired entry by backdating it.
    map.insert("k1".to_string(), Instant::now() - Duration::from_secs(1));
    assert!(
        notify_throttled(&mut map, "k1", cooldown),
        "expired cooldown must re-fire (regression: old Entry::Vacant pattern fired once ever)"
    );
    // And the re-fire re-arms the cooldown.
    assert!(!notify_throttled(&mut map, "k1", cooldown));
}

/// Verify the ownership detection works end-to-end on a real
/// test repo with an untrusted email.
#[test]
fn test_ownership_detection_end_to_end() {
    use crate::ownership::{detect_ownership, OwnershipReport, TrustedSet};
    use crate::test_helpers::create_test_repo;
    let repo = create_test_repo();
    let trusted = TrustedSet {
        emails: vec!["dracsharp@gmail.com".to_string()],
        authors: vec!["DraconDev".to_string()],
        remote_hosts: vec!["github.com/DraconDev".to_string()],
    };
    // Override the trusted list to one the actual email
    // is NOT in → expect Unowned with reason
    // `untrusted_email`.
    let mut untrusted = trusted.clone();
    untrusted.emails = vec!["definitely-not-our-email@void".to_string()];
    let report = detect_ownership(&repo, &untrusted, None);
    match report {
        OwnershipReport::Unowned { reason, .. } => {
            assert_eq!(reason, "untrusted_email");
        }
        other => panic!("expected Unowned, got {:?}", other),
    }
    // With the right trusted list, the override path
    // always returns Owned.
    let owned_report = detect_ownership(&repo, &trusted, Some(true));
    assert!(matches!(owned_report, OwnershipReport::Owned { .. }));
}

/// Verify the per-repo override `auto_skip_unowned = false`
/// forces Unowned even on a fully-trusted repo.
#[test]
fn test_ownership_per_repo_override_forces_unowned() {
    use crate::ownership::{detect_ownership, OwnershipReport, TrustedSet};
    use crate::test_helpers::create_test_repo;
    let repo = create_test_repo();
    let trusted = TrustedSet {
        emails: vec!["dracsharp@gmail.com".to_string()],
        authors: vec!["DraconDev".to_string()],
        remote_hosts: vec!["github.com/DraconDev".to_string()],
    };
    // With `owned = false` override on a fully-trusted
    // repo, the result is Unowned with reason `override`.
    let report = detect_ownership(&repo, &trusted, Some(false));
    match report {
        OwnershipReport::Unowned { reason, .. } => {
            assert_eq!(reason, "override");
        }
        other => panic!("expected Unowned, got {:?}", other),
    }
}

/// In-process mutex serializing stuck-ledger read-modify-write cycles
/// (FIXED 2026-10-03, audit R3-L11). Workers (up to
/// `sem_max_concurrent_sync`) and the apply phase used to run unlocked
/// load-modify-save, so concurrent increments lost updates and an
/// apply-phase full-map save of the cycle-start snapshot could clobber
/// a same-cycle worker increment. Every RMW below holds this guard
/// across its load→save; poison-tolerant (a panicked holder must not
/// wedge the daemon's failure accounting forever).
static STUCK_LEDGER_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn lock_stuck_ledger() -> std::sync::MutexGuard<'static, ()> {
    STUCK_LEDGER_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Remove one repo from the ledger with a FRESH reload under the lock
/// (R3-L11 reload-before-save): the apply phase must not persist its
/// cycle-start snapshot, which would clobber worker increments made
/// during the cycle. Returns true when an entry was present.
fn remove_stuck_repo_entry(repo: &Path) -> bool {
    let _guard = lock_stuck_ledger();
    let mut repos = load_stuck_push_repos();
    if repos.remove(repo).is_some() {
        save_stuck_push_repos(&repos);
        true
    } else {
        false
    }
}

fn save_stuck_push_repos(repos: &HashMap<PathBuf, StuckRepoEntry>) {
    let path = stuck_repos_path();
    if let Some(parent) = path.parent() {
        if !parent.exists() {
            if let Err(e) = std::fs::create_dir_all(parent) {
                eprintln!("⚠️ failed creating stuck repos dir: {}", e);
                return;
            }
        }
    }
    let entries: Vec<StuckRepoEntry> = repos.values().cloned().collect();
    let content = serde_json::to_string_pretty(&entries).unwrap_or_else(|e| {
        eprintln!("⚠️ failed serializing stuck repos: {}", e);
        String::new()
    });
    if content.is_empty() {
        return;
    }
    let tmp_path = path.with_extension("tmp");
    if let Err(e) = std::fs::write(&tmp_path, &content) {
        eprintln!(
            "⚠️ failed writing stuck repos tmp ({}): {}",
            tmp_path.display(),
            e
        );
        let _ = std::fs::remove_file(&tmp_path);
        return;
    }
    if let Err(e) = std::fs::rename(&tmp_path, &path) {
        eprintln!("⚠️ failed renaming stuck repos ({}): {}", path.display(), e);
        let _ = std::fs::remove_file(&tmp_path);
    }
}

pub(crate) fn unstuck_repo(repo: &Path) -> bool {
    let path = stuck_repos_path();
    if !path.exists() {
        return false;
    }
    let _guard = lock_stuck_ledger(); // R3-L11: serialize ledger RMW.
    let mut repos = load_stuck_push_repos();
    if let Some(entry) = repos.get(repo) {
        if entry.destination_managed {
            if let Err(error) = crate::sync::publication::clear_retry(repo) {
                eprintln!(
                    "⚠️ cannot reset publication retries for {}: {error:#}",
                    repo.display()
                );
                return false;
            }
        }
        repos.remove(repo);
        save_stuck_push_repos(&repos);
        eprintln!("🔓 unstuck: {}", repo.display());
        true
    } else {
        eprintln!("ℹ️ {} not in stuck repos", repo.display());
        false
    }
}

/// Record a successful push for `repo`. Resets
/// `consecutive_failures` to 0 and removes the entry from
/// the stuck repos file if present. Called from
/// `push_background`'s callers when a push succeeds.
pub(crate) fn record_push_success(repo: &Path) {
    let _guard = lock_stuck_ledger();
    push_history::record(repo, true); // R3-L11: serialize ledger RMW.
    let mut repos = load_stuck_push_repos();
    if repos.remove(repo).is_some() {
        save_stuck_push_repos(&repos);
        eprintln!("✅ push recovered for {}", repo.display());
    }
}

/// Record a failed push for `repo` with the given error
/// message. Increments `consecutive_failures` and updates
/// `last_error` + `last_error_at`. If `consecutive_failures`
/// reaches `push_max_retries`, the entry's `last_error` is
/// preserved (so the operator can see WHY it's stuck) and the
/// report will surface a `🛑 push-stuck` state.
pub(crate) fn push_error_is_cancellation(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<tokio::task::JoinError>()
        .is_some_and(|error| error.is_cancelled())
}

/// Record only genuine failures; interrupted attempts leave existing state intact.
pub(crate) fn record_push_attempt_error(repo: &Path, error: &anyhow::Error) {
    // Errors outside the report of a completed transport have no verified
    // target. Preserve their backoff/diagnostics without blaming live HEAD.
    if push_error_is_cancellation(error) {
        return;
    }
    let msg = format!("{error:#}");
    // ADDED 2026-09-18 (v0.113.65): transient forge outages (Gitaly/5xx)
    // must not burn the needs-human stuck budget — the cause is neither
    // actionable by the operator nor fixable by the daemon, and it clears
    // on its own. Record the outage for visibility + backoff anchoring
    // (last_error_at drives the 300s retry throttle) without incrementing
    // consecutive_failures, so auto-push pauses never trigger on infra.
    // EXTENDED 2026-09-20 (v0.113.83): same for transient local-network
    // (DNS) outages — a dead LAN must never latch repos into manual
    // repair (observed: 02:20–02:28 DNS outage burned 5-fail budgets on
    // two repos → latched pause + tray storm for a self-healed cause).
    if crate::git::is_transient_forge_outage(&msg) || crate::git::is_transient_network_outage(&msg)
    {
        record_push_transient_outage(repo, &msg);
        return;
    }
    record_push_failure(repo, None, &msg);
}

/// Visibility-only ledger upsert for transient forge outages: refreshes the
/// failure message and backoff anchor without consuming stuck-budget. The
/// entry keeps the repo on the 5-minute retry throttle (via last_error_at)
/// and in `stuck-list` output with a truthful cause, but consecutive_failures
/// never reaches the Exhausted arm on infra alone.
pub(crate) fn record_push_transient_outage(repo: &Path, error: &str) {
    let _guard = lock_stuck_ledger();
    push_history::record(repo, false); // R3-L11: serialize ledger RMW.
    let mut repos = load_stuck_push_repos();
    let now = timestamp_secs();
    let entry = repos
        .entry(repo.to_path_buf())
        .or_insert_with(|| StuckRepoEntry {
            path: repo.to_path_buf(),
            stuck_since: now,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        });
    // Visibility only. Do not move a previous counted failure or its
    // budget onto a different revision during a forge-wide incident.
    entry.destination_managed = false;
    entry.last_error = crate::ownership::redact_url_credentials(error);
    entry.last_error_at = now;
    save_stuck_push_repos(&repos);
}

/// Durable, machine-readable gate-failure record for the repo's own loops.
///
/// ADDED 2026-11-01 (T1.3). A producing agent could previously only learn that
/// its push was refused by reading the retained attempt directory, whose layout
/// is an implementation detail. This writes one small file per repo that names
/// the failing workspaces/gates and where the logs are, so a loop can react
/// without knowing anything about `dracon-pre-push.*`.
///
/// Best effort: a failure to write this must never affect publication.
pub(crate) fn record_gate_failure_artifact(repo: &Path, error: &str, detail: Option<&str>) {
    let Some(detail) = detail else { return };
    let Some(root) = dirs::state_dir() else {
        return;
    };
    let directory = root.join("dracon/gate-failures");
    if std::fs::create_dir_all(&directory).is_err() {
        return;
    }
    let name = repo
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "repo".to_string());
    let payload = serde_json::json!({
        "repo": repo.display().to_string(),
        "observed_at": timestamp_secs(),
        "cause": crate::git::classify_push_failure(error),
        "detail": detail,
        // The raw text is retained separately; this field is a pointer, not a
        // copy, so the artifact stays small and never holds credentials.
        "hint": "grep the daemon journal for this repo, or read the retained attempt directory named in `detail`",
    });
    let path = directory.join(format!("{name}.json"));
    let temp = directory.join(format!(".{name}.json.tmp"));
    if std::fs::write(&temp, payload.to_string()).is_err() {
        return;
    }
    let _ = std::fs::rename(&temp, &path);
}

pub(crate) fn record_push_failure(repo: &Path, failed_tip: Option<&str>, error: &str) {
    record_push_failure_impl(repo, failed_tip, error, false);
}

pub(crate) fn record_destination_push_failure(repo: &Path, failed_tip: Option<&str>, error: &str) {
    record_push_failure_impl(repo, failed_tip, error, true);
}

fn record_push_failure_impl(
    repo: &Path,
    failed_tip: Option<&str>,
    error: &str,
    destination_managed: bool,
) {
    let _guard = lock_stuck_ledger();
    push_history::record(repo, false); // R3-L11: serialize ledger RMW.
    let mut repos = load_stuck_push_repos();
    let now = timestamp_secs();
    let entry = repos
        .entry(repo.to_path_buf())
        .or_insert_with(|| StuckRepoEntry {
            path: repo.to_path_buf(),
            stuck_since: now,
            consecutive_failures: 0,
            last_error: String::new(),
            last_error_at: 0,
            last_retry_at: 0,
            failed_tip: None,
            destination_managed: false,
        });
    // A failure belongs to the revision that was being pushed. When the tip
    // has moved since the last recorded failure, the series restarts at 1 so
    // an exhausted budget earned by a superseded revision cannot pause
    // publication of a different one.
    if stuck_tip_is_superseded(entry, failed_tip) {
        entry.consecutive_failures = 0;
    }
    entry.failed_tip = failed_tip.map(str::to_owned);
    entry.destination_managed = destination_managed;
    entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
    // CHANGED 2026-08-11 (audit LOW): redact embedded URL credentials
    // before the error lands in the ledger — a push_url with userinfo
    // (`https://user:token@host/...`) echoed by git's stderr would
    // otherwise be stored verbatim and surfaced in the report HINT
    // column. See `ownership::redact_url_credentials`.
    entry.last_error = crate::ownership::redact_url_credentials(error);
    entry.last_error_at = now;
    // If this is the first time the repo gets stuck, set the
    // stuck_since timestamp so the 5-minute retry backoff works.
    if entry.consecutive_failures == 1 {
        entry.stuck_since = now;
    }
    save_stuck_push_repos(&repos);
}

/// Clear the legacy retry budget without making an old error evidence against
/// the new tip. Re-check the persisted entry under the same lock as writers.
fn reset_superseded_push_budget(repo: &Path, live_tip: Option<&str>) -> Option<StuckRepoEntry> {
    let _guard = lock_stuck_ledger();
    let mut repos = load_stuck_push_repos();
    let entry = repos.get_mut(repo)?;
    if entry.destination_managed || !stuck_tip_is_superseded(entry, live_tip) {
        return None;
    }
    entry.consecutive_failures = 0;
    let reset = entry.clone();
    save_stuck_push_repos(&repos);
    Some(reset)
}

/// Read-only access to the stuck repos map, for the report
/// to surface `consecutive_failures` and `last_error` in the
/// HINT column.
pub(crate) fn get_stuck_push_info(repo: &Path) -> Option<StuckRepoEntry> {
    load_stuck_push_repos().get(repo).cloned()
}

/// ADDED 2026-07-21 (v0.112.31, audit H4/F1.1): notification throttle
/// that ACTUALLY expires. The previous pattern at every call site was:
///
/// ```rust,ignore
/// if let Entry::Vacant(e) = map.entry(key) {
///     notify();
///     e.insert(Instant::now() + Duration::from_secs(1800));
/// }
/// ```
///
/// The stored deadline was NEVER read — once inserted, the key was
/// `Occupied` forever, so every throttled notification (ownership-skip
/// reminder, stuck-retry alert, push-failure, Stuck-Ahead/Behind,
/// Mirror-Degraded) fired exactly ONCE per daemon lifetime.
///
/// This helper returns `true` (and re-arms the cooldown) when a
/// notification with `key` should be sent: either it was never sent,
/// or the stored deadline has passed.
/// ADDED 2026-11-06 (sync-stall fix): how often the per-commit "N unpushed
/// commits" alert may repeat for one repo.
///
/// The alert fired on EVERY commit cycle while a repo stayed above the
/// threshold — on a fast producer that is every ~30 seconds, each line
/// saying "Something may be wrong with push" while the daemon was publishing
/// normally and the queue was simply deep. That repetition is what agents
/// read and acted on: a stale-but-true alarm, repeated constantly, reads as
/// "the push is broken, go verify it".
///
/// The count is still reported; only the repetition is gone. The cadence
/// matches the sustained-state notification, so one repo produces one
/// unpushed-commits line per 30 minutes.
pub(crate) const UNPUSHED_ALERT_REPEAT: Duration = Duration::from_secs(1800);

static UNPUSHED_ALERT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
static UNPUSHED_ALERT_SEEN: std::sync::Mutex<Option<HashMap<PathBuf, Instant>>> =
    std::sync::Mutex::new(None);

/// ADDED 2026-11-06 (sync-stall fix): whether the per-commit unpushed-commits
/// alert is due for `repo` now. The first call for a repo is always due; a
/// repeat is due only after [`UNPUSHED_ALERT_REPEAT`] has elapsed.
pub(crate) fn unpushed_alert_due(repo: &Path) -> bool {
    let _guard = UNPUSHED_ALERT_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut seen = UNPUSHED_ALERT_SEEN
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let map = seen.get_or_insert_with(HashMap::new);
    let now = Instant::now();
    let due = map
        .get(repo)
        .is_none_or(|last| now.duration_since(*last) >= UNPUSHED_ALERT_REPEAT);
    if due {
        map.insert(repo.to_path_buf(), now);
    }
    due
}

pub(crate) fn notify_throttled(
    map: &mut HashMap<String, Instant>,
    key: &str,
    cooldown: Duration,
) -> bool {
    let now = Instant::now();
    let expired = map.get(key).is_none_or(|until| now >= *until);
    if expired {
        map.insert(key.to_string(), now + cooldown);
        true
    } else {
        false
    }
}

/// Per-repo re-alert cadence for the stale-dirty pile-up alert.
/// After an alert fires for a repo, the next one for the same repo
/// waits at least this long (unless the threshold was re-crossed
/// after a clean cycle — the cooldown key is per-repo, not per-streak).
const STALE_DIRTY_ALERT_COOLDOWN: Duration = Duration::from_secs(1800);

/// Age (seconds) of the OLDEST committable change in `entries` for
/// `repo`, measured from worktree file mtimes. Only entries the
/// daemon would actually stage (`should_stage_entry`, including
/// per-repo auto-commit excludes) contribute an mtime; `Deleted`
/// entries and entries whose worktree file is missing are skipped.
/// Returns `None` when no entry yields an mtime (e.g. deletions
/// only, or only never-committed nested repos) — no age can be
/// measured, so the caller stays silent. The `usize` is the count
/// of entries that actually contributed (v0.113.77: the caller
/// reports this truthful count instead of `entries.len()`); the
/// trailing `(PathBuf, u64)` identifies the oldest entry (relative
/// path + mtime unix) for the v0.113.80 same-entry persistence
/// gate.
///
/// v0.113.42: the age is mtime-based (not observation-based) so a
/// frozen daemon or a wedged cycle is surfaced on the first cycle
/// after the daemon resumes, even when it then commits immediately.
pub(crate) async fn oldest_dirty_change_secs(
    repo: &Path,
    entries: &[dracon_git::types::DiffFile],
    excluded_dir_names: &BTreeSet<String>,
    excluded_file_patterns: &[String],
    max_stage_file_bytes: u64,
    auto_commit_exclude_patterns: &[String],
) -> Option<(u64, usize, PathBuf, u64)> {
    tokio::time::timeout(
        Duration::from_secs(5),
        oldest_dirty_change_secs_core(
            repo,
            entries,
            excluded_dir_names,
            excluded_file_patterns,
            max_stage_file_bytes,
            auto_commit_exclude_patterns,
        ),
    )
    .await
    .ok()
    .flatten()
}

async fn oldest_dirty_change_secs_core(
    repo: &Path,
    entries: &[dracon_git::types::DiffFile],
    excluded_dir_names: &BTreeSet<String>,
    excluded_file_patterns: &[String],
    max_stage_file_bytes: u64,
    auto_commit_exclude_patterns: &[String],
) -> Option<(u64, usize, PathBuf, u64)> {
    let mut oldest: Option<(std::time::SystemTime, PathBuf, u64)> = None;
    let mut committable = 0usize;
    for entry in entries {
        if matches!(entry.status, dracon_git::types::FileStatus::Deleted) {
            // Deletions have no worktree mtime — nothing to age.
            continue;
        }
        // Defense in depth: entry paths come from git porcelain, but
        // never follow absolute or parent-relative paths.
        let rel = &entry.path;
        if rel.is_absolute()
            || rel
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            continue;
        }
        if !crate::exclude::should_stage_entry(
            repo,
            entry,
            excluded_dir_names,
            excluded_file_patterns,
            max_stage_file_bytes,
            auto_commit_exclude_patterns,
        ) {
            continue;
        }
        let Ok(meta) = std::fs::metadata(repo.join(rel)) else {
            continue;
        };
        let Ok(modified) = meta.modified() else {
            continue;
        };
        // Submodule entries (directories): the worktree DIRECTORY
        // mtime only moves when files are created/deleted inside —
        // content edits do not bump it. Aging a submodule by its
        // dir mtime therefore fabricates huge ages for healthy,
        // actively-committing submodules (2026-08-07
        // dracon-platform: endless-td's dir mtime was anchored at
        // 2026-08-03 16:25 while its gitlink was updated every ~3
        // minutes all day; the alert reported a "92h pile-up" that
        // was minutes old). The meaningful age for a gitlink-ahead
        // submodule is how long the parent has NOT absorbed
        // submodule work: the commit time of the parent's last
        // commit that touched this gitlink path. A stalled gitlink
        // still ages correctly (endless-td's real 46.8h catch,
        // v0.113.42, keeps firing).
        //
        // ADDED 2026-09-19 (v0.113.77, notification spam): skip a
        // directory that contains `.git` but has NO committed
        // history in the parent (`git log -- <path>` fails). That
        // is a never-committed nested standalone repo (observed
        // live: `.dracon/convos/`, `pi-plugins/…-audit/`, both
        // separately watched): the worker's stage path skips every
        // dir containing `.git` (sync.rs `stage_existing_files…`),
        // so the parent will NEVER absorb it — but the old code
        // fell back to the dir mtime and paged a 70h/18h "pile-up"
        // every 30 min forever. Tracked submodules (git log
        // succeeds) keep the absorption-age behavior above; plain
        // never-committed dirs without `.git` keep the conservative
        // dir-mtime fallback.
        let modified = if meta.is_dir() {
            let mut command = crate::policy::tokio_git_command();
            command
                .current_dir(repo)
                .args(["--literal-pathspecs", "log", "-1", "--format=%ct", "--"])
                .arg(rel);
            let logged = crate::git::run_command_captured_output(
                command.into_tokio(),
                3,
                "stale-dirty directory history",
                None,
            )
            .await
            .ok()
            .filter(|output| output.status.success())
            .and_then(|output| {
                let secs = std::str::from_utf8(&output.stdout)
                    .ok()?
                    .trim()
                    .parse()
                    .ok()?;
                std::time::UNIX_EPOCH.checked_add(Duration::from_secs(secs))
            });
            match (repo.join(rel).join(".git").exists(), logged) {
                (true, None) => continue,
                (_, Some(t)) => t,
                (false, None) => modified,
            }
        } else {
            modified
        };
        committable += 1;
        // v0.113.80: the oldest entry's IDENTITY (path + mtime)
        // feeds the same-entry persistence gate — a rotating queue
        // must not page, only a stuck entry. For dir/gitlink
        // entries `modified` is the absorption anchor, so the
        // identity is stable until the parent absorbs (which is
        // exactly the progress the gate watches for).
        let mtime_unix = modified
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let is_older = oldest.as_ref().is_none_or(|(o, _, _)| modified < *o);
        if is_older {
            oldest = Some((modified, rel.clone(), mtime_unix));
        }
    }
    let (oldest, rel, mtime_unix) = oldest?;
    let age = std::time::SystemTime::now()
        .duration_since(oldest)
        .unwrap_or(Duration::ZERO)
        .as_secs();
    Some((age, committable, rel, mtime_unix))
}

/// Backoff for a repeatedly-firing notification: `base` on the
/// first consecutive fire, doubling per consecutive fire, capped
/// at `cap`. Pure function so the matrix is unit-testable.
pub(crate) fn escalating_cooldown(base: Duration, consecutive: usize, cap: Duration) -> Duration {
    let mut d = base;
    for _ in 1..consecutive.max(1) {
        d = d.saturating_mul(2);
        if d >= cap {
            return cap;
        }
    }
    d.min(cap)
}

/// Streak-aware `notify_throttled`: the first fire for `key`
/// re-arms after `base`; each CONSECUTIVE fire doubles the wait
/// up to `cap`. A cleared condition must call
/// `reset_notify_streak` so the next incident pages promptly.
/// New keys for `streaks` mirror `map` keys 1:1 (per repo ×
/// alert kind), so the map stays as bounded as the cooldowns.
pub(crate) fn notify_throttled_escalating(
    map: &mut HashMap<String, Instant>,
    streaks: &mut HashMap<String, usize>,
    key: &str,
    base: Duration,
    cap: Duration,
) -> bool {
    let now = Instant::now();
    if map.get(key).is_some_and(|until| now < *until) {
        return false;
    }
    let streak = streaks.get(key).copied().unwrap_or(0) + 1;
    streaks.insert(key.to_string(), streak);
    map.insert(
        key.to_string(),
        now + escalating_cooldown(base, streak, cap),
    );
    true
}

/// Clear a notification streak when its condition clears (pile
/// drained, dirt committed) so the next incident pages at `base`
/// cadence instead of inheriting a backed-off wait.
pub(crate) fn reset_notify_streak(streaks: &mut HashMap<String, usize>, key: &str) {
    streaks.remove(key);
}

/// Same-entry persistence gate for the pile-up alert (v0.113.80).
/// A repo whose oldest committable entry ROTATES (firehose queue,
/// gitlinks absorbing in turn) is making progress and must not
/// page; only the SAME entry sitting oldest across evaluations is
/// a genuine stall. `seen` maps repo → (oldest rel path, oldest
/// mtime unix, first-seen Instant). Returns `Some(first_seen)`
/// when this exact entry was already oldest, `None` on first
/// sight or rotation (caller resets the streak: new incident).
/// In-memory only: a restart must re-observe persistence before
/// paging (conservative, consistent with the boot-grace rule).
pub(crate) fn stale_entry_persisted(
    seen: &mut HashMap<PathBuf, (PathBuf, u64, Instant)>,
    repo: &Path,
    rel: &Path,
    mtime_unix: u64,
    now: Instant,
) -> Option<Instant> {
    match seen.get(repo) {
        Some((p, m, since)) if p.as_path() == rel && *m == mtime_unix => Some(*since),
        _ => {
            seen.insert(repo.to_path_buf(), (rel.to_path_buf(), mtime_unix, now));
            None
        }
    }
}

/// Cap for the escalating notification backoff: a permanently
/// unfixable pile pages ~4×/day (30m → 1h → 2h → 4h → 8h)
/// instead of every 30 min forever.
const NOTIFY_ESCALATION_CAP: Duration = Duration::from_secs(28_800);

/// Returns `true` (and arms the per-repo escalating cooldown) when
/// a "Changes Piling Up" alert should be emitted for `repo`: the
/// oldest committable change is older than `threshold_secs`
/// (`0` disables the alert entirely). Repeat fires back off
/// (30m → 1h → … → 8h cap); a cleared condition resets the
/// streak so the next incident pages promptly. v0.113.42;
/// escalating throttle v0.113.77.
pub(crate) fn stale_dirty_alert_due(
    repo: &Path,
    oldest_secs: u64,
    threshold_secs: u64,
    cooldowns: &mut HashMap<String, Instant>,
    streaks: &mut HashMap<String, usize>,
) -> bool {
    let key = format!("stale-dirty-{}", repo.display());
    if threshold_secs == 0 || oldest_secs <= threshold_secs {
        reset_notify_streak(streaks, &key);
        return false;
    }
    notify_throttled_escalating(
        cooldowns,
        streaks,
        &key,
        STALE_DIRTY_ALERT_COOLDOWN,
        NOTIFY_ESCALATION_CAP,
    )
}

/// Path to the in-flight state file. The daemon writes the current
/// `in_flight: HashSet<PathBuf>` to this file on every cycle, atomically
/// (write-temp + rename). The `repos` command reads this file to
/// distinguish between "actively being processed" and "stalled" rows.
///
/// File location: `~/.local/state/dracon/dracon-sync-in-flight.json`.
/// Self-cleaning: when `in_flight` is empty, the daemon removes the file.
fn in_flight_path() -> std::path::PathBuf {
    // Locate the state directory. We use the same convention as
    // `incident_ledger_path` in report.rs:
    //   $DRACON_SYNC_LEDGER parent > ~/.local/state/dracon > /tmp/dracon
    if let Ok(custom) = std::env::var("DRACON_SYNC_LEDGER") {
        let p = std::path::PathBuf::from(custom);
        if !p.as_os_str().is_empty() {
            if let Some(parent) = p.parent() {
                return parent.join("dracon-sync-in-flight.json");
            }
        }
    }
    if let Some(home) = dirs::home_dir() {
        return home
            .join(".local")
            .join("state")
            .join("dracon")
            .join("dracon-sync-in-flight.json");
    }
    std::path::PathBuf::from("/tmp/dracon-sync-in-flight.json")
}

/// ADDED 2026-09-19 (v0.113.79, notification spam): persisted
/// notification throttle state. Cooldowns and streaks were purely
/// in-memory, so every restart re-armed ALL alerts — each of the
/// .76/.77/.78 deploys produced a full re-page storm (observed:
/// pre-fix alerts re-firing minutes after boot despite being
/// throttled before the restart).
///
/// File: `~/.local/state/dracon/dracon-sync-notify-state.json`
/// (`{"cooldowns": {key: deadline_unix}, "streaks": {key: n}}`),
/// written atomically (write-temp + rename), loaded once at boot
/// with expired deadlines dropped. Same location convention as
/// `in_flight_path`. The map is tiny (one key per live repo ×
/// alert kind); saving once per cycle is negligible.
fn notify_state_path() -> std::path::PathBuf {
    if let Ok(custom) = std::env::var("DRACON_SYNC_LEDGER") {
        let p = std::path::PathBuf::from(custom);
        if !p.as_os_str().is_empty() {
            if let Some(parent) = p.parent() {
                return parent.join("dracon-sync-notify-state.json");
            }
        }
    }
    if let Some(home) = dirs::home_dir() {
        return home
            .join(".local")
            .join("state")
            .join("dracon")
            .join("dracon-sync-notify-state.json");
    }
    std::path::PathBuf::from("/tmp/dracon-sync-notify-state.json")
}

/// Serialize throttle state with an explicit `now` pair so the
/// round-trip is unit-testable without sleeping. Expired
/// deadlines are dropped (never persist a dead throttle).
pub(crate) fn build_notify_state_json(
    cooldowns: &HashMap<String, Instant>,
    streaks: &HashMap<String, usize>,
    now_unix: u64,
    now: Instant,
) -> String {
    let mut cds = serde_json::Map::new();
    for (k, until) in cooldowns {
        if let Some(rem) = until.checked_duration_since(now) {
            cds.insert(k.clone(), serde_json::json!(now_unix + rem.as_secs()));
        }
    }
    serde_json::json!({ "cooldowns": cds, "streaks": streaks }).to_string()
}

/// Parse persisted throttle state with an explicit `now` pair.
/// Unknown keys and expired deadlines are dropped; malformed
/// input yields empty maps (fail-open: a corrupt state file must
/// never suppress a genuine page).
pub(crate) fn parse_notify_state(
    raw: &str,
    now_unix: u64,
    now: Instant,
) -> (HashMap<String, Instant>, HashMap<String, usize>) {
    let mut cooldowns = HashMap::new();
    let mut streaks = HashMap::new();
    let v: serde_json::Value = match serde_json::from_str(raw) {
        Ok(v) => v,
        Err(_) => return (cooldowns, streaks),
    };
    if let Some(st) = v.get("streaks").and_then(|s| s.as_object()) {
        for (k, n) in st {
            if let Some(n) = n.as_u64() {
                streaks.insert(k.clone(), n as usize);
            }
        }
    }
    if let Some(cd) = v.get("cooldowns").and_then(|s| s.as_object()) {
        for (k, dl) in cd {
            if let Some(dl) = dl.as_u64() {
                if dl > now_unix {
                    cooldowns.insert(k.clone(), now + Duration::from_secs(dl - now_unix));
                }
            }
        }
    }
    // A streak without a live cooldown is stale backoff: drop it
    // so the next incident pages at base cadence.
    streaks.retain(|k, _| cooldowns.contains_key(k));
    (cooldowns, streaks)
}

/// Write the current throttle state to disk (atomic). Called once
/// per cycle after the notification pass.
pub(crate) fn save_notify_state(
    cooldowns: &HashMap<String, Instant>,
    streaks: &HashMap<String, usize>,
) {
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let content = build_notify_state_json(cooldowns, streaks, now_unix, Instant::now());
    let path = notify_state_path();
    if let Some(parent) = path.parent() {
        if !parent.exists() {
            let _ = std::fs::create_dir_all(parent);
        }
    }
    let tmp_path = path.with_extension("tmp");
    if std::fs::write(&tmp_path, &content).is_ok() {
        let _ = std::fs::rename(&tmp_path, &path);
    } else {
        let _ = std::fs::remove_file(&tmp_path);
    }
}

/// Load persisted throttle state at boot. Missing/corrupt files
/// yield empty maps (fail-open).
pub(crate) fn load_notify_state() -> (HashMap<String, Instant>, HashMap<String, usize>) {
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let raw = match std::fs::read_to_string(notify_state_path()) {
        Ok(s) => s,
        Err(_) => return (HashMap::new(), HashMap::new()),
    };
    parse_notify_state(&raw, now_unix, Instant::now())
}

/// Atomically write the current `in_flight` set to disk. Used by the
/// `repos` command to display whether a row is actively being processed
/// (`now`) or has been quiet for a while (`stalled Xm`).
pub(crate) fn save_in_flight(repos: &HashSet<PathBuf>) {
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let mut paths: Vec<String> = repos.iter().map(|p| p.display().to_string()).collect();
    paths.sort();
    save_in_flight_at(&paths, now_unix);
}

/// Test-only helper: write the in_flight file with a caller-supplied
/// `written_at` epoch so staleness tests can simulate "old file".
#[cfg(test)]
pub(crate) fn save_in_flight_for_test(paths: &[std::path::PathBuf], written_at: u64) {
    let strs: Vec<String> = paths.iter().map(|p| p.display().to_string()).collect();
    save_in_flight_at(&strs, written_at);
}

fn save_in_flight_at(paths: &[String], written_at: u64) {
    let path = in_flight_path();
    if let Some(parent) = path.parent() {
        if !parent.exists() {
            let _ = std::fs::create_dir_all(parent);
        }
    }
    if paths.is_empty() {
        if path.exists() {
            let _ = std::fs::remove_file(&path);
        }
        return;
    }
    let content = match serde_json::to_string_pretty(&serde_json::json!({
        "in_flight": paths,
        "written_at": written_at,
    })) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("⚠️ failed serializing in_flight: {}", e);
            return;
        }
    };
    let tmp_path = path.with_extension("tmp");
    if let Err(e) = std::fs::write(&tmp_path, &content) {
        let _ = std::fs::remove_file(&tmp_path);
        if e.kind() != std::io::ErrorKind::NotFound {
            eprintln!("⚠️ failed writing in_flight tmp: {}", e);
        }
        return;
    }
    if let Err(e) = std::fs::rename(&tmp_path, &path) {
        eprintln!("⚠️ failed renaming in_flight file: {}", e);
        let _ = std::fs::remove_file(&tmp_path);
    }
}

/// Test-only helper: return the on-disk in_flight file path so
/// tests can clean up after themselves.
#[cfg(test)]
pub(crate) fn in_flight_path_for_test() -> std::path::PathBuf {
    in_flight_path()
}

/// On-disk path for the dispatch-hold snapshot (v0.113.67). Written every
/// scan cycle alongside the in-flight file: per-repo hold reason + age so
/// `repos` (and operators) can see WHY a dirty repo is not dispatching
/// without tailing the journal.
fn dispatch_holds_path() -> std::path::PathBuf {
    if let Some(home) = dirs::home_dir() {
        return home
            .join(".local")
            .join("state")
            .join("dracon")
            .join("dracon-sync-dispatch-holds.json");
    }
    std::path::PathBuf::from("/tmp/dracon-sync-dispatch-holds.json")
}

/// Atomically write the current dispatch holds. `holds` maps repo →
/// (reason, hold-since Instant); ages are rendered against `now_unix` so
/// readers get seconds without clock access. Same temp-file + rename
/// discipline as the in-flight file. Empty map removes the file.
pub(crate) fn save_dispatch_holds(holds: &HashMap<PathBuf, (String, Instant)>, now: Instant) {
    let path = dispatch_holds_path();
    if holds.is_empty() {
        if path.exists() {
            let _ = std::fs::remove_file(&path);
        }
        return;
    }
    if let Some(parent) = path.parent() {
        if !parent.exists() {
            let _ = std::fs::create_dir_all(parent);
        }
    }
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let mut entries: Vec<serde_json::Value> = holds
        .iter()
        .map(|(repo, (reason, since))| {
            serde_json::json!({
                "repo": repo.display().to_string(),
                "reason": reason,
                "hold_secs": now.saturating_duration_since(*since).as_secs(),
            })
        })
        .collect();
    entries.sort_by(|a, b| a["repo"].as_str().cmp(&b["repo"].as_str()));
    let content = match serde_json::to_string_pretty(&serde_json::json!({
        "holds": entries,
        "written_at": now_unix,
    })) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("⚠️ failed serializing dispatch_holds: {}", e);
            return;
        }
    };
    let tmp_path = path.with_extension("tmp");
    if let Err(e) = std::fs::write(&tmp_path, &content) {
        let _ = std::fs::remove_file(&tmp_path);
        if e.kind() != std::io::ErrorKind::NotFound {
            eprintln!("⚠️ failed writing dispatch_holds tmp: {}", e);
        }
        return;
    }
    if let Err(e) = std::fs::rename(&tmp_path, &path) {
        eprintln!("⚠️ failed renaming dispatch_holds file: {}", e);
        let _ = std::fs::remove_file(&tmp_path);
    }
}

/// Read the current `in_flight` set from disk. Used by the
/// `repos` command to render the ACTIVITY column with the
/// active/stalled distinction. Returns an empty set if the file
/// does not exist (no daemon activity, or daemon not running).
#[cfg(test)]
pub(crate) fn load_in_flight() -> HashSet<PathBuf> {
    let path = in_flight_path();
    if !path.exists() {
        return HashSet::new();
    }
    let content = match std::fs::read_to_string(&path) {
        Ok(s) => s,
        Err(_) => return HashSet::new(),
    };
    let parsed: serde_json::Value = match serde_json::from_str(&content) {
        Ok(v) => v,
        Err(_) => return HashSet::new(),
    };
    let mut set = HashSet::new();
    if let Some(arr) = parsed.get("in_flight").and_then(|v| v.as_array()) {
        for v in arr {
            if let Some(s) = v.as_str() {
                set.insert(std::path::PathBuf::from(s));
            }
        }
    }
    set
}

/// Return the age of the on-disk in_flight file in seconds, or `None`
/// if the file is missing or its `written_at` field is unparseable.
/// Used by the report to filter out stale "🔄 now" indicators when
/// the daemon's in_flight file hasn't been refreshed in over a
/// cycle's worth of time (a sign that a slow push from the
/// previous cycle is still running while the daemon has moved on).
#[cfg(test)]
pub(crate) fn in_flight_file_age_secs() -> Option<u64> {
    let path = in_flight_path();
    if !path.exists() {
        return None;
    }
    let content = std::fs::read_to_string(&path).ok()?;
    let parsed: serde_json::Value = serde_json::from_str(&content).ok()?;
    let written_at = parsed.get("written_at").and_then(|v| v.as_u64())?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    Some(now.saturating_sub(written_at))
}

pub(crate) fn list_stuck_repos() {
    let repos = load_stuck_push_repos();
    if repos.is_empty() {
        eprintln!("✅ no stuck repos");
        return;
    }
    eprintln!("🔒 stuck repos (expire after 24h):");
    let now = timestamp_secs();
    for (path, info) in repos {
        let age_hrs = (now.saturating_sub(info.stuck_since)) / 3600;
        eprintln!(
            "   {} ({}h ago, {} consecutive failures)",
            path.display(),
            age_hrs,
            info.consecutive_failures
        );
    }
}

pub(crate) fn is_repo_stuck(repo: &Path) -> bool {
    load_stuck_push_repos().contains_key(repo)
}

/// Run startup cleanup: prune stale state from previous runs.
/// Called by both `run_once` (for one-shot sync) and `run_daemon` (on startup).
/// Returns the number of stale index.lock files removed.
/// Watched-repo-vanished ledger update (disappearance doc G2, added
/// 2026-08-21). Called once per discovery pass with the fresh repo set:
/// refreshes last-seen stamps for existing paths, stamps first-vanished
/// on paths that dropped out of discovery, and logs each NEWLY vanished
/// path exactly once per disappearance episode (the persistent CONCERN
/// surfacing lives in `run_repair_concerns`).
pub(crate) fn note_discovered_repos(policy_path: &Path, repos: &[PathBuf]) {
    let now_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let ledger_path = crate::vanished::seen_ledger_path(policy_path);
    let mut ledger = crate::vanished::load_seen_ledger(&ledger_path);
    let current: std::collections::HashSet<String> =
        repos.iter().map(|p| p.display().to_string()).collect();
    let newly_vanished: Vec<String> = ledger
        .iter()
        .filter(|(path, entry)| entry.first_vanished_secs.is_none() && !current.contains(*path))
        .map(|(path, _)| path.clone())
        .collect();
    crate::vanished::update_seen_ledger(&mut ledger, repos, now_secs);
    for path in &newly_vanished {
        eprintln!(
            "🛑 watched repo path VANISHED: {} — no longer discovered under any watch root; restore or re-clone it. Persistently surfaced by `dracon-sync repair concerns` until it returns.",
            path
        );
    }
    crate::vanished::save_seen_ledger(&ledger_path, &ledger);
}

pub(crate) async fn run_startup_cleanup(policy_path: &Path) -> (BTreeSet<PathBuf>, u64) {
    eprintln!("🧹 startup: running cleanup...");
    let policy = match SyncPolicy::load(policy_path) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("⚠️ failed loading policy for startup cleanup: {}", e);
            SyncPolicy::default()
        }
    };
    let roots = policy.watch_root_paths();
    let excluded_dir_names = excluded_dir_names_set(&policy);
    let discovered = discover_git_repos(
        &roots,
        &excluded_dir_names,
        &policy.exclude_repos,
        Some(&policy.system_repo),
    );
    let repo_set: BTreeSet<PathBuf> = discovered.iter().cloned().collect();

    // Prune stuck repos no longer on disk
    let mut stuck_push_repos = load_stuck_push_repos();
    let before = stuck_push_repos.len();
    stuck_push_repos.retain(|repo, _| repo_set.contains(repo));
    if stuck_push_repos.len() != before {
        save_stuck_push_repos(&stuck_push_repos);
        eprintln!(
            "🧹 startup: pruned {} stale stuck repos",
            before - stuck_push_repos.len()
        );
    }

    // Enforce incident ledger retention now
    if let Err(e) = crate::report::enforce_retention_at_startup(policy_path, &policy) {
        eprintln!("⚠️ startup: incident ledger cleanup failed: {}", e);
    }

    // Prune visibility cache for deleted repos
    if let Err(e) = crate::visibility::prune_stale_visibility_cache(&repo_set) {
        eprintln!("⚠️ startup: visibility cache cleanup failed: {}", e);
    }

    note_discovered_repos(policy_path, &repo_set.iter().cloned().collect::<Vec<_>>());

    // Repair broken upstream tracking references (e.g. origin/master: gone)
    let discovered_refs: Vec<PathBuf> = repo_set.iter().cloned().collect();
    let fixed = repair_broken_tracking(&discovered_refs);
    if fixed > 0 {
        eprintln!(
            "🧹 startup: repaired {} broken upstream tracking refs",
            fixed
        );
    }

    // Remove stale index.lock files from crashed git processes. Resolve the
    // checkout's actual gitdir so linked worktrees and nested submodules are
    // checked at the same path used by Git and `IndexLock::acquire`.
    // A lock file with no holding process prevents all git operations, but an
    // unavailable or failing fuser must never be treated as proof that it is
    // stale: retaining the lock is safer than risking concurrent index writes.
    let locks_removed = remove_stale_index_locks(&repo_set, fuser_lock_is_in_use);
    if locks_removed > 0 {
        eprintln!(
            "🧹 startup: removed {} stale .git/index.lock files",
            locks_removed
        );
    }

    (repo_set, locks_removed)
}

/// Walk the just-discovered repos and ensure each submodule declared in
/// `.gitmodules` has its multi-remote set (github / gitlab / codeberg)
/// configured on the **nested** submodule path when that path is checked
/// out on `main`. The daemon syncs the nested path directly (the
/// nested-on-main architecture); it does NOT materialize a standalone
/// worktree at the watch root.
///
/// Materializing standalone worktrees at `/home/dracon/Dev/<name>/` was
/// added 2026-06-30 (goal `mr10pdzr-i495vy`) but contradicted the
/// documented design ("there is no standalone at /home/dracon/Dev/<name>/"),
/// and was removed 2026-07-08 (goal `730eaf2a`): discovery filters the
/// standalone out, so it is never synced, and detached-agent checkouts
/// kept recreating it.
///
/// If the nested submodule is NOT on `main` (detached HEAD or not yet
/// initialized), the daemon simply skips it — it does not create a
/// redundant standalone. Any pre-existing standalone is pruned
/// out-of-band by the operator (`git worktree remove --force`).
pub(crate) async fn materialize_pending_submodules(
    repos: &[PathBuf],
    _roots: &[PathBuf],
    policy: &SyncPolicy,
) {
    for parent in repos {
        let subs = list_submodules(parent);
        for sub in subs {
            // Skip submodules with no tracked SHA (not in
            // parent's index). list_submodules returns these with
            // sha = ""; without a SHA we can't materialize.
            if sub.sha.is_empty() {
                if debug_enabled() {
                    eprintln!(
                        "🐛 {} submodule {} declared in .gitmodules but not tracked in index; skipping materialize",
                        parent.display(),
                        sub.name
                    );
                }
                continue;
            }
            // Compute the candidate worktree path. We anchor on
            // the watch root the parent was found under so the
            // worktree is at the same level as the parent
            // (e.g. /home/dracon/Dev/polis/ for dracon-platform's
            // web-games-polis submodule), not nested inside the
            // parent.
            let worktree_name = Path::new(&sub.path)
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| sub.name.clone());
            // Nested-on-main architecture: the canonical watch path is the
            // nested submodule path inside the parent (e.g.
            // `<parent>/<sub.path>`). The daemon syncs that path directly
            // and must NOT create a standalone worktree at the watch root.
            // Materialization was removed 2026-07-08 (goal `730eaf2a`) because
            // it contradicted the documented design and kept being recreated
            // by detached-agent checkouts.
            let nested_submodule_path = parent.join(&sub.path);
            let nested_on_main = nested_submodule_path.exists()
                && nested_submodule_path.join(".git").exists()
                && is_on_main_branch(&nested_submodule_path);
            if nested_on_main {
                if debug_enabled() {
                    eprintln!(
                        "🐛 skipping materialize for {} (nested submodule at {} is on main, canonical watch path)",
                        sub.name,
                        nested_submodule_path.display()
                    );
                }
                // Still configure remotes on the nested path so
                // the daemon can push from there. Fall through
                // to the multi-remote configure step but using
                // the nested path as the target.
                let repo_override = crate::policy::load_repo_override(&nested_submodule_path);
                // R4-SR-04: unparsable override → configure nothing
                // (same rationale as the standalone path above).
                if repo_override.override_parse_error.is_some() {
                    eprintln!(
                        "🚫 {} skipping remote configure: unparsable .dracon/dracon-sync.toml",
                        nested_submodule_path.display()
                    );
                    continue;
                }
                let mut combined_exclude = repo_override.exclude_remotes.clone();
                // ADDED 2026-07-17 (goal `codeberg-public-only`):
                // same gate as the standalone path above. Nested
                // submodules need the same exclusion so they
                // don't accumulate dead codeberg entries.
                let codeberg_public_only_effective = repo_override
                    .codeberg_public_only
                    .unwrap_or(policy.codeberg_public_only);
                if codeberg_public_only_effective {
                    let cached_priv = crate::visibility::cached_repo_visibility(
                        &nested_submodule_path,
                        policy.sync_visibility_interval_hours,
                    );
                    let skip_codeberg = match cached_priv {
                        Some(true) | None => true,
                        Some(false) => false,
                    };
                    if skip_codeberg && !combined_exclude.iter().any(|e| e == "codeberg") {
                        combined_exclude.push("codeberg".to_string());
                    }
                }
                crate::git::multi_remote::configure_all_remotes(
                    &nested_submodule_path,
                    &policy.remotes,
                    &worktree_name,
                    &combined_exclude,
                );
                continue;
            }
            // Nested submodule is NOT on `main` (detached HEAD, or not yet
            // initialized). Per the nested-on-main architecture the daemon
            // syncs the nested path directly and must NOT materialize a
            // redundant standalone worktree at the watch root: discovery
            // filters the standalone out (so it is never synced), and
            // creating it contradicts the documented design ("there is no
            // standalone at /home/dracon/Dev/<name>/"). Any pre-existing
            // standalone is pruned out-of-band by the operator
            // (`git worktree remove --force`); the daemon simply skips it
            // here.
            continue;
        }
    }
}

/// Returns true if the worktree at `path` is checked out on a real
/// branch (e.g. `main`), not in detached HEAD state. Used by
/// `materialize_pending_submodules` to decide whether the nested
/// submodule path is the canonical watch path (skip standalone
/// materialize) or whether the legacy standalone-at-watch-root is
/// still needed.
///
/// ADDED 2026-07-02 (goal `mr3g843f-lajfpg`).
fn is_on_main_branch(path: &Path) -> bool {
    // We can't directly use `git -C <path> branch --show-current`
    // from a sync context (it would block if a long-running
    // operation is in progress), so we read the worktree's HEAD
    // file directly. For worktree-style checkouts (`.git` file
    // pointing to `<shared_gitdir>/worktrees/<X>`), the HEAD
    // file is at `<shared_gitdir>/worktrees/<X>/HEAD`.
    let dot_git = path.join(".git");
    if !dot_git.exists() {
        return false;
    }
    // For `.git` files (worktree-style), the HEAD is in
    // `<gitdir>/HEAD`. For `.git/` directories (main worktree),
    // the HEAD is `<gitdir>/HEAD`.
    let head_path = if dot_git.is_file() {
        let Ok(content) = std::fs::read_to_string(&dot_git) else {
            return false;
        };
        let Some(rest) = content.trim().strip_prefix("gitdir:") else {
            return false;
        };
        let gitdir_rel = rest.trim();
        let base_canon = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        let resolved = base_canon.join(gitdir_rel);
        let Ok(canon_resolved) = std::fs::canonicalize(&resolved) else {
            return false;
        };
        canon_resolved.join("HEAD")
    } else {
        std::fs::canonicalize(&dot_git)
            .ok()
            .map(|p| p.join("HEAD"))
            .unwrap_or_else(|| dot_git.join("HEAD"))
    };
    let Ok(head_content) = std::fs::read_to_string(&head_path) else {
        return false;
    };
    head_content.starts_with("ref: refs/heads/")
}

pub(crate) async fn run_once(policy_path: &Path) -> Result<()> {
    if let Some(reason) = freeze_reason(policy_path) {
        eprintln!("⏸️ sync frozen ({})", reason);
        return Ok(());
    }

    // Clean up stale state from previous runs (including index.lock files)
    let (repo_set, _) = run_startup_cleanup(policy_path).await;

    let policy = SyncPolicy::load(policy_path)?;
    let excluded_dir_names = excluded_dir_names_set(&policy);

    let mut changed = 0usize;
    for repo in &repo_set {
        // Guard against repo-discovery race
        if !repo.exists() {
            eprintln!(
                "⚠️ {} repo path vanished between discovery and sync, skipping",
                repo.display()
            );
            continue;
        }
        match sync_repo(
            repo,
            &policy,
            &excluded_dir_names,
            0,
            None,
            false,
            Some(policy_path),
        )
        .await
        {
            Ok(SyncOutcome::Synced) => {
                changed += 1;
                println!("🔁 synced {}", repo.display());
            }
            // ADDED 2026-07-21 (v0.112.31, audit H3/F1.3): count as
            // changed (the commit landed) but warn about the push.
            Ok(SyncOutcome::PushFailed) => {
                changed += 1;
                eprintln!("⚠️ {} committed but push failed", repo.display());
            }
            // ADDED 2026-09-18 (v0.113.69): one-shot `sync-all` path
            // never sets commit_only, but the worker can still report
            // AllPaused when every remote is pause-skipped. Count the
            // commit, warn about the pause.
            Ok(SyncOutcome::PushPaused) => {
                changed += 1;
                eprintln!("⏸️ {} committed but push paused", repo.display());
            }
            Ok(SyncOutcome::StagedPending) => {
                eprintln!(
                    "⏳ {} staged epoch has retained follow-up work",
                    repo.display()
                );
            }
            Ok(SyncOutcome::PublicationPending) => {
                eprintln!(
                    "⏳ {} local pass finished; publication remains owned by another process",
                    repo.display()
                );
            }
            Ok(SyncOutcome::NothingToDo)
            | Ok(SyncOutcome::Blocked)
            | Ok(SyncOutcome::BackstopSkipped)
            | Ok(SyncOutcome::OperationDeferred) => {}
            // ADDED 2026-07-21 (v0.112.33, audit M9/F1.8).
            Ok(SyncOutcome::FilterOnly) => {
                println!(
                    "🧹 {} filter-only dirty (nothing real to commit)",
                    repo.display()
                );
            }
            Err(e) => {
                eprintln!("⚠️ sync failed for {}: {:#}", repo.display(), e);
            }
        }
    }

    println!("✅ sync pass complete (repos changed: {})", changed);
    if policy.auto_repair_concerns {
        if let Err(e) = run_repair_concerns(
            policy_path,
            true,
            None,
            Some(policy.push_op_timeout_secs),
            policy.push_retries,
            policy.auto_rewrite_large_blobs,
            ConcernRepairFilter::All,
            false,
        )
        .await
        {
            eprintln!("⚠️ auto-repair concerns failed: {}", e);
        }
    }
    if policy.auto_repair_warns {
        if let Err(e) = run_repair_warns(policy_path, true, None, false).await {
            eprintln!("⚠️ auto-repair warns failed: {}", e);
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(crate) struct RepoActivity {
    fingerprint: String,
    changed_at: Instant,
    /// When the repo first became dirty in this cycle.
    /// Unlike changed_at, this doesn't reset on fingerprint changes.
    dirty_since: Option<Instant>,
    /// When the repo first became ahead of origin (unpushed commits).
    ahead_since: Option<Instant>,
    /// How many commits the repo was ahead of its remotes when this was last
    /// observed. The "Stuck Ahead" alert needs the depth, not just the age:
    /// the daemon sizes a publication by the queue depth, so the depth is what
    /// says how long the round is ALLOWED to take.
    ahead_count: u64,
    /// When the repo first became behind origin (unpulled commits).
    behind_since: Option<Instant>,
    /// Which mirrors have failed consecutively (name → failure info).
    mirror_consecutive_fails: HashMap<String, RemoteFailInfo>,
    failure_count: usize,
    remote_failures: HashMap<String, RemoteFailInfo>,
    /// Cached ownership report for this repo. Re-computed
    /// once per cycle when missing; never re-computed during
    /// the same cycle. The daemon uses this to skip
    /// auto-commit / auto-push for repos classified as
    /// `Unowned` or `Unknown` (when `auto_skip_unowned = true`).
    /// `None` means not yet classified this cycle.
    ownership: Option<crate::ownership::OwnershipReport>,
    /// ADDED 2026-07-21 (v0.112.31, audit H1/F0.2): when the
    /// cached verdict was computed. While the verdict is
    /// `Unowned`/`Unknown`, the daemon re-detects after
    /// `OWNERSHIP_REDETECT_TTL` so operator remediation (fixed
    /// user.email, corrected origin) is picked up WITHOUT a
    /// daemon restart — previously the verdict was cached
    /// forever (verified live 2026-07-21: the daemon skipped
    /// its own source repo for 25 minutes after the config was
    /// fixed, until SIGHUP). Owned verdicts stay sticky (a
    /// transient git error must not flip a good repo into skip
    /// mode).
    ownership_at: Option<Instant>,
    /// ADDED 2026-07-22 (v0.112.37): when the repo first became
    /// continuously Blocked (merge/rebase in progress, commit-
    /// time ownership guard, or another needs-human guard).
    /// Cleared on any non-Blocked outcome. After
    /// `BLOCKED_NOTIFY_THRESHOLD` of continuous blocked time the
    /// daemon fires a desktop notification (throttled).
    blocked_since: Option<Instant>,
    /// ADDED 2026-07-22 (v0.112.37): when the repo first became
    /// continuously Unowned-skipped (ownership guard).
    /// Cleared when the repo classifies as owned again (or the
    /// entry is dropped). After `UNOWNED_NOTIFY_THRESHOLD` the
    /// daemon fires a desktop notification — the F0.2 incident
    /// (daemon's own repo unowned for 25 minutes) had NO
    /// operator signal beyond the journal.
    unowned_since: Option<Instant>,
}

/// Sleep for at most `total`, waking early when `wake()` turns true or
/// the SIGHUP `reload_notify` fires. The daemon's sleeps used to be a
/// single blind `sleep(scan_interval)` (up to 120s+), so a `kill -HUP`
/// soft reset or a `pause`/`resume` marker flip could take a full pulse
/// (plus the cycle body) to land. ADDED 2026-08-11 (audit LOW,
/// daemon.rs:3524-3576): the loop now sleeps in 1s slices and re-checks
/// the wake predicate each slice, so operator remediations take effect
/// within ~1s of the current cycle ending.
async fn sleep_responsive<F>(reload_notify: &tokio::sync::Notify, wake: F, total: Duration)
where
    F: Fn() -> bool,
{
    let deadline = Instant::now() + total;
    loop {
        if wake() || Instant::now() >= deadline {
            return;
        }
        let slice = (deadline - Instant::now()).min(Duration::from_secs(1));
        tokio::select! {
            _ = sleep(slice) => {}
            _ = reload_notify.notified() => return,
        }
    }
}

pub(crate) async fn run_daemon(
    policy_path: PathBuf,
    override_interval_secs: Option<u64>,
) -> Result<()> {
    // Note: Rust's stdio buffers are separate from C's FILE* buffers.
    // When running under systemd (socket-based journal capture), Rust defaults
    // to block buffering. We can't use setvbuf on Rust's handles, so instead
    // we flush stderr at strategic points in the daemon loop (see flush calls below).
    eprintln!("🔄 dracon-sync daemon started");
    // ADDED 2026-11-07: say so, loudly, when this process is NOT executing the
    // installed file. The 2026-11-06 incident ran a replaced binary for 8.5h:
    // every local commit failed, pushes stayed green, and nothing in the log
    // named the cause. Logged once at startup (the condition cannot appear
    // mid-run without a replacement, which the per-commit self-exec gates
    // report) plus once at ERROR level so it stands out.
    match crate::self_executable::probe() {
        Ok(current) if current.is_stale() => {
            eprintln!("❌ stale daemon image: {}", current.diagnosis());
        }
        Ok(_) => {
            veprintln!(2, "daemon image: executing the installed file");
        }
        Err(e) => eprintln!("⚠️ cannot resolve own executable: {e}"),
    }
    let scheduler_epoch = Instant::now();

    let mut activity: HashMap<PathBuf, RepoActivity> = HashMap::new();
    let mut quiet_evidence: HashMap<PathBuf, QuietEvidence> = HashMap::new();
    let mut pending_repos: HashMap<PathBuf, Instant> = HashMap::new();
    let mut initial_repos: HashSet<PathBuf>; // populated after first scan
    let mut repair_cooldowns: HashMap<PathBuf, Instant> = HashMap::new();
    let mut filter_cooldowns: HashMap<PathBuf, Instant> = HashMap::new();
    let mut stage_cooldowns: HashMap<PathBuf, Instant> = HashMap::new();
    // ADDED 2026-07-21 (v0.112.30): per-repo cooldown for the
    // empty-repo root-commit bootstrap. On bootstrap failure (e.g.
    // git user.email not configured anywhere), back off for 5 minutes
    // instead of retrying — and logging — every 1s cycle.
    let mut empty_bootstrap_cooldowns: HashMap<PathBuf, Instant> = HashMap::new();
    // ADDED 2026-07-21 (v0.112.30): per-repo cooldown for the
    // auto-create-on-discovery call (`push_mirror_remotes_create_only`
    // runs `git ls-remote` against every configured remote — an SSH
    // round-trip). The v0.112.29 version ran it every 1s cycle for
    // every not-ready repo, producing 2 SSH connections/sec per empty
    // repo forever. Throttle to one attempt per 5 minutes per repo;
    // the first attempt is immediate (map starts empty).
    let mut auto_create_cooldowns: HashMap<PathBuf, Instant> = HashMap::new();
    // ADDED 2026-07-21 (v0.112.31, audit H7/F1.4): per-repo cooldown
    // for the `count_unpushed_vs_configured_remotes` fallback, which
    // issues one SSH `git ls-remote` per configured remote. The
    // pre-fix ahead-override ran it EVERY 1s cycle for every repo
    // with a missing upstream tracking ref (i.e. every repo whose
    // push is broken) — 2-3 SSH connections/sec/repo forever. After
    // the local-first reorder, the ls-remote path only remains for
    // the "mirror ref exists, synced vs mirror, no upstream" edge;
    // throttle it to one attempt per 5 minutes per repo.
    let mut ls_remote_cooldowns: HashMap<PathBuf, Instant> = HashMap::new();
    // ADDED 2026-07-21 (v0.112.33, audit M2/F1.9): repos whose
    // forge-side repos are confirmed to exist (every auto-create-
    // enabled remote answered `remote_repo_exists == true`, or there
    // was nothing to create). Terminal state for the auto-create-on-
    // discovery block: confirmed repos skip the per-cycle `git remote`
    // subprocess AND the per-300s `ls-remote` hum for the rest of the
    // daemon session. In-memory only (session-long).
    // CHANGED 2026-09-15 (forge-eviction fix): the set moved to
    // `crate::git::multi_remote` (shared `forge_confirmed_*` helpers)
    // so the push-failure path can evict it. A forge repo deleted
    // out-of-band is now re-probed and auto-recreated WITHOUT a
    // restart (previously SIGHUP/restart was the only remediation).
    // (no local set here anymore — see multi_remote.rs)
    // ADDED 2026-07-21 (v0.112.33, audit M4/F1.6): per-repo backoff
    // for the MAX_FAILURES gate. The pre-fix gate abandoned repos
    // FOREVER after 5 failures (no re-probe, no notification). Now
    // the gate re-probes every 15 minutes; an entry here means
    // "backed off until this Instant".
    let mut max_fail_cooldowns: HashMap<PathBuf, Instant> = HashMap::new();
    // CHANGED 2026-07-21 (v0.112.31, audit H5/F1.2): the loop
    // reloads the ledger from disk at the top of every cycle; the
    // startup load below is used for the operator-visible summary of
    // repos entering the daemon already stuck (and keeps the
    // initial assignment read, not dead).
    // ADDED 2026-09-18 (v0.113.69, commit-despite-paused-push): repos
    // whose push is paused (Backoff/Exhausted) but whose commits must
    // keep flowing. The worker gets `commit_only=true` and returns
    // PushPaused (no failure, no ledger write). Entries are added by
    // the stuck-decision arms below and removed on Retry / unstuck /
    // success — a repo absent from the stuck ledger is never commit-only.
    let mut commit_only_repos: std::collections::HashSet<PathBuf> =
        std::collections::HashSet::new();
    let mut stuck_push_repos: HashMap<PathBuf, StuckRepoEntry> = load_stuck_push_repos();
    if !stuck_push_repos.is_empty() {
        eprintln!(
            "📋 startup: {} repo(s) in the stuck-push ledger: {}",
            stuck_push_repos.len(),
            stuck_push_repos
                .iter()
                .map(|(p, e)| format!(
                    "{} ({} failures)",
                    p.file_name().unwrap_or_default().to_string_lossy(),
                    e.consecutive_failures
                ))
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    let mut remote_notify_cooldowns: HashMap<String, Instant> = HashMap::new();
    // ADDED 2026-09-19 (v0.113.77, notification spam): consecutive-fire
    // streaks for the escalating notification throttle. Keys mirror
    // `remote_notify_cooldowns` 1:1 (per repo × alert kind); a cleared
    // condition removes its key, so the map is bounded by live alerts.
    let mut remote_notify_streaks: HashMap<String, usize> = HashMap::new();
    // ADDED 2026-10-03 (audit R3-L14): consecutive negative
    // revalidations of a stale Owned verdict, per repo. Strike 1
    // warns (transient-tolerant); strike 2 adopts the negative
    // verdict so the skip path engages. Cleared on any Owned
    // confirmation; bounded by live repos.
    let mut ownership_revalidate_strikes: HashMap<PathBuf, u32> = HashMap::new();
    // ADDED 2026-09-19 (v0.113.79): restore persisted throttle
    // state so a restart does not re-arm (and re-page) every
    // alert. Expired entries are dropped by the loader.
    let (saved_cooldowns, saved_streaks) = load_notify_state();
    remote_notify_cooldowns.extend(saved_cooldowns);
    remote_notify_streaks.extend(saved_streaks);
    // ADDED 2026-09-19 (v0.113.80): same-entry persistence gate
    // for the pile-up alert. Keyed by repo; pruned to live
    // activity with the other liveness maps.
    let mut stale_oldest_seen: HashMap<PathBuf, (PathBuf, u64, Instant)> = HashMap::new();
    // Visibility refresh historically ran only inside `sync_repo`
    // (maybe_sync_visibility_and_metadata) — but the daemon's fast
    // path skips dispatch entirely for clean+synced repos, so an
    // idle repo whose cache was pruned/missing NEVER re-probed and
    // its REPO-cell lock icon stayed blank forever (pi-length-
    // continue / bookmarks-new-tab / folder-auto-banner-fab). This
    // sweep refreshes stale caches for ALL watched repos on the
    // policy interval, decoupled from sync dispatch.
    let mut last_visibility_sweep: Option<Instant> = None;
    let mut cycle_count: u64 = 0;
    // Repos with an active `sync_repo` task. The COLLECT phase
    // consults this set and skips re-dispatching repos that already
    // have an in-flight task. This is the no-redispatch invariant:
    // once we start a push, we don't start another one for the same
    // repo until the in-flight one completes (success or failure).
    // Without this, a slow push (e.g. dracon-platform's 60s timeout
    // on a 19-commit reorg) causes the next cycle to dispatch a
    // *second* push for the same repo while the first is still
    // running, saturating the SSH agent and network, and creating a
    // 2-3 minute "traffic jam" that delays smaller pushes (1-commit
    // rust-ai-web-auto, folder-auto-banner, one-mil-girls.deprecated).
    let mut in_flight: HashSet<PathBuf> = HashSet::new();
    // ADDED 2026-07-21 (v0.112.33, audit M8/F1.14): persistent
    // registry of sync tasks that outlived their cycle's
    // trailing-drain deadline. The pre-fix code force-cleared
    // `in_flight` for those repos while their tasks kept running
    // (detached), so the next cycle RE-DISPATCHED the same repo —
    // two concurrent `sync_repo` executions on one repo (index.lock
    // contention → one fails; concurrent pushes → phantom stuck-
    // ledger failures). Now unfinished tasks move here, the repo
    // STAYS in `in_flight` (no duplicate dispatch), and the late
    // result is applied when the task actually finishes.
    // `detached_since` tracks registry residence for reporting only.
    // SyncRecovery times execution after permit acquisition. (R4-SC-07: the M1
    // `detached_discard` stale-result map is gone — nothing is ever
    // force-cleared, so there is no stale result to drop.)
    let mut detached_syncs: FuturesUnordered<SyncTrioJoin> = FuturesUnordered::new();
    let mut detached_since: HashMap<PathBuf, Instant> = HashMap::new();
    // Abort the actual sync worker, not its result-collecting wrapper.
    // Ownership survives cancellation until the wrapper observes its join.
    let mut sync_workers: HashMap<PathBuf, tokio::task::AbortHandle> = HashMap::new();
    let mut sync_recovery = recovery::SyncRecovery::default();
    let mut probe_admitted: HashMap<PathBuf, Instant> = HashMap::new();
    // FIXED 2026-10-03 (audit R4-SC-03): enforce
    // `policy.sem_max_concurrent_sync` (default 4). The field, the
    // COLLECT-phase comment, and the smoke test all claimed the
    // bound, but no semaphore ever existed in this lineage — a
    // fully-dirty fleet spawned N concurrent sync_repo workers
    // with git subprocesses and multi-minute pack measurements
    // (the self-stampede the status/classification caps above
    // were built to stop). One semaphore for the daemon's life,
    // sized from the startup config; each worker holds a permit
    // across its sync_repo call. Queued workers still hold their
    // in_flight reservation, so the no-redispatch invariant is
    // unaffected.
    let sync_semaphore = Arc::new(tokio::sync::Semaphore::new(initial_sync_concurrency_limit(
        &policy_path,
    )));
    // Forge provisioning may do network I/O. Retain one owner per repo,
    // keeping it off the serial scan and mutually exclusive with sync.
    let mut provisioning_jobs: HashMap<PathBuf, tokio::task::JoinHandle<()>> = HashMap::new();
    let mut spool_maintenance: Option<tokio::task::JoinHandle<()>> = None;
    let mut last_spool_repo = PathBuf::new();
    let mut next_spool_maintenance = Instant::now() + Duration::from_secs(60);
    let mut branch_retry_after: HashMap<PathBuf, Instant> = HashMap::new();
    // Per-repo classification jobs (filter-aware `git diff HEAD` +
    // untracked listing). Spawned outside the pulse loop so a slow or
    // failing required clean filter in one repo cannot stall the
    // inspection of other repositories within the same pulse; each
    // result is consumed the next time the scheduler reaches the
    // repo. One job per repo is retained at a time (pending_registry).
    let mut classification_jobs: FuturesUnordered<ClassificationJoin> = FuturesUnordered::new();
    let mut classification_results: HashMap<
        PathBuf,
        (
            Result<Vec<dracon_git::types::DiffFile>, anyhow::Error>,
            Instant,
        ),
    > = HashMap::new();
    let mut classification_pending: HashSet<PathBuf> = HashSet::new();
    // ADDED 2026-09-18 (v0.113.65): spawn instant per pending
    // reservation, backing the scaled pending watchdog at pulse and repo
    // boundaries. A reservation exceeding 3x its job budget requests owned
    // cancellation; only a collected join releases it for a later retry.
    let mut classification_pending_since: HashMap<PathBuf, (Instant, Duration)> = HashMap::new();
    // ADDED 2026-09-18 (v0.113.67): dispatch-hold snapshot + last-dispatch
    // liveness. `dispatch_holds` records (reason, since) at each silent
    // skip site so the per-cycle snapshot file and the starved alert can
    // name the hold; `last_dispatch` stamps every successful reservation
    // so steady-but-slow repos never trip the starvation alert. Both are
    // pruned to the live `activity` set at persist time (see
    // `prune_repo_liveness`).
    let mut dispatch_holds: HashMap<PathBuf, (String, Instant)> = HashMap::new();
    let mut last_dispatch: HashMap<PathBuf, Instant> = HashMap::new();
    // Dirty age still belongs to the worktree. Only the alert's undispatched
    // clock ignores the time when the memory brake denied new work.
    let mut last_memory_hold = None;
    let mut classification_failures: HashMap<PathBuf, usize> = HashMap::new();
    let mut classification_cooldowns: HashMap<PathBuf, Instant> = HashMap::new();
    // ADDED 2026-09-18 (v0.113.74, firehose fairness): pipelined
    // status inspection. At most one status task per repo; ready
    // results collect at the repo boundary without blocking the
    // scan, so a giant repo's multi-second status never
    // head-of-line-blocks the repos behind it. Spawn instants back
    // the 30s result-staleness bound.
    let mut status_jobs: FuturesUnordered<StatusJoin> = FuturesUnordered::new();
    let mut repository_discovery = discovery_scheduler::Discovery::new();
    let mut status_pending: HashSet<PathBuf> = HashSet::new();
    let mut status_spawned_at: HashMap<PathBuf, Instant> = HashMap::new();
    // Failed inspectors must yield the global slots to other repositories.
    // A cold filtered index may need one longer cache-warming pass.
    // Keep the normal timeout for other repos and the original freshness
    // cutoff: a long success warms Git, then a fresh probe admits work.
    let mut cold_retries = HashSet::new();
    let mut status_retry_after: HashMap<PathBuf, Instant> = HashMap::new();
    // ADDED 2026-09-20 (v0.113.85): abort handles for wedged status /
    // classification tasks. Dropping a reservation without aborting
    // the task leaks it (the `git` child runs on, and the next probe piles
    // on top). Owner IDs and cancellation state survive until join collection.
    let mut status_abort_handles: HashMap<PathBuf, ProbeOwner> = HashMap::new();
    let mut classification_abort_handles: HashMap<PathBuf, ProbeOwner> = HashMap::new();
    // ADDED 2026-09-20 (v0.113.85): throttle map for aging-hold
    // warnings (one line per repo per 5 min while held past 60s).
    let mut hold_warn_cooldowns: HashMap<String, Instant> = HashMap::new();
    let mut status_results: HashMap<PathBuf, (Result<StatusSnapshot, anyhow::Error>, Instant)> =
        HashMap::new();
    // ADDED 2026-09-18 (v0.113.74, firehose fairness): per-repo
    // pile window (prev untracked count, cumulative arrival/drain
    // files, window start) backing the rate-aware pile alert.
    // Pruned to the live activity set at persist time.
    let mut pile_watch: HashMap<PathBuf, (u64, u64, u64, Instant)> = HashMap::new();

    // ── Startup cleanup: prune stale state from previous runs ──
    // ADDED 2026-11-13: a previous daemon that died mid-push leaves its
    // isolated push unit running; stop it before this daemon pushes the same
    // repository. Daemon start only — `run_once` may run beside a live daemon
    // and must never stop that daemon's in-flight pushes.
    crate::containment::record_daemon_start();
    crate::git::push_unit::stop_orphaned_push_units().await;
    let (repo_set, _) = run_startup_cleanup(&policy_path).await;
    initial_repos = repo_set.iter().cloned().collect();
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_sigterm = shutdown.clone();
    let shutdown_sigint = shutdown.clone();
    let reload = Arc::new(AtomicBool::new(false));
    let reload_sighup = reload.clone();
    // ADDED 2026-08-11 (audit LOW, daemon.rs:3524-3576): wake channel
    // for the SIGHUP handler — the loop's sleeps are
    // `select!({sleep, notified})`, so `kill -HUP` ends a sleep
    // immediately instead of waiting out a full pulse interval. The
    // reload AtomicBool remains the source of truth (a notify fired
    // while no waiter was registered is harmless — the flag is still
    // seen at loop top).
    let reload_notify = Arc::new(tokio::sync::Notify::new());
    let reload_notify_sighup = reload_notify.clone();

    tokio::spawn(async move {
        if let Ok(mut sig) = tokio::signal::unix::signal(SignalKind::terminate()) {
            sig.recv().await;
            veprintln!(1, "sync: received SIGTERM, shutting down gracefully...");
            shutdown_sigterm.store(true, Ordering::SeqCst);
        } else {
            eprintln!("sync: failed to set up SIGTERM handler");
        }
    });

    tokio::spawn(async move {
        if let Ok(mut sig) = tokio::signal::unix::signal(SignalKind::interrupt()) {
            sig.recv().await;
            veprintln!(1, "sync: received SIGINT, shutting down gracefully...");
            shutdown_sigint.store(true, Ordering::SeqCst);
        } else {
            eprintln!("sync: failed to set up SIGINT handler");
        }
    });

    tokio::spawn(async move {
        if let Ok(mut sig) = tokio::signal::unix::signal(SignalKind::hangup()) {
            while sig.recv().await.is_some() {
                veprintln!(1, "sync: received SIGHUP, will reload policy...");
                reload_sighup.store(true, Ordering::SeqCst);
                // Wake any responsive sleep so the reload lands as
                // soon as the current cycle body ends (2026-08-11).
                reload_notify_sighup.notify_waiters();
            }
        } else {
            eprintln!("sync: failed to set up SIGHUP handler");
        }
    });

    while !shutdown.load(Ordering::SeqCst) {
        let cycle_started = Instant::now();
        if debug_enabled() {
            eprintln!("scheduler: pulse_start unix_ms={}", scheduler_unix_ms());
        }
        if reload.load(Ordering::SeqCst) {
            reload.store(false, Ordering::SeqCst);
            match SyncPolicy::load(&policy_path) {
                Ok(p) => {
                    veprintln!(
                        2,
                        "sync: policy reloaded on SIGHUP (watch_root={} repos, excluded={})",
                        p.watch_root_paths().len(),
                        p.exclude_repos.len()
                    );
                    activity.clear();
                    repair_cooldowns.clear();
                    filter_cooldowns.clear();
                    stage_cooldowns.clear();
                    // ADDED 2026-07-21 (v0.112.31, audit H4/F1.1):
                    // also reset the notification throttle map so a
                    // SIGHUP (= operator soft-reset after remediation)
                    // re-arms all throttled notifications.
                    remote_notify_cooldowns.clear();
                    // ADDED 2026-07-21 (v0.112.33, audit M7/F1.13):
                    // clear the remaining cooldown maps and reload the
                    // stuck-push ledger — the pre-fix SIGHUP cleared an
                    // inconsistent subset, so an operator who fixed a
                    // repo and poked the daemon still waited out the
                    // bootstrap/auto-create/ls-remote backoffs, and an
                    // `unstuck` on disk was invisible to the in-memory
                    // map until the 5-min retry fired. SIGHUP = full
                    // soft reset (in_flight is deliberately left
                    // alone: its tasks are still running).
                    empty_bootstrap_cooldowns.clear();
                    auto_create_cooldowns.clear();
                    ls_remote_cooldowns.clear();
                    pending_repos.clear();
                    crate::git::multi_remote::forge_confirmed_clear();
                    max_fail_cooldowns.clear();
                    // NOTE (v0.112.33, audit M7/F1.13): the stuck-push
                    // ledger needs no explicit reload here — the H5
                    // per-cycle reload at the top of the loop picks
                    // up any `unstuck` disk edit on the next cycle
                    // automatically.
                }
                Err(e) => eprintln!("sync: SIGHUP policy reload failed: {}", e),
            }
        }
        let policy = match SyncPolicy::load(&policy_path) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("⚠️ failed loading policy: {}", e);
                sleep(Duration::from_secs(2)).await;
                continue;
            }
        };
        let scan_interval = override_interval_secs
            .unwrap_or(policy.pulse_interval_secs)
            .max(1);
        // v0.113.73 forge-degraded: poll incident recovery once per
        // cycle (one small JSON read; writes only on change) and
        // alert once per recovered host.
        for host in crate::forge::poll_forge_recovery(crate::policy::timestamp_secs()) {
            eprintln!(
                "✅ forge recovered: {} — per-repo push alerts re-armed",
                host
            );
            let alert_anchor = policy
                .watch_root_paths()
                .into_iter()
                .next()
                .unwrap_or_else(|| PathBuf::from("."));
            crate::report::record_sync_alert(
                &alert_anchor,
                "Forge Incident Resolved",
                &format!(
                    "{}: transient window quiet; per-repo push alerts re-armed",
                    host
                ),
            );
        }
        // CHANGED 2026-08-11 (audit LOW, daemon.rs:3524-3576): the
        // freeze marker used to be checked only after repo discovery
        // and the sleeps were blind — a `pause` could land a full
        // pulse + discovery late, and a `resume` while frozen waited
        // out a whole scan_interval. The check now also runs here at
        // loop top, and both freeze sleeps wake on SIGHUP and on
        // marker flips, so pause and resume take effect within ~1s of
        // the current cycle ending.
        if let Some(reason) = freeze_reason(&policy_path) {
            if let Some(job) = spool_maintenance.take() {
                job.abort();
                let _ = job.await;
            }
            log_paused(&reason);
            scheduler_evidence::save(&scheduler_evidence::Snapshot::empty("paused"));
            sleep_responsive(
                &reload_notify,
                || freeze_reason(&policy_path).is_none(),
                Duration::from_secs(scan_interval),
            )
            .await;
            continue;
        }
        // Lifecycle collection is independent of discovery admission. A first
        // or changed-scope walk may be slow, but must not pin completed probe
        // owners or prevent cancellation of existing inspections. This does
        // not admit repositories from an obsolete discovery snapshot.
        collect_ready_classifications(
            &mut classification_jobs,
            &mut classification_pending,
            &mut classification_abort_handles,
            &mut classification_pending_since,
            &mut classification_results,
            &mut classification_failures,
        );
        collect_ready_status(
            &mut status_jobs,
            &mut status_pending,
            &mut status_abort_handles,
            &mut status_spawned_at,
            &mut status_results,
        );
        let sweep_now = Instant::now();
        for repo in status_pending.clone() {
            if abort_wedged_status_inspection(
                &mut status_pending,
                &mut status_spawned_at,
                &mut status_abort_handles,
                &repo,
                sweep_now,
            ) {
                cold_retries.insert(repo.clone());
                status_retry_after.insert(repo.clone(), sweep_now + STATUS_RETRY_COOLDOWN);
                eprintln!(
                    "⚠️ {} status recovery requested; waiting for owned join",
                    repo.display()
                );
            }
        }
        for repo in classification_pending.clone() {
            if abort_wedged_classification(
                &mut classification_pending,
                &mut classification_pending_since,
                &mut classification_abort_handles,
                &repo,
                sweep_now,
            ) {
                eprintln!(
                    "⚠️ {} classification recovery requested; waiting for owned join",
                    repo.display()
                );
            }
        }
        // Existing worker lifecycle must also advance while discovery is
        // refreshing. No new repo is admitted here; only already-owned joins
        // are applied. In particular, a scope change cannot pin reservations
        // or defer the running-worker cancellation deadline indefinitely.
        while let Some((repo, remote_failures, sync_res)) =
            next_ready_result(&mut detached_syncs).await
        {
            release_sync_owner(
                &repo,
                &mut in_flight,
                &mut sync_workers,
                &mut HashSet::new(),
                &mut detached_since,
            );
            crate::daemon::scheduler_evidence::worker_idle(&repo);
            sync_recovery.finish(&repo, sync_res.is_err(), Instant::now());
            if let Some(entry) = activity.get_mut(&repo) {
                match apply_outcome(
                    &repo,
                    &sync_res,
                    remote_failures,
                    entry,
                    &mut stage_cooldowns,
                    &mut stuck_push_repos,
                    true,
                ) {
                    ApplyOutcome::Success => {
                        max_fail_cooldowns.remove(&repo);
                        activity.remove(&repo);
                    }
                    ApplyOutcome::Failure => {
                        entry.failure_count += 1;
                        entry.blocked_since = None;
                    }
                    _ => {}
                }
            }
        }
        for repo in sync_recovery.expired(Instant::now(), Duration::from_secs(900)) {
            eprintln!("⚠️ {} sync task exceeded its execution budget — requesting cancellation; retaining ownership until worker joins", repo.display());
            request_worker_cancellation(&sync_workers, &repo);
        }
        let inactivity_delay = Duration::from_secs(policy.inactivity_push_delay_secs.max(1));
        let mut next_quiet_deadline: Option<Instant> = None;
        let roots = policy.watch_root_paths();
        let excluded_dir_names = excluded_dir_names_set(&policy);
        let Some(repos) = repository_discovery
            .poll(discovery_scheduler::Scope {
                roots: roots.clone(),
                excluded_dirs: excluded_dir_names.clone(),
                excluded_repos: policy.exclude_repos.clone(),
                system_repo: policy.system_repo.clone(),
            })
            .await
        else {
            // Initial discovery or changed watch configuration: do not prune
            // fleet state using an empty/partial/previous-scope snapshot.
            save_in_flight(&in_flight);
            let probes = status_pending
                .union(&classification_pending)
                .cloned()
                .collect();
            let maintenance = provisioning_jobs.keys().cloned().collect();
            let retry_maps = [
                &status_retry_after,
                &classification_cooldowns,
                &branch_retry_after,
                &max_fail_cooldowns,
                &stage_cooldowns,
            ];
            let mut snapshot = scheduler_evidence::build(
                scheduler_evidence::Inputs {
                    activity: &activity,
                    eligible: &HashSet::new(),
                    probes: &probes,
                    maintenance: &maintenance,
                    retries: &retry_maps,
                    recovery: &sync_recovery,
                    admitted: &last_dispatch,
                },
                Instant::now(),
                scheduler_evidence::epoch(),
            );
            snapshot.mode = "discovering".into();
            scheduler_evidence::save(&snapshot);
            sleep_responsive(
                &reload_notify,
                || freeze_reason(&policy_path).is_some(),
                Duration::from_secs(1),
            )
            .await;
            continue;
        };
        note_discovered_repos(&policy_path, &repos);
        // Submodule pass: configure multi-remote push for
        // nested-on-`main` submodules. CHANGED 2026-09-09 (audit F33):
        // the old comment described the pre-730eaf2a design (materialize
        // declared submodules as standalone worktrees under the watch
        // root) — that path was removed 2026-07-08 and the function is
        // now remote-config-only; it NEVER creates a worktree. Failures
        // are logged but do NOT abort the daemon cycle.
        //
        // ADDED 2026-06-30, goal `mr10pdzr-i495vy`.
        materialize_pending_submodules(&repos, &roots, &policy).await;
        // Re-discover after materialize so the newly created
        // worktrees are picked up by the standard report path.
        let mut to_sync: Vec<(PathBuf, SyncTaskJoin)> = Vec::new();
        let mut evidence_eligible = HashSet::new();
        let repo_set: BTreeSet<PathBuf> = repos.iter().cloned().collect();

        activity.retain(|repo, _| {
            let keep = repo_set.contains(repo);
            if !keep {
                initial_repos.remove(repo);
            }
            keep
        });
        pending_repos.retain(|repo, _| repo_set.contains(repo));
        repair_cooldowns.retain(|repo, _| repo_set.contains(repo));
        filter_cooldowns.retain(|repo, _| repo_set.contains(repo));
        empty_bootstrap_cooldowns.retain(|repo, _| repo_set.contains(repo));
        auto_create_cooldowns.retain(|repo, _| repo_set.contains(repo));
        ls_remote_cooldowns.retain(|repo, _| repo_set.contains(repo));
        crate::git::multi_remote::forge_confirmed_prune_alive(&repo_set);
        max_fail_cooldowns.retain(|repo, _| repo_set.contains(repo));
        // ADDED 2026-10-05 (stale-lock janitor): the same sweep that
        // runs at startup, every pulse. A lock created mid-session
        // (crashed git, killed stage task) previously sat until the
        // next daemon restart — dracon-platform stalled 6h on
        // 2026-10-05. Cheap in the common case (one stat per repo;
        // fuser runs only where a lock file actually exists).
        remove_stale_index_locks(&repo_set, fuser_lock_is_in_use);
        // CHANGED 2026-07-21 (v0.112.31, audit H5/F1.2): reload the
        // stuck-push ledger from disk EVERY cycle instead of using
        // the map loaded once at startup. `record_push_failure` /
        // `record_push_success` (called from spawned sync tasks)
        // load → mutate → save the DISK file; without the reload the
        // loop's skip/retry check never saw runtime failures (the
        // documented 5-min backoff never fired for any repo that got
        // stuck after daemon start). The file is tiny and written
        // atomically, so a per-cycle read is cheap and races are
        // benign (worst case: one-cycle-stale view).
        stuck_push_repos = load_stuck_push_repos();
        stuck_push_repos.retain(|repo, _| repo_set.contains(repo));

        // Periodic broken tracking repair (every ~5 min at 1s interval)
        cycle_count += 1;
        if cycle_count.is_multiple_of(300) {
            let repo_refs: Vec<PathBuf> = repo_set.iter().cloned().collect();
            repair_broken_tracking(&repo_refs);
        }

        // Periodic incident ledger pruning (every ~30 min at 1s interval)
        if cycle_count.is_multiple_of(1800) {
            let ledger_path = crate::report::incident_ledger_path(policy_path.as_ref());
            if ledger_path.exists() {
                if let Ok(p) = SyncPolicy::load(policy_path.as_ref()) {
                    if let Ok(removed) = crate::report::enforce_retention(&ledger_path, &p) {
                        if removed > 0 {
                            eprintln!("🧹 periodic: pruned {} stale incident entries", removed,);
                        }
                    }
                }
            }
        }

        if let Some(reason) = freeze_reason(&policy_path) {
            if let Some(job) = spool_maintenance.take() {
                job.abort();
                let _ = job.await;
            }
            log_paused(&reason);
            scheduler_evidence::save(&scheduler_evidence::Snapshot::empty("paused"));
            // CHANGED 2026-08-11 (audit LOW): responsive sleep — a
            // `resume` (marker removed) or SIGHUP wakes this early
            // instead of waiting out a full scan_interval.
            sleep_responsive(
                &reload_notify,
                || freeze_reason(&policy_path).is_none(),
                Duration::from_secs(scan_interval),
            )
            .await;
            continue;
        }

        // Deadline-first scan order (2026-09-17, convergence goal): the
        // cycle body (per-repo status/inspection × N repos) can overrun the
        // 1s pulse (measured pulse gaps 1.5–1.9s with 5 repos under load),
        // so a repo whose quiet window expired mid-cycle must not wait for
        // every later position in the scan. Repos already eligible at cycle
        // start receive priority hints; least-recent admission below prevents
        // those hints from indefinitely starving repositories without status.
        // Total cycle cost is unchanged — this removes the ARBITRARY part of
        // the delay (scan position), which is exactly the contract's
        // "first available pulse" requirement.
        let mut repos: Vec<PathBuf> = repos;
        let scan_started = Instant::now();
        let due: BTreeSet<PathBuf> = activity
            .iter()
            .filter(|(repo_path, entry)| {
                let quiet_expired = entry.changed_at + inactivity_delay <= scan_started;
                let starve_expired = entry
                    .dirty_since
                    .is_some_and(|since| since + Duration::from_secs(5) <= scan_started);
                (quiet_expired || starve_expired) && !in_flight.contains(*repo_path)
            })
            .map(|(repo_path, _)| repo_path.clone())
            .collect();
        // Due work first, then ready classification results before unknown
        // repos. A ready result can establish an older filesystem quiet
        // anchor than the provisional status clock used by `due` above.
        // Prioritizing its inspection avoids charging it for every unknown
        // peer before that anchor is resolved. This is a scheduling hint:
        // the normal eligibility, ownership and filter gates still apply.
        // Stable ordering preserves discovery order within each tier.
        repos.sort_by_key(|repo| {
            scan_priority(
                due.contains(repo),
                matches!(classification_results.get(repo), Some((Ok(_), _))),
                activity.get(repo).is_some_and(|entry| {
                    entry.dirty_since.is_none() && !entry.fingerprint.is_empty()
                }),
            )
        });
        probe_admitted.retain(|repo, _| repo_set.contains(repo));
        recovery::fair_probe_order(&mut repos, &probe_admitted);
        if !due.is_empty() && debug_enabled() {
            eprintln!(
                "scheduler: deadline_first_order n={} due={:?}",
                due.len(),
                due.iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
            );
        }
        // ADDED 2026-09-20 (v0.113.84): per-cycle summary-issue set.
        // Every alert site below pushes (repo, reason) here whenever its
        // CONDITION holds — ungated by throttle/coalesce (those gate only
        // the alerts-log record). The set is re-derived each cycle and
        // synced once at cycle end, so the tray shows live conditions
        // with no flap and the content-hash gate suppresses re-shows.
        let mut summary_issues: Vec<(String, String)> = Vec::new();
        let status_coverage = Arc::new(repos.iter().cloned().collect::<BTreeSet<_>>());
        for repo in repos {
            // Clone policy at each repo iteration for a consistent snapshot.
            // If the policy is reloaded mid-cycle (SIGHUP), this repo still
            // operates on the policy version it was started with.
            let policy = policy.clone();

            // Guard against repo-discovery race: if a repo was deleted between
            // discovery and processing, skip it and clean up tracking.
            if !repo.exists() {
                if debug_enabled() {
                    eprintln!("⏳ {} repo path vanished, skipping", repo.display());
                }
                activity.remove(&repo);
                initial_repos.remove(&repo);
                continue;
            }

            // Skip all repo maintenance/status work while a worker owns it.
            // This guard must cover both clean and dirty classification paths.
            if in_flight.contains(&repo) || !sync_recovery.ready(&repo, Instant::now()) {
                continue;
            }
            if let Some(job) = provisioning_jobs.get(&repo) {
                if !job.is_finished() {
                    continue;
                }
                if let Some(job) = provisioning_jobs.remove(&repo) {
                    let result = job.await;
                    scheduler_evidence::worker_idle(&repo);
                    if let Err(error) = result {
                        eprintln!(
                            "⚠️ {} repository maintenance task failed: {}",
                            repo.display(),
                            error
                        );
                    }
                }
            }
            let now = Instant::now();

            // CHANGED 2026-06-20: newly discovered repos may be empty or may
            // already have local commits. In both cases, if they have no remotes
            // yet, configure the standard mirror remotes before any readiness
            // or push decision. This fixes the `git init`-then-no-remotes gap
            // without overwriting operator-configured remotes.
            configure_standard_remotes_if_missing(&repo, &policy);

            // CHANGED 2026-07-21 (v0.112.29): for repos that have remotes
            // configured but the corresponding forge-side repo may not
            // exist yet (typical for a brand-new `git init` repo, or a
            // freshly-cloned standalone that has yet to be auto-created
            // on github/gitlab), attempt to auto-create the forge repos
            // BEFORE the `is_repo_ready` check. This way, an empty local
            // repo with no commits still gets created on github/gitlab —
            // when the operator's first commit lands, the daemon can
            // push without the "src refspec HEAD does not match any"
            // failure mode. `auto_create_all_remotes` is idempotent:
            // each remote is checked via `git ls-remote` first
            // (`remote_repo_exists`), so already-created repos are
            // skipped. The check is bounded by the per-remote
            // `auto_create` flag (codeberg defaults to false since
            // v0.112.28's quota posture).
            //
            // Without this fix, the daemon logs "configuring standard
            // mirror remotes" on first detection, then `is_repo_ready`
            // returns false for an empty repo, and the daemon `continue`s
            // forever — never creating the github/gitlab repos. The user
            // sees a persistent "❌ CONCERN · run dracon-sync repair concerns --apply
            // (set upstream)" until they make their first commit, at
            // which point the daemon finally tries to push (and the
            // missing github repo means it fails with "Repository not
            // found"). Symptom: newly-`git init`'d repos appear broken
            // for the entire pre-commit window. See
            // `docs/design/empty-repo-auto-create-fix-2026-07-21.md` for
            // the full reproduction log.
            //
            // Note: we do NOT also call `push_to_all_remotes` here —
            // pushing an empty repo fails with "src refspec HEAD does
            // not match any". The first push waits until the operator
            // makes their first commit, at which point the regular
            // `is_repo_ready` path runs.
            if !policy.remotes.is_empty()
                && !crate::git::multi_remote::forge_confirmed_contains(&repo)
            {
                let any_remote_configured =
                    !crate::git::multi_remote::list_remotes(&repo).is_empty();
                // CHANGED 2026-07-21 (v0.112.30): throttle the
                // create-only auto-create to one attempt per 5 minutes
                // per repo. The v0.112.29 version ran on every 1s
                // cycle for every not-ready repo; each attempt issues
                // `git ls-remote` (SSH round-trip) per configured
                // remote, so a permanently-empty repo produced 2 SSH
                // connections/sec indefinitely.
                let auto_create_cooled = auto_create_cooldowns
                    .get(&repo)
                    .is_some_and(|until| now < *until);
                if any_remote_configured && !auto_create_cooled {
                    auto_create_cooldowns.insert(repo.clone(), now + Duration::from_secs(300));
                    let provisioning_repo = repo.clone();
                    let provisioning_policy = policy.clone();
                    provisioning_jobs.insert(repo.clone(), tokio::spawn(async move {
                    let repo = provisioning_repo;
                    let policy = provisioning_policy;
                    let repo_override_for_create = crate::policy::load_repo_override(&repo);
                    // R4-SR-04: unparsable override → create nothing (the
                    // intended exclude_remotes are unknown; creating forge
                    // repos now would cement remotes the operator tried to
                    // refuse). Retried on the 300s cooldown; self-heals.
                    if repo_override_for_create.override_parse_error.is_some() {
                        eprintln!(
                            "🚫 {} skipping mirror auto-create: unparsable .dracon/dracon-sync.toml",
                            repo.display()
                        );
                        return;
                    }
                    let create_results = crate::git::multi_remote::push_mirror_remotes_create_only(
                        &repo,
                        &policy.remotes,
                        true, // mirror the same `private = true` default
                        // as `sync.rs:1489` (push_mirror_remotes caller).
                        // Per-repo visibility overrides via
                        // `make-public` / `make-private` already exist;
                        // for the auto-create-on-discovery flow we
                        // default to private.
                        &repo_override_for_create.exclude_remotes,
                        repo_override_for_create.auto_create_on_codeberg,
                        policy.sync_visibility_interval_hours,
                    )
                    .await;
                    // ADDED 2026-07-21 (v0.112.33, audit M2/F1.9):
                    // terminal state — once every auto-create-enabled
                    // remote answers `remote_repo_exists == true`
                    // (or there is nothing to create), stop the
                    // per-300s `ls-remote` hum AND the per-cycle
                    // `git remote` subprocess for this repo for the
                    // rest of the daemon session. The pre-fix block
                    // charged every fully-synced repo forever, existing
                    // solely to cover the first-boot window of
                    // brand-new repos. A forge repo deleted LATER is
                    // out of scope (the push fails loudly and the
                    // operator intervenes; SIGHUP/restart resets the
                    // set).
                    let mut all_ok = true;
                    for (name, result) in &create_results {
                        if let Err(e) = result {
                            all_ok = false;
                            if debug_enabled() {
                                eprintln!(
                                    "⏳ {} auto-create on {} skipped: {}",
                                    repo.display(),
                                    name,
                                    e
                                );
                            }
                        } else if debug_enabled() {
                            eprintln!("🆕 {} auto-created on {}", repo.display(), name);
                        }
                    }
                    // Public-only Codeberg is dynamic: an unknown/private
                    // visibility result can become public after the next
                    // refresh. Do not mark the repo terminally confirmed
                    // while a missing Codeberg mirror is still eligible for
                    // a future public auto-provisioning decision.
                    let repo_override_for_visibility = crate::policy::load_repo_override(&repo);
                    let codeberg_public_only = repo_override_for_visibility
                        .codeberg_public_only
                        .unwrap_or(policy.codeberg_public_only);
                    let codeberg_configured = policy.remotes.iter().any(|r| {
                        matches!(r.effective_auth_type(), crate::policy::AuthType::Codeberg)
                    });
                    let codeberg_waiting_for_visibility = codeberg_configured
                        && codeberg_public_only
                        && repo_override_for_visibility.auto_create_on_codeberg != Some(false)
                        && !crate::git::multi_remote::has_codeberg_tracking_ref(&repo)
                        && crate::visibility::cached_repo_visibility(
                            &repo,
                            policy.sync_visibility_interval_hours,
                        ) != Some(false);
                    if codeberg_waiting_for_visibility {
                        all_ok = false;
                        if debug_enabled() {
                            eprintln!(
                                "⏳ {} Codeberg auto-create remains eligible after visibility refresh",
                                repo.display()
                            );
                        }
                    }
                    if all_ok {
                        crate::git::multi_remote::forge_confirmed_insert(&repo);
                    }
                    }));
                    // No local mutation or sync dispatch until provisioning
                    // joins. Other repositories continue on this pulse.
                    continue;
                }
            }

            if !is_repo_ready(&repo) {
                // CHANGED 2026-07-21 (v0.112.30): for *stable* empty
                // repos (operator ran `git init`, added files, no
                // commits yet — NOT mid-clone), create the root commit
                // here so the next cycle's normal flow can push it.
                // Previously the daemon `continue`d forever on empty
                // repos: the `sync_repo` bootstrap was unreachable
                // (dispatch happens after this check) and the repo
                // sat at "❌ CONCERN · no commits yet" until the
                // operator committed manually. `is_stable_empty_repo`
                // distinguishes operator-init from mid-clone (lock
                // files + in-flight pack downloads); the bootstrap
                // applies the full staging policy (size limits,
                // exclude patterns, `auto_stage_untracked`, ownership
                // guard) inside `bootstrap_empty_repo_commit`.
                if crate::git::is_stable_empty_repo(&repo) {
                    let bootstrap_cooled = empty_bootstrap_cooldowns
                        .get(&repo)
                        .is_some_and(|until| now < *until);
                    if policy.auto_commit && !bootstrap_cooled {
                        match crate::sync::bootstrap_empty_repo_commit(
                            &repo,
                            &policy,
                            &excluded_dir_names,
                            false,
                        )
                        .await
                        {
                            Ok(true) => {
                                empty_bootstrap_cooldowns.remove(&repo);
                            }
                            // CHANGED 2026-07-21 (v0.112.33, audit
                            // M3/F1.10): cooldown on the
                            // nothing-to-stage path too — previously
                            // only the Err arm cooled down, so an
                            // empty repo (no files, or all files
                            // excluded) re-ran the full bootstrap
                            // (TOML parse, ownership detection,
                            // ls-files) every 1s cycle. 60s keeps
                            // first-file latency low while stopping
                            // the per-cycle churn.
                            Ok(false) => {
                                empty_bootstrap_cooldowns
                                    .insert(repo.clone(), now + Duration::from_secs(60));
                            }
                            Err(e) => {
                                eprintln!(
                                    "⚠️ {} empty-repo bootstrap failed (cooldown 300s): {}",
                                    repo.display(),
                                    e
                                );
                                empty_bootstrap_cooldowns
                                    .insert(repo.clone(), now + Duration::from_secs(300));
                            }
                        }
                    }
                } else if debug_enabled() {
                    eprintln!(
                        "⏳ {} not ready (mid-clone or empty repo), skipping",
                        repo.display()
                    );
                }
                continue;
            }
            if let Err(e) = configure_publish_upstream_if_missing(&repo, &policy) {
                eprintln!(
                    "⚠️ failed to configure publish upstream for {}: {}",
                    repo.display(),
                    e
                );
            }
            // Skip repos mid-checkout (clone's checkout phase holds index.lock).
            // Resolve the actual gitdir for linked worktrees and nested
            // submodules; without this guard, the daemon can interfere with
            // git checkout by creating files (standard_files,
            // project-state.md, etc.) that later cause "Untracked working tree
            // file would be overwritten by merge" errors when git's own
            // checkout tries to write them.
            let lock = index_lock_path(&repo);
            if lock.exists() {
                if debug_enabled() {
                    eprintln!(
                        "⏳ {} has index.lock (mid-checkout), skipping",
                        repo.display()
                    );
                }
                continue;
            }
            // ── Ownership safety guard ─────────────────────────
            // Default-skip auto-commit and auto-push for repos
            // that are not clearly owned by the operator. This
            // protects against repos whose origin points to
            // someone else's account (e.g. zerostack-reference
            // → gi-dellav/zerostack.git) or whose HEAD author is
            // a historical bad config (e.g. dracon-ai-lib →
            // `Dracon <dracon@void>`). Cached per cycle in
            // RepoActivity.ownership; the git invocations only
            // run when the cache is None.
            let repo_override = crate::policy::load_repo_override(&repo);
            // FIXED 2026-10-03 (audit R4-SR-04): a present-but-unparsable
            // override voids every safety-negative opt-out the operator
            // may have set (owned=false, exclude_remotes, repair
            // opt-outs) — fail closed: skip the repo like unowned and
            // alert. Throttled journal line + incident-ledger entry (one
            // per 30 min per repo, not one per cycle). Self-heals the
            // cycle after the operator fixes the typo (clean parse →
            // None → normal path).
            if let Some(parse_err) = &repo_override.override_parse_error {
                let alert_key = format!("override-parse-error-{}", repo.display());
                if notify_throttled(
                    &mut remote_notify_cooldowns,
                    &alert_key,
                    Duration::from_secs(1800),
                ) {
                    eprintln!(
                        "🚫 {} skipping: unparsable .dracon/dracon-sync.toml ({}) — fix the typo to resume sync",
                        repo.display(),
                        parse_err.lines().next().unwrap_or("parse error"),
                    );
                    crate::report::log_incident(
                        &policy_path,
                        "config",
                        repo.display().to_string(),
                        "OVERRIDE_PARSE_ERROR".to_string(),
                        "skip-until-fixed".to_string(),
                        None,
                        "skipped".to_string(),
                        Some(format!(
                            "per-repo override present but unparsable ({}); all opt-outs treated as unknown → repo skipped",
                            parse_err.lines().next().unwrap_or("parse error"),
                        )),
                    );
                }
                continue;
            }
            let effective_auto_skip_unowned = repo_override
                .auto_skip_unowned
                .unwrap_or(policy.auto_skip_unowned);
            let entry_for_ownership =
                activity
                    .entry(repo.clone())
                    .or_insert_with(|| RepoActivity {
                        fingerprint: String::new(),
                        changed_at: now,
                        dirty_since: None,
                        ahead_since: None,
                        ahead_count: 0,
                        behind_since: None,
                        mirror_consecutive_fails: HashMap::new(),
                        failure_count: 0,
                        remote_failures: HashMap::new(),
                        ownership: None,
                        ownership_at: None,
                        blocked_since: None,
                        unowned_since: None,
                    });
            // CHANGED 2026-07-21 (v0.112.31, audit H1/F0.2):
            // re-detect on TTL while the verdict is negative
            // (Unowned/Unknown) so operator remediation is picked
            // up without a daemon restart. Previously
            // `if ownership.is_none()` meant the verdict was cached
            // FOREVER (the unowned `continue` below precedes every
            // `activity.remove` site). Owned verdicts revalidate on
            // the same TTL via the `else if` below (R3-L14,
            // two-strike flip — a single transient git error still
            // must not skip a good repo).
            let needs_redetect = ownership_needs_redetect(
                &entry_for_ownership.ownership,
                entry_for_ownership.ownership_at,
                now,
                OWNERSHIP_REDETECT_TTL,
            );
            if needs_redetect {
                let was_negative = entry_for_ownership.ownership.is_some();
                let trusted = crate::ownership::TrustedSet {
                    emails: policy.trusted_emails.clone(),
                    authors: policy.trusted_authors.clone(),
                    remote_hosts: policy.trusted_remote_hosts.clone(),
                };
                let report = if policy.path_is_owned(&repo) {
                    crate::ownership::detect_ownership_path_owned(
                        &repo,
                        &trusted,
                        repo_override.owned,
                    )
                } else {
                    crate::ownership::detect_ownership(&repo, &trusted, repo_override.owned)
                };
                // Surface remediation: a repo that WAS classified
                // Unowned/Unknown and now classifies as Owned gets a
                // recovery line (and ledger alert) so the operator
                // sees the fix took effect without a restart.
                if was_negative && matches!(report, crate::ownership::OwnershipReport::Owned { .. })
                {
                    eprintln!(
                        "✅ {} ownership restored (remediation detected) — resuming sync",
                        repo.display()
                    );
                    crate::report::record_sync_alert(
                        &repo,
                        "Ownership Restored",
                        "previously-unowned repo now classifies as owned; resuming sync",
                    );
                }
                entry_for_ownership.ownership = Some(report);
                entry_for_ownership.ownership_at = Some(now);
            } else if ownership_owned_needs_revalidate(
                &entry_for_ownership.ownership,
                entry_for_ownership.ownership_at,
                now,
                OWNERSHIP_REDETECT_TTL,
            ) {
                // ADDED 2026-10-03 (audit R3-L14): a stale Owned
                // verdict is revalidated on the push path (this gate
                // runs before every cycle's sync, so before any
                // push). Origin retarget / identity drift after
                // classification otherwise kept pushing with operator
                // credentials forever. Two-strike flip: a single
                // transient git error must not skip a good repo
                // (the stickiness rationale above), so strike 1 only
                // warns and leaves `ownership_at` stale (revalidate
                // again NEXT cycle, not after another TTL); strike 2
                // adopts the negative verdict and the skip path below
                // engages.
                let trusted = crate::ownership::TrustedSet {
                    emails: policy.trusted_emails.clone(),
                    authors: policy.trusted_authors.clone(),
                    remote_hosts: policy.trusted_remote_hosts.clone(),
                };
                let report = if policy.path_is_owned(&repo) {
                    crate::ownership::detect_ownership_path_owned(
                        &repo,
                        &trusted,
                        repo_override.owned,
                    )
                } else {
                    crate::ownership::detect_ownership(&repo, &trusted, repo_override.owned)
                };
                if matches!(report, crate::ownership::OwnershipReport::Owned { .. }) {
                    entry_for_ownership.ownership_at = Some(now);
                    ownership_revalidate_strikes.remove(&repo);
                } else {
                    let strikes = ownership_revalidate_strikes
                        .entry(repo.clone())
                        .or_insert(0);
                    *strikes += 1;
                    if *strikes >= 2 {
                        eprintln!(
                            "🚫 {} ownership revalidation failed twice — adopting {} verdict, skipping sync until remediated",
                            repo.display(),
                            match &report {
                                crate::ownership::OwnershipReport::Unowned { reason, .. } =>
                                    format!("Unowned({})", reason),
                                _ => "Unknown".to_string(),
                            }
                        );
                        crate::report::record_sync_alert(
                            &repo,
                            "Ownership Revoked",
                            "stale Owned verdict failed revalidation twice; sync paused until remediation",
                        );
                        entry_for_ownership.ownership = Some(report);
                        entry_for_ownership.ownership_at = Some(now);
                        ownership_revalidate_strikes.remove(&repo);
                    } else {
                        let warn_key = format!("ownership-revalidate-{}", repo.display());
                        if notify_throttled(
                            &mut remote_notify_cooldowns,
                            &warn_key,
                            Duration::from_secs(1800),
                        ) {
                            eprintln!(
                                "⚠️ {} ownership revalidation failed (1/2) — keeping Owned for one more cycle; persistent drift will pause sync",
                                repo.display()
                            );
                        }
                    }
                }
            }
            let ownership = entry_for_ownership.ownership.as_ref().unwrap();
            let is_owned = matches!(ownership, crate::ownership::OwnershipReport::Owned { .. });
            if effective_auto_skip_unowned && !is_owned {
                // ADDED 2026-07-22 (v0.112.37): track when the
                // unowned-skip state began — the sustained-state
                // loop fires a desktop notification after
                // `UNOWNED_NOTIFY_THRESHOLD` of continuous unowned
                // time (the F0.2 incident had no operator signal
                // beyond the journal for 25 minutes).
                entry_for_ownership.unowned_since.get_or_insert(now);
                // Log once per cycle per repo (guard with a
                // cycle-relative counter to avoid spamming every
                // cycle).
                // CHANGED 2026-07-21 (v0.112.31, audit H4/F1.1):
                // use the expiring throttle — the previous
                // `Entry::Vacant` pattern fired exactly once per
                // daemon lifetime (the stored deadline was never
                // read). Also extend the message with the recovery
                // hint (audit H1/F0.2): the ownership verdict is
                // cached; after fixing the underlying issue the
                // operator must poke the daemon.
                let notify_key = format!("ownership-skip-{}", repo.display());
                if notify_throttled(
                    &mut remote_notify_cooldowns,
                    &notify_key,
                    Duration::from_secs(1800),
                ) {
                    eprintln!(
                        "🚫 {} skipping ({}): {} · verdict cached — after fixing, run `kill -HUP $(systemctl --user show dracon-sync.service -p MainPID --value)` or restart the daemon",
                        repo.display(),
                        match ownership {
                            crate::ownership::OwnershipReport::Unowned { reason, .. } => reason,
                            crate::ownership::OwnershipReport::Unknown { .. } => "unknown",
                            _ => "not-owned",
                        },
                        match ownership {
                            crate::ownership::OwnershipReport::Unowned { detail, .. } => detail,
                            crate::ownership::OwnershipReport::Unknown { detail } => detail,
                            _ => "",
                        }
                    );
                }
                continue;
            }
            // ADDED 2026-07-22 (v0.112.37): the repo is owned (or
            // auto_skip_unowned is off) — clear the unowned-skip
            // timestamp.
            if entry_for_ownership.unowned_since.is_some() {
                entry_for_ownership.unowned_since = None;
            }
            // Grace period for newly discovered repos: skip git operations
            // for the first 15s to avoid interfering with in-progress clones.
            // During git clone, HEAD resolves after fetch but checkout may
            // still be in progress — running git status or writing standard
            // files here can create working-tree files that conflict with
            // git's own checkout, causing "Untracked working tree file would
            // be overwritten by merge" errors.
            //
            // Only applies to repos discovered AFTER the first scan cycle.
            // Repos present at daemon startup are assumed to be stable
            // (already checked out) and are processed immediately.
            if !initial_repos.contains(&repo) && cycle_count > 0 {
                const PENDING_GRACE_SECS: Duration = Duration::from_secs(15);
                if let Some(&entry_time) = pending_repos.get(&repo) {
                    if Instant::now().duration_since(entry_time) < PENDING_GRACE_SECS {
                        continue;
                    }
                    pending_repos.remove(&repo);
                    // Mark the grace period as completed. Keep this marker
                    // through successful syncs; removing it on every success
                    // would make an existing repo re-enter the 15s grace on
                    // every daemon cycle and starve ordinary mirror pushes.
                    initial_repos.insert(repo.clone());
                } else {
                    // First time seeing this repo after startup: enter grace period
                    pending_repos.insert(repo.clone(), Instant::now());
                    if debug_enabled() {
                        eprintln!("⏳ {} new repo, entering 15s grace period", repo.display());
                    }
                    continue;
                }
            }

            // Skip repos that are stuck on push, with a 5-minute
            // backoff between retry attempts and a HARD STOP when
            // `consecutive_failures` reaches `push_max_retries`.
            //
            // CHANGED 2026-07-21 (v0.112.31, audit H5/F1.2): three
            // interlocking defects fixed here. (1) The loop's map was
            // loaded once at startup while runtime failures went to
            // the disk ledger — fixed by the per-cycle reload above.
            // (2) The retry path DELETED the entry before
            // dispatching, so a failed retry re-created it with
            // `consecutive_failures = 1` — the budget reset every
            // 5 minutes forever. Now the entry persists and
            // `last_retry_at` throttles attempts. (3)
            // `push_max_retries` was never enforced (report-display
            // only) — the `Exhausted` arm below stops auto-push
            // until the operator intervenes.
            // v0.113.70: set by the Retry arm; the `last_retry_at`
            // stamp is written at the spawn site below, ONLY when a
            // worker actually dispatches (a stamped-but-skipped retry
            // is silently swallowed — ledger claims an attempt that
            // never happened).
            let mut stamp_retry = false;
            if let Some(info) = stuck_push_repos
                .get(&repo)
                .filter(|info| !info.destination_managed)
                .cloned()
            {
                let live_tip = crate::git::head_tip(&repo);
                let decision = stuck_decision(
                    &info,
                    timestamp_secs(),
                    policy.push_max_retries,
                    300,
                    live_tip.as_deref(),
                );
                // A superseded tip starts a fresh budget: persist the reset so
                // the next failure counts 1, not (previous + 1).
                let reset = (info.consecutive_failures > 0
                    && stuck_tip_is_superseded(&info, live_tip.as_deref()))
                .then(|| reset_superseded_push_budget(&repo, live_tip.as_deref()))
                .flatten();
                if let Some(reset) = reset {
                    stuck_push_repos.insert(repo.clone(), reset);
                    eprintln!(
                        "🔄 {} was stuck on a superseded revision ({} → {}) — retrying with a fresh budget",
                        repo.display(),
                        info.failed_tip.as_deref().unwrap_or("-"),
                        live_tip.as_deref().unwrap_or("-"),
                    );
                }
                match decision {
                    StuckDecision::Backoff => {
                        // CHANGED 2026-09-18 (v0.113.69,
                        // commit-despite-paused-push): no longer `continue`.
                        // The push stays paused (the worker gets
                        // commit_only=true and never attempts network
                        // I/O), but local commits keep flowing so a
                        // sick forge stops freezing the repo's history.
                        // PushPaused records no failure and leaves this
                        // ledger entry intact for the Retry re-probe.
                        commit_only_repos.insert(repo.clone());
                        if debug_enabled() {
                            eprintln!(
                                "🐛 {} push backoff: commit-only dispatch (push paused, commits continue)",
                                repo.display()
                            );
                        }
                    }
                    StuckDecision::Exhausted => {
                        let notify_key = format!("stuck-exhausted-{}", repo.display());
                        if notify_throttled(
                            &mut remote_notify_cooldowns,
                            &notify_key,
                            Duration::from_secs(1800),
                        ) {
                            let cause = if info.last_error.is_empty() {
                                "failure cause unavailable"
                            } else {
                                crate::git::classify_push_failure(&info.last_error)
                            };
                            let repair_hint = crate::report::push_stuck_hint(
                                &repo,
                                info.consecutive_failures,
                                cause,
                            );
                            eprintln!(
                                "{repair_hint}; auto-push paused (retry budget {})",
                                policy.push_max_retries,
                            );
                            // v0.113.73 forge-degraded: same coalescing
                            // as the retry alert above (incident alert
                            // covers incident-attributed exhaustion).
                            if crate::forge::forge_incident_covers_repo(&repo.to_string_lossy()) {
                                if debug_enabled() {
                                    eprintln!(
                                        "🐛 {} exhausted alert coalesced (forge incident covers this repo)",
                                        repo.display()
                                    );
                                }
                            } else {
                                crate::report::record_sync_alert(
                                    &repo,
                                    "Push Stuck (budget exhausted)",
                                    &format!("{repair_hint}; auto-push paused"),
                                );
                                // v0.113.84: desktop moved to the cycle-end
                                // summary; the log record above preserves
                                // the paper trail.
                                summary_issues.push((
                                    repo.display().to_string(),
                                    "Push Stuck (budget exhausted)".to_string(),
                                ));
                                // ADDED 2026-10-09 (goal 20261009193116-1ess3v,
                                // Phase 3: stuck routing). A push-stuck repo
                                // sat on the board until a human pasted the
                                // table into chat. For bucket-managed repos the
                                // CURRENT guard verdict is re-derived live
                                // (stuck-ledger summaries were observed
                                // misclassifying hook refusals as
                                // "transport/auth failure"); other repos
                                // fall back to summary-based routing of
                                // hook/policy refusals. One NOTE row per HEAD
                                // tip episode, 30-minute minimum age, repos
                                // without a ledger file skipped silently.
                                if let Some(tip) = crate::stuck_route::head_tip(&repo) {
                                    let age = timestamp_secs().saturating_sub(info.stuck_since);
                                    match crate::stuck_route::maybe_route_with_rederive(
                                        &repo,
                                        &tip,
                                        info.consecutive_failures,
                                        age,
                                        &info.last_error,
                                        policy.stage_op_timeout_secs,
                                        std::env::var("DRACON_BUCKET_GUARD").ok().as_deref(),
                                    )
                                    .await
                                    {
                                        Ok(true) => eprintln!(
                                            "📝 {} push-stuck cause routed to owning loop ledger",
                                            repo.display()
                                        ),
                                        Ok(false) => {}
                                        Err(error) => eprintln!(
                                            "⚠️ {} stuck-push routing failed (non-fatal): {error:#}",
                                            repo.display()
                                        ),
                                    }
                                }
                            }
                        }
                        // CHANGED 2026-09-18 (v0.113.69,
                        // commit-despite-paused-push): no longer `continue`.
                        // Same commit-only dispatch as Backoff; the
                        // Exhausted notification above is unchanged (the
                        // operator still gets told the budget is gone).
                        commit_only_repos.insert(repo.clone());
                        if debug_enabled() {
                            eprintln!(
                                "🐛 {} push exhausted: commit-only dispatch (push paused, commits continue)",
                                repo.display()
                            );
                        }
                    }
                    StuckDecision::Retry => {
                        // A retry re-attempts the full push: leave
                        // commit-only mode for this dispatch.
                        commit_only_repos.remove(&repo);
                        let stuck_age_secs = timestamp_secs().saturating_sub(info.stuck_since);
                        eprintln!(
                            "🔄 {} was stuck ({} consecutive failures), retrying push after {}s",
                            repo.display(),
                            info.consecutive_failures,
                            stuck_age_secs
                        );
                        let notify_key = format!("stuck-retry-{}", repo.display());
                        if notify_throttled(
                            &mut remote_notify_cooldowns,
                            &notify_key,
                            Duration::from_secs(1800),
                        ) {
                            let cause = if info.last_error.is_empty() {
                                "failure cause unavailable"
                            } else {
                                crate::git::classify_push_failure(&info.last_error)
                            };
                            // v0.113.73 forge-degraded: coalesce — while
                            // the repo's latest transient hit is on a
                            // declared incident host, the incident alert
                            // covers it; per-repo retry alerts resume on
                            // recovery. The journal line above still logs.
                            if crate::forge::forge_incident_covers_repo(&repo.to_string_lossy()) {
                                if debug_enabled() {
                                    eprintln!(
                                        "🐛 {} stuck-retry alert coalesced (forge incident covers this repo)",
                                        repo.display()
                                    );
                                }
                            } else {
                                crate::report::record_sync_alert(
                                    &repo,
                                    "Stuck Push Retry",
                                    &format!(
                                        "retrying after {}s; stuck since unix {}; {} consecutive failures; {}",
                                        stuck_age_secs,
                                        info.stuck_since,
                                        info.consecutive_failures,
                                        cause
                                    ),
                                );
                            }
                        }
                        // CHANGED 2026-09-18 (v0.113.70): do NOT stamp
                        // `last_retry_at` here. The stamp is written at
                        // DISPATCH time (see `stamp_retry` at the spawn
                        // site). Stamping here recorded a retry the
                        // moment it was LOGGED — but the cycle can still
                        // skip dispatch afterwards (classification-
                        // pending, quiet, cooldowns), silently swallowing
                        // the retry while the ledger claimed an attempt
                        // happened (observed live: stamp advanced, no
                        // worker ran, consecutive frozen). An unstamped
                        // retry stays `Retry` next cycle and dispatches
                        // as soon as the gate clears.
                        // The stamp's original purpose (a retry that
                        // fails for a NON-push reason must not spin
                        // every cycle) is preserved: a dispatched retry
                        // stamps at spawn, so its worker runs exactly
                        // once per backoff window. On push failure,
                        // `record_push_failure` additionally bumps
                        // `consecutive_failures` + `last_error_at`;
                        // on success, `record_push_success` removes
                        // the entry entirely.
                        stamp_retry = true;
                    }
                }
            } else {
                // Not in the stuck ledger (never stuck, or cleared by
                // success / operator unstuck): full dispatch, never
                // commit-only. This also heals a stale flag if the
                // entry vanished between cycles.
                commit_only_repos.remove(&repo);
            }
            let both_defaults = has_both_main_and_master(&repo);
            if both_defaults || crate::git::has_only_master_branch(&repo) {
                // Branch repair can push/delete a remote ref and invoke the
                // same heavy hooks. Keep it off the serial inspection loop,
                // with one maintenance owner and bounded per-repo retries.
                if branch_retry_after
                    .get(&repo)
                    .is_some_and(|until| now < *until)
                {
                    continue;
                }
                branch_retry_after.insert(repo.clone(), now + Duration::from_secs(300));
                let repair_repo = repo.clone();
                provisioning_jobs.insert(
                    repo.clone(),
                    tokio::spawn(crate::git::push_resources::daemon_scope(
                        policy_path.clone(),
                        crate::git::push_resources::background_pushes(async move {
                            let result = if both_defaults {
                                crate::git::consolidate_to_main(&repair_repo).await
                            } else {
                                crate::git::rename_master_to_main(&repair_repo).await
                            };
                            if let Err(error) = result {
                                eprintln!(
                                    "⚠️ {} default-branch repair failed: {}",
                                    repair_repo.display(),
                                    error
                                );
                            }
                        }),
                    )),
                );
                continue;
            }
            branch_retry_after.remove(&repo);
            if let Some(until) = repair_cooldowns.get(&repo).copied() {
                if now < until {
                    continue;
                }
                repair_cooldowns.remove(&repo);
            }
            if let Some(until) = filter_cooldowns.get(&repo).copied() {
                if now < until {
                    continue;
                }
                filter_cooldowns.remove(&repo);
            }
            if let Some(remaining) = stage_cooldown_remaining(&mut stage_cooldowns, &repo, now) {
                if debug_enabled() {
                    eprintln!(
                        "⏸️  {} staging cooldown active; skipping for {}s",
                        repo.display(),
                        remaining.as_secs()
                    );
                }
                continue;
            }
            // CHANGED 2026-09-18 (v0.113.74, firehose fairness):
            // pipelined status inspection. The old code awaited
            // `get_status()` inline, so one giant repo's multi-second
            // status stalled every repo behind it in scan order.
            // Now at most one status task runs per repo; this
            // boundary only collects ready results. A repo with no
            // ready result yet records a `status-pending` hold and is
            // re-checked next cycle — the scan proceeds to the next
            // repo immediately. Stale results (>30s old) are dropped
            // and re-probed; task failures keep the old
            // `status_failed` skip semantics.
            // ADDED 2026-09-20 (v0.113.85): wedged-inspector sweep
            // (see `abort_wedged_status_inspection`). Without this,
            // one hung `git status` pins its repo silent forever
            // (freeport 2026-09-20: 34 min status-pending, zero
            // failure lines).
            // A completed job may have waited behind slow coordinator work.
            // Collect it before the age-based watchdog: elapsed reservation
            // age alone is not proof the owned inspection is still running.
            collect_ready_status(
                &mut status_jobs,
                &mut status_pending,
                &mut status_abort_handles,
                &mut status_spawned_at,
                &mut status_results,
            );
            if abort_wedged_status_inspection(
                &mut status_pending,
                &mut status_spawned_at,
                &mut status_abort_handles,
                &repo,
                now,
            ) {
                cold_retries.insert(repo.clone());
                status_retry_after.insert(repo.clone(), now + STATUS_RETRY_COOLDOWN);
                eprintln!(
                    "⚠️ {} status inspection exceeded its deadline — aborted, retrying after cooldown",
                    repo.display()
                );
            }
            status_retry_after.retain(|_, until| now < *until);
            if !status_pending.contains(&repo)
                && !status_results.contains_key(&repo)
                && status_retry_ready(status_retry_after.get(&repo), now)
                // v0.113.89: global in-flight cap (see
                // MAX_INFLIGHT_STATUS_TASKS). Per-repo dedup alone let the
                // whole dirty fleet walk its index at once.
                && status_pending.len() < MAX_INFLIGHT_STATUS_TASKS
                && !memory_admission::held()
            {
                let repo_for_status = repo.clone();
                status_pending.insert(repo.clone());
                status_spawned_at.insert(repo.clone(), now);
                probe_admitted.insert(repo.clone(), now);
                let status_coverage = Arc::clone(&status_coverage);
                let extension = if cold_retries.remove(&repo) {
                    Duration::from_secs(780)
                } else {
                    Duration::ZERO
                };
                let budget = crate::git::STATUS_INSPECTION_BUDGET + extension;
                let status_handle = tokio::spawn(async move {
                    let outcome =
                        inspect_status_snapshot(&repo_for_status, &status_coverage, Some(budget))
                            .await;
                    (repo_for_status, outcome)
                });
                // v0.113.85: retain the abort handle so the wedge
                // sweep above can kill a hung inspection (pruned at
                // the pulse boundary once the reservation clears).
                let mut owner = ProbeOwner::from(status_handle.abort_handle());
                owner.status_extension = extension;
                status_abort_handles.insert(repo.clone(), owner);
                status_jobs.push(status_handle);
            }
            collect_ready_status(
                &mut status_jobs,
                &mut status_pending,
                &mut status_abort_handles,
                &mut status_spawned_at,
                &mut status_results,
            );
            let Some((status_outcome, spawned)) = status_results.remove(&repo) else {
                if memory_admission::held() && !status_pending.contains(&repo) {
                    let hold = dispatch_holds
                        .entry(repo.clone())
                        .or_insert_with(|| (PRESSURE_PROBE_HOLD.into(), now));
                    if hold.0 != PRESSURE_PROBE_HOLD {
                        *hold = (PRESSURE_PROBE_HOLD.into(), now);
                    }
                    continue;
                }
                dispatch_holds
                    .entry(repo.clone())
                    .or_insert_with(|| ("status-pending".to_string(), now));
                // v0.113.85: the hold alone is debug-gated — a repo
                // can sit here silent until the 600s Starved page.
                // Warn past 60s (throttled): the journal names the
                // hold long before it pages.
                warn_aging_hold(&dispatch_holds, &mut hold_warn_cooldowns, &repo, now);
                if debug_enabled() {
                    eprintln!(
                        "scheduler: skip repo={} reason=status-pending",
                        repo.display()
                    );
                }
                continue;
            };
            dispatch_holds.remove(&repo);
            let stale = status_result_is_stale(spawned, now);
            let StatusSnapshot {
                mut status,
                worktree_entries,
            } = match status_outcome {
                Ok(snapshot) if !stale => snapshot,
                Ok(_) => {
                    dispatch_holds.insert(repo.clone(), ("status-stale (re-probing)".into(), now));
                    if debug_enabled() {
                        eprintln!(
                            "scheduler: skip repo={} reason=status-stale (re-probing)",
                            repo.display()
                        );
                    }
                    continue;
                }
                Err(e) => {
                    if e.downcast_ref::<tokio::time::error::Elapsed>().is_some() {
                        cold_retries.insert(repo.clone());
                    }
                    status_retry_after.insert(repo.clone(), now + STATUS_RETRY_COOLDOWN);
                    dispatch_holds
                        .insert(repo.clone(), ("status-failed (retry cooldown)".into(), now));
                    eprintln!("⚠️ {} status_failed (retry in 300s): {}", repo.display(), e);
                    continue;
                }
            };

            if debug_enabled() {
                eprintln!(
                    "scheduler: status repo={} cycle_ms={} repo_ms={} dirty={} daemon_ms={}",
                    repo.display(),
                    cycle_started.elapsed().as_millis(),
                    now.saturating_duration_since(spawned).as_millis(),
                    !status.is_clean,
                    scheduler_epoch.elapsed().as_millis(),
                );
            }
            // ADDED 2026-09-18 (v0.113.74, firehose fairness):
            // rate-aware pile alert. Every collected status feeds the
            // repo's arrival/drain window; when the pile is big and
            // still growing net-positive, page with both rates so the
            // operator sees whether the generator outruns the daemon.
            // Firing resets the window — the next alert (if any)
            // carries fresh rates. Throttled per repo (30 min).
            let (curr, arrival, drain, since) =
                pile_watch_sample(&mut pile_watch, &repo, status.untracked_files as u64, now);
            let window_secs = now.saturating_duration_since(since).as_secs();
            // CHANGED 2026-09-19 (v0.113.77, notification spam): the
            // pile alert uses the escalating throttle (30m → 1h → …
            // → 8h cap) instead of a flat 30 min; a drained pile
            // resets its streak so the next surge pages promptly.
            let pile_key = format!("pile-rate-{}", repo.display());
            match pile_alert_due(curr, arrival, drain, window_secs) {
                None => reset_notify_streak(&mut remote_notify_streaks, &pile_key),
                Some((arrival_per_min, drain_per_min)) => {
                    if notify_throttled_escalating(
                        &mut remote_notify_cooldowns,
                        &mut remote_notify_streaks,
                        &pile_key,
                        Duration::from_secs(1800),
                        NOTIFY_ESCALATION_CAP,
                    ) {
                        crate::report::record_sync_alert(
                            &repo,
                            "Pile Growing",
                            &format!(
                                "{} untracked files (+{:.1}/min arrival vs {:.1}/min drain over {}s); generator outruns commits — throttle the producer or the pile keeps growing",
                                curr, arrival_per_min, drain_per_min, window_secs,
                            ),
                        );
                        pile_watch.insert(repo.clone(), (curr, 0, 0, now));
                    }
                }
            }

            // ADDED 2026-09-18 (v0.113.69, commit-only steady-state
            // throttle): a commit-only repo with a CLEAN worktree has
            // nothing to commit and its push is paused — dispatching a
            // worker every cycle is pure churn (observed live: a
            // stuck-ahead repo dispatched ~every 3s, 312 workers in
            // 16 min). Skip the dispatch but KEEP the activity entry;
            // fresh dirt flips `is_clean` and the repo dispatches on
            // the normal quiet path (~3s commit latency preserved).
            // Retry cycles clear commit_only BEFORE this point, so the
            // 300s push re-probe is unaffected.
            if commit_only_idle_skip(commit_only_repos.contains(&repo), status.is_clean) {
                if debug_enabled() {
                    eprintln!(
                        "🐛 {} commit-only + clean: skipping dispatch (nothing to commit, push paused)",
                        repo.display()
                    );
                }
                continue;
            }

            // Cache remote checks — used in both fast and slow paths
            let has_origin = has_origin_remote(&repo);
            let has_upstream = has_tracking_upstream(&repo);

            // CHANGED 2026-06-20: for repos without an upstream tracking branch
            // (mirror-only repos like `.dracon`), `git status` reports `ahead = 0`
            // even when there ARE unpushed local commits. Override `status.ahead`
            // from mirror tracking refs so the fast-path dispatch and the
            // `has_local_or_pending_work` check detect the real ahead count.
            // CHANGED 2026-07-21 (v0.112.30): also run the override
            // when the upstream IS configured but its remote-tracking
            // ref does not exist (never pushed / remote branch
            // deleted). Previously a freshly-bootstrapped repo hit
            // `configure_publish_upstream_if_missing` (which writes
            // the branch config), then libgit2 computed ahead=0
            // (nothing to compare against), and
            // `has_local_or_pending_work` evaluated false — the repo
            // was skipped forever and the report showed a false
            // "synced". When the tracking ref is missing, every
            // commit on HEAD is unpushed; `count_all_head_commits`
            // is the fallback after the mirror-based counts.
            let upstream_ref_missing =
                has_upstream && crate::git::upstream_tracking_ref_missing(&repo);
            // A clean repo can still have a configured mirror behind its
            // local HEAD while the primary origin is already current. Use
            // the local mirror tracking refs to dispatch one ordinary
            // fast-forward push; divergent/ahead mirrors are deliberately
            // excluded by the helper and remain an operator-reconciliation
            // concern rather than a retry loop.
            if status.ahead == 0 {
                let mirror_ahead = count_pushable_unpushed_vs_mirrors(&repo);
                if mirror_ahead > 0 {
                    if debug_enabled() {
                        eprintln!(
                            "🐛 {} mirror-ahead override: status.ahead=0 → {}",
                            repo.display(),
                            mirror_ahead
                        );
                    }
                    status.ahead = mirror_ahead as usize;
                }
            }
            if status.ahead == 0 && (!has_upstream || upstream_ref_missing) {
                if debug_enabled() {
                    eprintln!(
                        "scheduler: ahead-override-enter repo={} has_upstream={} upstream_ref_missing={} ahead={}",
                        repo.display(), has_upstream, upstream_ref_missing, status.ahead
                    );
                }
                let unpushed = count_unpushed_vs_mirrors(&repo);
                // CHANGED 2026-07-21 (v0.112.31, audit H7/F1.4):
                // LOCAL-FIRST fallback chain. The pre-fix order ran
                // `count_unpushed_vs_configured_remotes` (one SSH
                // `git ls-remote` per remote) on every 1s cycle for
                // every repo whose upstream tracking ref was missing
                // — i.e. permanently, for every repo with a broken
                // push. But a missing tracking ref ALREADY implies
                // every HEAD commit is unpushed (nothing to compare
                // against), so the purely-local
                // `count_all_head_commits` answers the question with
                // zero network. The ls-remote fallback now only runs
                // for the residual edge (mirror tracking ref exists
                // AND synced vs that mirror AND no upstream
                // configured), behind a 300s per-repo cooldown.
                let unpushed = if unpushed == 0 {
                    if upstream_ref_missing {
                        crate::git::count_all_head_commits(&repo)
                    } else if !crate::git::any_mirror_tracking_ref_exists(&repo) {
                        // No upstream configured AND no mirror
                        // tracking refs — nothing was ever pushed
                        // from this clone, so every commit is
                        // unpushed.
                        crate::git::count_all_head_commits(&repo)
                    } else {
                        // Mirror ref exists and count is 0 →
                        // genuinely synced vs that mirror. The
                        // ls-remote fallback (detects a forge-side
                        // branch the clone never fetched) runs at
                        // most once per 300s per repo.
                        let ls_remote_cooled = ls_remote_cooldowns
                            .get(&repo)
                            .is_some_and(|until| now < *until);
                        if ls_remote_cooled {
                            0
                        } else {
                            ls_remote_cooldowns
                                .insert(repo.clone(), now + Duration::from_secs(300));
                            count_unpushed_vs_configured_remotes(
                                &repo,
                                &policy
                                    .remotes
                                    .iter()
                                    .map(|r| r.name.clone())
                                    .collect::<Vec<_>>(),
                            )
                        }
                    }
                } else {
                    unpushed
                };
                if unpushed > 0 {
                    if debug_enabled() {
                        eprintln!(
                            "🐛 {} ahead override: status.ahead=0 → {} (no upstream)",
                            repo.display(),
                            unpushed
                        );
                    }
                    status.ahead = unpushed as usize;
                }
            }

            // A classifier may finish while earlier repos are inspected. Apply
            // it here rather than spending another pulse with a missing result.
            collect_ready_classifications(
                &mut classification_jobs,
                &mut classification_pending,
                &mut classification_abort_handles,
                &mut classification_pending_since,
                &mut classification_results,
                &mut classification_failures,
            );
            // Fast path: skip expensive git diff calls for clean, synced repos.
            // Detailed classification is also needed for pending remote work.
            // Classification (filter-aware diff + untracked listing) runs as a
            // per-repo background job: one job per repo while any classification
            // is needed; results are PEEKED (kept) here so a quiet-window
            // pulse never destroys the result and forces a filter re-run.
            // CHANGED 2026-09-17 (convergence goal): a dirty repo with an
            // ahead/behind mirror override (ahead>0) previously NEVER
            // classified, so the dispatch gate's required result never
            // appeared — the repo sat dirty + unpushed forever (observed
            // live: dracontilities/dracon-sync dirty + ahead=3 for 20 min;
            // polis ahead=12 pending for hours). Ahead/behind is a PUSH
            // concern and must not suppress worktree classification.
            let pending_publication = policy.auto_push
                && !commit_only_repos.contains(&repo)
                && status.ahead == 0
                && crate::sync::publication::pending(&repo);
            let staged_intent = policy.auto_commit && status.staged_files > 0;
            let needs_classification = needs_classification(
                status.is_clean,
                status.ahead,
                status.behind,
                has_origin,
                has_upstream,
                staged_intent,
            );
            if let Some(entries) = worktree_entries.filter(|_| needs_classification) {
                // This is the filter-checked, current worktree observation.
                // Reuse it so slow repositories get one scan per admission.
                classification_failures.remove(&repo);
                classification_cooldowns.remove(&repo);
                classification_results.insert(repo.clone(), (Ok(entries), spawned));
            } else if needs_classification {
                // Staleness pass: drop results that describe an older index
                // snapshot. Non-empty results are KEPT (they will be consumed
                // at the dispatch site below); empty results are stale by
                // definition once the status reports dirty, so they are
                // dropped with a short re-probe cooldown; failures are
                // dropped unconditionally.
                if let Some((outcome, taken_at)) = classification_results.remove(&repo) {
                    match outcome {
                        Ok(entries) if entries.is_empty() && !status.is_clean => {
                            if !classification_pending.contains(&repo) {
                                classification_cooldowns
                                    .insert(repo.clone(), now + Duration::from_millis(500));
                            }
                            // ADDED 2026-09-20 (v0.113.85): this arm was
                            // fully silent — an empty verdict on a
                            // status-dirty repo contradicts the status
                            // and, repeated, pins the repo below the
                            // dispatch gate with zero journal trace
                            // (prime suspect in the 2026-09-20 freeport
                            // 34-min stall: no failures, no watchdog
                            // trips, just perpetual re-probe). Throttled:
                            // a genuinely-racing worktree re-arms every
                            // ~500ms, so unthrottled this would spam.
                            if notify_throttled(
                                &mut hold_warn_cooldowns,
                                &format!("emptydrop-{}", repo.display()),
                                Duration::from_secs(HOLD_WARN_COOLDOWN_SECS),
                            ) {
                                eprintln!(
                                    "⚠️ {} classification returned empty on status-dirty worktree (modified={} staged={} untracked={}) — dropped, re-probing",
                                    repo.display(),
                                    status.modified_files,
                                    status.staged_files,
                                    status.untracked_files
                                );
                            }
                        }
                        Ok(entries) => {
                            // ADDED 2026-09-19 (v0.113.76, stale-result
                            // pin): a kept non-empty result can describe
                            // a worktree that no longer exists — the
                            // spawn gate requires no result, so a
                            // filter-clean verdict on dead entries pins
                            // the repo forever with zero further output.
                            // Re-probe a dirty repo's result past its max
                            // age (short cooldown, same as the empty path).
                            if !entries.is_empty()
                                && !status.is_clean
                                && classification_result_expired(taken_at, now)
                            {
                                if !classification_pending.contains(&repo) {
                                    classification_cooldowns
                                        .insert(repo.clone(), now + Duration::from_millis(500));
                                }
                                if debug_enabled() {
                                    eprintln!(
                                        "scheduler: classification_stale_refresh repo={} age_s={} entries={}",
                                        repo.display(),
                                        now.saturating_duration_since(taken_at).as_secs(),
                                        entries.len()
                                    );
                                }
                            } else {
                                // Clean divergence needs its empty result too:
                                // retain it through the quiet/retry gates so the
                                // next pulse can dispatch rather than reclassify.
                                classification_results
                                    .insert(repo.clone(), (Ok(entries), taken_at));
                            }
                        }
                        Err(e) => {
                            // CHANGED 2026-09-18 (v0.113.74, firehose
                            // fairness): scale the re-probe cooldown
                            // with consecutive failures (1s, 2s, 4s, …
                            // capped at 5 min) instead of a flat 1s. A
                            // giant repo whose diff always exceeds the
                            // 30s job timeout respawned a fresh 30s job
                            // every ~31s forever; now it backs off while
                            // staying bounded (cap + success reset in
                            // `collect_ready_classifications`).
                            let failures = classification_failures
                                .entry(repo.clone())
                                .and_modify(|c| *c = c.saturating_add(1))
                                .or_insert(1);
                            let backoff = classification_backoff_secs(*failures);
                            if !classification_pending.contains(&repo) {
                                classification_cooldowns.insert(repo.clone(), now + backoff);
                            }
                            eprintln!(
                                "⚠️ {} classification failed (streak {}): {} — re-probe in {}s",
                                repo.display(),
                                failures,
                                e,
                                backoff.as_secs()
                            );
                        }
                    }
                }
                // The pulse sweep covers even repos that never reach here.
                // Recheck after a long scan, retaining ownership until join.
                if abort_wedged_classification(
                    &mut classification_pending,
                    &mut classification_pending_since,
                    &mut classification_abort_handles,
                    &repo,
                    now,
                ) {
                    eprintln!(
                        "⚠️ {} classification recovery requested; waiting for owned join",
                        repo.display()
                    );
                }
                if !classification_pending.contains(&repo)
                    && !classification_results.contains_key(&repo)
                    // v0.113.89: global in-flight cap (see
                    // MAX_INFLIGHT_CLASSIFICATION_JOBS) — each of these
                    // jobs is a filter-aware diff plus warden decrypts.
                    && classification_pending.len() < MAX_INFLIGHT_CLASSIFICATION_JOBS
                    && !memory_admission::held()
                    && classification_cooldown_elapsed(
                        classification_cooldowns.get(&repo), now
                    )
                {
                    classification_cooldowns.remove(&repo);
                    classification_pending.insert(repo.clone());
                    probe_admitted.insert(repo.clone(), now);
                    // v0.113.89: the classification budget scales with the
                    // work this repo actually has (dracon-platform: 65
                    // modified, 25 age-filtered → 67.7s measured against a
                    // flat 30s cap, so it could never classify and its
                    // commits never left). This single value is both the
                    // job's wall clock and the diff's inner cap — exactly
                    // the relationship the flat 30s pair had — and the
                    // pending watchdog above is derived from it as 3x.
                    // Computed BEFORE the reservation insert so the
                    // watchdog can scale its bound from the same number.
                    let budget_for_job = crate::git::filter_aware_budget_secs(
                        status.modified_files + status.staged_files,
                    );
                    let budget_for_reservation = budget_for_job;
                    classification_pending_since
                        .insert(repo.clone(), (now, budget_for_reservation));
                    if debug_enabled() {
                        eprintln!(
                            "scheduler: classification_spawn repo={} cycle_ms={} pending={} results={}",
                            repo.display(),
                            cycle_started.elapsed().as_millis(),
                            classification_pending.len(),
                            classification_results.len()
                        );
                    }
                    let repo_for_job = repo.clone();
                    let classification_handle = tokio::task::spawn(async move {
                        let started = Instant::now();
                        let outcome = tokio::time::timeout(
                            budget_for_job,
                            repo_diff_entries(&repo_for_job, budget_for_job),
                        )
                        .await
                        .unwrap_or_else(|_| {
                            Err(anyhow::anyhow!(
                                "dirty classification timed out after {}s",
                                budget_for_job.as_secs()
                            ))
                        });
                        if debug_enabled() {
                            eprintln!(
                                "scheduler: classification_job_done repo={} ms={} ok={}",
                                repo_for_job.display(),
                                started.elapsed().as_millis(),
                                outcome.is_ok()
                            );
                        }
                        (repo_for_job, outcome)
                    });
                    // v0.113.85: retain the abort handle so the
                    // watchdog above kills (not just forgets) a hung
                    // job — otherwise every re-probe piles another
                    // wedged `git diff` on top while the cause holds.
                    classification_abort_handles
                        .insert(repo.clone(), classification_handle.abort_handle().into());
                    classification_jobs.push(classification_handle);
                }
            }
            // Provisional dirtiness from the STATUS transition: the quiet
            // clock must anchor here (status is available every pulse), not
            // when the classification job happens to finish — otherwise the
            // 2s window starts a full pulse late (observed 2026-09-17:
            // changed_at reset at ~2.2s for a 1.0s edit, dispatch at 4.3s).
            let recovery_pending = match crate::sync::has_pending_local_reconciliation(&repo) {
                Ok(pending) => pending,
                Err(error) => {
                    eprintln!(
                        "⚠️ {} local reconciliation inspection failed: {error:#}",
                        repo.display()
                    );
                    true
                }
            };
            let provisional_dirty = !status.is_clean || recovery_pending;
            // Provisional fingerprint built from STATUS alone: booked every
            // pulse regardless of classification state, so changed_at always
            // anchors on the status transition. The classification result
            // adds the filter-confirmed dirty bit only at dispatch.
            let provisional_fingerprint = format!(
                "{}:{}:{}:{}:{}:{}",
                status.branch,
                provisional_dirty as u8,
                status.staged_files,
                status.ahead,
                status.behind,
                status.untracked_files
            );
            let (effective_dirty, entries) = if recovery_pending || staged_intent {
                // The worker captures and validates staged bytes under its
                // lease. A combined HEAD-to-worktree diff can erase the
                // scheduler's evidence of an edit staged and then reverted
                // in the worktree, and repeats unrelated clean filters.
                (true, Vec::new())
            } else if pending_publication && status.is_clean && status.behind == 0 {
                // A missing mirror tracking ref can hide a pending first push.
                (false, Vec::new())
            } else if status.is_clean && status.ahead == 0 && status.behind == 0 {
                // Clean and synced — skip all expensive git calls
                let has_remote_issues = !has_origin || !has_upstream;
                if !has_remote_issues {
                    activity.remove(&repo);
                    quiet_evidence.remove(&repo);
                    continue;
                }
                // Remote issues but clean — PEEK the classification result:
                // the eligibility check below runs before the dispatch gate,
                // and consuming here would destroy the result on every
                // quiet-window continue (forcing a filter re-run next pulse,
                // observed 2026-09-17). Results are consumed only at the
                // dispatch gate.
                let Some((Ok(entries), _)) = classification_results.get(&repo) else {
                    continue;
                };
                let entries = entries.clone();
                // R3-M2: gates use the same global+per-repo UNION as the
                // worker (override-aware); GLOBAL-ONLY dispatched every
                // cycle for per-repo-only configs while staging nothing.
                let gate_excludes =
                    crate::policy::effective_auto_commit_excludes(&policy, &repo_override);
                let dirty = has_sync_relevant_dirty_entries(
                    &repo,
                    &entries,
                    &excluded_dir_names,
                    &policy.exclude_file_patterns,
                    policy.max_stage_file_bytes,
                    &gate_excludes,
                );
                if !dirty {
                    activity.remove(&repo);
                    continue;
                }
                (dirty, entries)
            } else {
                // Status-dirty (or ahead/behind) repo: require a READY
                // classification result at dispatch time, but do not gate the
                // fingerprint/eligibility bookkeeping on it (the provisional
                // path below anchors the quiet clock on the status
                // transition).
                let Some((Ok(filtered), _)) = classification_results.get(&repo) else {
                    // ADDED 2026-09-18 (v0.113.65): skip-reason logging.
                    // These holds were fully silent, which made a 16-min
                    // dirty-but-undispatched window undebuggable from the
                    // journal (2026-09-18 dracon-platform incident).
                    // Debug-gated: the status line above already logs
                    // every scan, so this adds no new volume class.
                    let hold_reason = if classification_pending.contains(&repo) {
                        "classification-pending"
                    } else if classification_cooldowns
                        .get(&repo)
                        .is_some_and(|until| now < *until)
                    {
                        "classification-cooldown"
                    } else {
                        "classification-missing"
                    };
                    dispatch_holds
                        .entry(repo.clone())
                        .or_insert_with(|| (hold_reason.to_string(), now));
                    // v0.113.85: warn past 60s (throttled) — the hold
                    // alone is debug-gated, and a repo can sit here
                    // silent until the 600s Starved page.
                    warn_aging_hold(&dispatch_holds, &mut hold_warn_cooldowns, &repo, now);
                    if debug_enabled() {
                        eprintln!(
                            "scheduler: skip repo={} reason={}",
                            repo.display(),
                            hold_reason
                        );
                    }
                    book_provisional_activity(
                        &mut activity,
                        &repo,
                        provisional_fingerprint.clone(),
                        provisional_dirty,
                        now,
                    );
                    continue;
                };
                let filtered = filtered.clone();
                // `git diff --name-status HEAD` and includes untracked files.
                // Repeating a name-only HEAD diff doubles filter execution and
                // can time out despite the first traversal having succeeded.
                // R3-M2: same union as the worker (see above).
                let gate_excludes2 =
                    crate::policy::effective_auto_commit_excludes(&policy, &repo_override);
                let dirty = has_sync_relevant_dirty_entries(
                    &repo,
                    &filtered,
                    &excluded_dir_names,
                    &policy.exclude_file_patterns,
                    policy.max_stage_file_bytes,
                    &gate_excludes2,
                );
                let has_local_or_pending_work = dirty
                    || pending_publication
                    || status.ahead > 0
                    || status.behind > 0
                    || !has_origin
                    || !has_upstream;
                if !has_local_or_pending_work {
                    // ADDED 2026-09-18 (v0.113.65): skip-reason logging
                    // (status-dirty but filter-clean branch only — the
                    // clean fast-path above stays quiet). A worktree can
                    // read dirty for days while every entry is excluded
                    // from auto-commit; without this line that correct
                    // idle is indistinguishable from a scheduler stall.
                    dispatch_holds
                        .entry(repo.clone())
                        .or_insert_with(|| ("filter-clean".to_string(), now));
                    if debug_enabled() {
                        eprintln!(
                            "scheduler: skip repo={} reason=filter-clean entries={}",
                            repo.display(),
                            filtered.len()
                        );
                    }
                    activity.remove(&repo);
                    continue;
                }
                // No-redispatch invariant: a repo with an in-flight
                // `sync_repo` task is not re-dispatched. The apply
                // phase removes the repo from `in_flight` when the
                // task completes (success, failure, or timeout).
                // This prevents duplicate `git push` invocations on
                // the same (repo, remote) pair within a cycle window.
                if in_flight.contains(&repo) {
                    dispatch_holds
                        .entry(repo.clone())
                        .or_insert_with(|| ("in-flight".to_string(), now));
                    // ADDED 2026-09-18 (v0.113.65): skip-reason logging
                    // with hold age when the detached registry tracks it.
                    if debug_enabled() {
                        match detached_since.get(&repo) {
                            Some(since) => eprintln!(
                                "scheduler: skip repo={} reason=in-flight detached_secs={}",
                                repo.display(),
                                now.saturating_duration_since(*since).as_secs()
                            ),
                            None => eprintln!(
                                "scheduler: skip repo={} reason=in-flight",
                                repo.display()
                            ),
                        }
                    }
                    continue;
                }
                (dirty, filtered)
            };
            if effective_dirty {
                evidence_eligible.insert(repo.clone());
            }

            // v0.113.42 — stale-dirty pile-up alert. When a watched
            // repo has committable changes whose OLDEST file mtime
            // exceeds `stale_dirty_alert_secs`, emit a "Changes Piling
            // Up" alert (journal + alerts ledger, throttled per repo).
            // The age is mtime-based, so a frozen daemon or a wedged
            // cycle is surfaced on the first cycle after the daemon
            // resumes — even when it then commits immediately. Only
            // repos the daemon would actually stage count (excluded
            // dirs/files, per-repo auto-commit excludes, oversized
            // files, unchanged gitlinks are all filtered out).
            if effective_dirty {
                let threshold = repo_override
                    .stale_dirty_alert_secs
                    .unwrap_or(policy.stale_dirty_alert_secs);
                if threshold > 0 {
                    // Per-repo auto-commit excludes EXTEND the global
                    // list (AGENTS.md commit policy) — shared union
                    // helper so per-repo-excluded files never trigger
                    // the alert.
                    let effective_excludes =
                        crate::policy::effective_auto_commit_excludes(&policy, &repo_override);
                    match oldest_dirty_change_secs(
                        &repo,
                        &entries,
                        &excluded_dir_names,
                        &policy.exclude_file_patterns,
                        policy.max_stage_file_bytes,
                        &effective_excludes,
                    )
                    .await
                    {
                        None => reset_notify_streak(
                            &mut remote_notify_streaks,
                            &format!("stale-dirty-{}", repo.display()),
                        ),
                        Some((oldest_secs, committable, oldest_rel, oldest_mtime)) => {
                            // v0.113.80: page only when the SAME entry
                            // persists as oldest past the threshold — a
                            // rotating queue is progress, not a pile-up.
                            // First sight / rotation resets the streak
                            // (new incident) and stays silent.
                            let stale_key = format!("stale-dirty-{}", repo.display());
                            let persisted = stale_entry_persisted(
                                &mut stale_oldest_seen,
                                &repo,
                                &oldest_rel,
                                oldest_mtime,
                                Instant::now(),
                            );
                            let persist_met = persisted.is_some_and(|since| {
                                Instant::now().saturating_duration_since(since)
                                    >= Duration::from_secs(threshold)
                            });
                            if !persist_met {
                                reset_notify_streak(&mut remote_notify_streaks, &stale_key);
                            } else if stale_dirty_alert_due(
                                &repo,
                                oldest_secs,
                                threshold,
                                &mut remote_notify_cooldowns,
                                &mut remote_notify_streaks,
                            ) {
                                crate::report::record_sync_alert(
                                    &repo,
                                    "Changes Piling Up",
                                    &format!(
                                        "oldest committable change is {}s old (threshold {}s); {} committable entries; oldest: {}; the daemon will keep committing as usual — this alert marks a pile-up that already exceeded the threshold",
                                        oldest_secs,
                                        threshold,
                                        committable,
                                        oldest_rel.display(),
                                    ),
                                );
                            }
                        }
                    }
                }
            }

            // FIX (2026-06-19): include untracked_files in the fingerprint so
            // untracked file additions don't trigger the fingerprint stability
            // wait. Untracked file additions are atomic (new files appear all
            // at once), so they don't need the 5s stability wait that tracked
            // file edits need to avoid committing half-written files.
            let fingerprint = format!(
                "{}:{}:{}:{}:{}:{}",
                status.branch,
                effective_dirty as u8,
                status.staged_files,
                status.ahead,
                status.behind,
                status.untracked_files
            );
            let Some(entry) = activity.get_mut(&repo) else {
                activity.insert(
                    repo.clone(),
                    RepoActivity {
                        fingerprint,
                        changed_at: now,
                        dirty_since: if effective_dirty { Some(now) } else { None },
                        ahead_since: if status.ahead > 0 { Some(now) } else { None },
                        ahead_count: status.ahead as u64,
                        behind_since: if status.behind > 0 { Some(now) } else { None },
                        mirror_consecutive_fails: HashMap::new(),
                        failure_count: 0,
                        remote_failures: HashMap::new(),
                        ownership: None,
                        ownership_at: None,
                        blocked_since: None,
                        unowned_since: None,
                    },
                );
                continue;
            };
            // Track when the repo first became dirty in this activity window.
            // This persists across fingerprint changes so that actively-edited
            // repos still get synced after a maximum delay (5s dirty cap in
            // `dispatch_due` — quiet 2s is the fast path, the cap is absolute).
            if effective_dirty && entry.dirty_since.is_none() {
                entry.dirty_since = Some(now);
            } else if !effective_dirty {
                entry.dirty_since = None;
            }
            // Track ahead/behind state transitions for sustained-state notifications
            if status.ahead > 0 && entry.ahead_since.is_none() {
                entry.ahead_since = Some(now);
            } else if status.ahead == 0 {
                entry.ahead_since = None;
            }
            // The alert below reads the depth, so keep the last observed value
            // even when the repo is momentarily level with its remotes.
            entry.ahead_count = status.ahead as u64;
            if status.behind > 0 && entry.behind_since.is_none() {
                entry.behind_since = Some(now);
            } else if status.behind == 0 {
                entry.behind_since = None;
            }
            if entry.fingerprint != fingerprint {
                entry.fingerprint = fingerprint;
                entry.changed_at = now;
                entry.failure_count = 0;
                // Keep a positive scheduling hint across the quiet window.
                // It is not a staging snapshot: sync_repo must reclassify
                // current content and enforce required filters at execution.
            }

            // Wait `inactivity_push_delay_secs` after the last
            // fingerprint change before committing, so rapid edits
            // are batched into one commit. Never wait more than 5s
            // since the repo first became dirty — this ensures
            // continuous editing (e.g. a build process) still gets
            // committed at a steady cadence.
            // Status/filter inspection may cross the eligibility deadline.
            // Re-read the monotonic clock at dispatch, not at scan entry.
            let eligibility_now = Instant::now();
            if effective_dirty && !entries.is_empty() {
                let snapshot = quiet_evidence_snapshot(&repo, &entries);
                let evidence = quiet_evidence.entry(repo.clone()).or_default();
                let status_changed = evidence
                    .status_fingerprint
                    .as_ref()
                    .is_some_and(|old| old != &entry.fingerprint);
                entry.changed_at = evidence.observe(
                    snapshot,
                    std::time::SystemTime::now(),
                    eligibility_now,
                    scheduler_epoch,
                );
                // A retained classifier result may omit files added since it
                // completed. A changed status fingerprint is newer evidence
                // than that path list: conservatively restart quiet, but keep
                // dirty_since so continuous additions cannot starve forever.
                if status_changed {
                    evidence.anchor = Some(eligibility_now);
                    entry.changed_at = eligibility_now;
                }
                evidence.status_fingerprint = Some(entry.fingerprint.clone());
            }
            let enough_time = dispatch_due(
                eligibility_now,
                entry.changed_at,
                entry.dirty_since,
                inactivity_delay,
            );
            if !enough_time {
                let deadline = entry.changed_at + inactivity_delay;
                let deadline = entry.dirty_since.map_or(deadline, |since| {
                    deadline.min(since + Duration::from_secs(5))
                });
                next_quiet_deadline =
                    Some(next_quiet_deadline.map_or(deadline, |old| old.min(deadline)));
            }

            if debug_enabled() {
                eprintln!(
                    "scheduler: eligibility repo={} cycle_ms={} observed_quiet_ms={} eligible={} daemon_ms={} anchor_daemon_ms={}",
                    repo.display(),
                    cycle_started.elapsed().as_millis(),
                    eligibility_now
                        .saturating_duration_since(entry.changed_at)
                        .as_millis(),
                    enough_time,
                    eligibility_now.saturating_duration_since(scheduler_epoch).as_millis(),
                    entry.changed_at.saturating_duration_since(scheduler_epoch).as_millis(),
                );
                // Diagnostic only: mtime is filesystem evidence, not an event
                // timestamp. Bound metadata work and never print file contents.
                for file in entries.iter().take(8) {
                    if file.path.is_absolute()
                        || file
                            .path
                            .components()
                            .any(|part| matches!(part, std::path::Component::ParentDir))
                    {
                        continue;
                    }
                    let modified = std::fs::symlink_metadata(repo.join(&file.path))
                        .ok()
                        .and_then(|meta| meta.modified().ok())
                        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok());
                    eprintln!(
                        "scheduler: file_mtime repo={} path={:?} unix_ns={:?}",
                        repo.display(),
                        file.path,
                        modified.map(|time| time.as_nanos())
                    );
                }
            }
            if !enough_time {
                continue;
            }

            // MAX_FAILURES: per-cycle retry cap for transient errors.
            // Stuck repos (line ~505) trigger at failure_count >= 3 when repo is
            // clean + ahead > 0 — that's a permanent condition. MAX_FAILURES is
            // a higher bar for repos that might still be recoverable (dirty,
            // network issues, etc.).
            //
            // CHANGED 2026-07-21 (v0.112.33, audit M4/F1.6): the
            // pre-fix gate abandoned the repo FOREVER (logged
            // "skipping until resolved" exactly once, then `continue`
            // every cycle with no re-probe, no cooldown expiry, no
            // notification). A repo left mid-merge overnight fell off
            // the sync radar precisely when the operator needed it
            // watched. Now the gate is a 15-minute backoff: after the
            // window, the repo gets ONE probe (a failure re-arms the
            // backoff). `Blocked` outcomes (merge/rebase/cherry-pick
            // in progress — needs-human by definition) no longer
            // count toward the budget (see the apply phase).
            const MAX_FAILURES: usize = 5;
            if entry.failure_count >= MAX_FAILURES {
                let cooled = max_fail_cooldowns
                    .get(&repo)
                    .is_some_and(|until| now < *until);
                if cooled {
                    continue;
                }
                let first_abandon = max_fail_cooldowns
                    .insert(repo.clone(), now + Duration::from_secs(900))
                    .is_none();
                if first_abandon {
                    eprintln!(
                        "⚠️ {} exceeded max failures ({}), backing off 15 min (will re-probe)",
                        repo.display(),
                        MAX_FAILURES
                    );
                    let notify_key = format!("maxfail-{}", repo.display());
                    if notify_throttled(
                        &mut remote_notify_cooldowns,
                        &notify_key,
                        Duration::from_secs(1800),
                    ) {
                        crate::report::record_sync_alert(
                            &repo,
                            "Sync Failures (backing off)",
                            "5 consecutive sync failures; probing every 15 min",
                        );
                    }
                    // v0.113.84: condition-held → summary (ungated; the
                    // record above keeps its throttle).
                    summary_issues.push((
                        repo.display().to_string(),
                        "Sync Failures (backing off)".to_string(),
                    ));
                } else if debug_enabled() {
                    eprintln!(
                        "🔄 {} re-probing after max-failures backoff",
                        repo.display()
                    );
                }
                // One probe: drop the count just below the gate. A
                // failure in the apply phase bumps it back to
                // MAX_FAILURES and re-arms the 15-min backoff; a
                // success resets it to 0 and clears the cooldown.
                entry.failure_count = MAX_FAILURES - 1;
            }

            // === BOUNDED PARALLEL SYNC: COLLECT JOB ===
            // The parallel phase below dispatches sync_repo calls in
            // parallel bounded by `policy.sem_max_concurrent_sync`. A
            // slow push on one repo no longer blocks other repos from
            // being committed and pushed. The post-sync state mutations
            // happen in the apply phase after all jobs complete.
            if !reserve_sync(&mut in_flight, &repo) {
                dispatch_holds
                    .entry(repo.clone())
                    .or_insert_with(|| ("reserve-race".to_string(), now));
                // v0.113.85: a LEAKED in-flight owner fails this gate
                // forever with only a debug line — warn past 60s so a
                // leaked reservation is journal-visible.
                warn_aging_hold(&dispatch_holds, &mut hold_warn_cooldowns, &repo, now);
                // ADDED 2026-09-18 (v0.113.65): skip-reason logging. A
                // lost reservation race here means a concurrent dispatch
                // won the slot; the repo stays scheduled, not dropped.
                if debug_enabled() {
                    eprintln!(
                        "scheduler: skip repo={} reason=reserve-race",
                        repo.display()
                    );
                }
                continue;
            }
            // ADDED 2026-09-18 (v0.113.67): dispatch clears the hold and
            // stamps liveness. A steadily-dispatched repo never trips the
            // starvation alert no matter how old its dirt grows.
            dispatch_holds.remove(&repo);
            last_dispatch.insert(repo.clone(), now);
            // Retain the ready result through quiet-window and retry gates.
            // sync_repo reclassifies current content before staging; this
            // cached result only authorizes scheduling, not the staged paths.
            classification_results.remove(&repo);
            if debug_enabled() {
                eprintln!(
                    "scheduler: dispatch repo={} cycle_ms={} inspection_ms={} daemon_ms={} unix_ms={}",
                    repo.display(),
                    cycle_started.elapsed().as_millis(),
                    now.elapsed().as_millis(),
                    scheduler_epoch.elapsed().as_millis(),
                    scheduler_unix_ms(),
                );
            }
            let entry_rf = std::mem::take(&mut entry.remote_failures);
            let secs = now.duration_since(entry.changed_at).as_secs();
            let policy_for_task = policy.clone();
            let excluded_for_task = excluded_dir_names.clone();
            let policy_path_for_task = policy_path.clone();
            let repo_for_task = repo.clone();
            let ahead_since_for_task = entry.ahead_since;
            // v0.113.69 commit-despite-paused-push: Backoff/Exhausted
            // repos commit without pushing (PushPaused outcome).
            let commit_only_for_task = commit_only_repos.contains(&repo);
            // v0.113.70: stamp the retry attempt NOW — a worker is
            // actually dispatching. (The Retry arm above only sets
            // the flag; stamping at log time swallowed retries when
            // the cycle skipped dispatch afterwards.)
            if stamp_retry {
                if let Some(entry_info) = stuck_push_repos.get(&repo).cloned() {
                    let mut updated = entry_info;
                    updated.last_retry_at = timestamp_secs();
                    stuck_push_repos.insert(repo.clone(), updated);
                    save_stuck_push_repos(&stuck_push_repos);
                }
            }
            // Mark the repo as having an in-flight task BEFORE
            // dispatching. The eligibility check at the top of the
            // next cycle consults `in_flight` and skips this repo
            // until the apply phase removes it. This is the
            // no-redispatch invariant in action.
            let sem = sync_semaphore.clone();
            let run_started = sync_recovery.reserve(&repo);
            sync_recovery.set_budget(
                &repo,
                recovery::execution_budget(
                    &policy_for_task,
                    status.ahead as u64,
                    has_origin,
                    commit_only_for_task,
                ),
            );
            let handle = tokio::spawn(async move {
                if debug_enabled() {
                    eprintln!(
                        "scheduler: task_start repo={} unix_ms={}",
                        repo_for_task.display(),
                        scheduler_unix_ms()
                    );
                }
                // Local-work admission remains bounded. The scoped push
                // phase returns this permit while hooks/network run, then
                // reacquires it before subsequent local mutation.
                let Ok(permit) = sem.clone().acquire_owned().await else {
                    return (entry_rf, Err(anyhow::anyhow!("sync semaphore closed")));
                };
                let _ = run_started.set(Instant::now());
                crate::git::push_resources::daemon_scope(
                    policy_path_for_task.clone(),
                    crate::git::push_resources::with_local_work(sem, permit, async move {
                        let mut rf = entry_rf;
                        let r = sync_repo_with_ahead_since(
                            &repo_for_task,
                            &policy_for_task,
                            &excluded_for_task,
                            secs,
                            Some(&mut rf),
                            false,
                            Some(&policy_path_for_task),
                            ahead_since_for_task,
                            commit_only_for_task,
                        )
                        .await;
                        (rf, r)
                    }),
                )
                .await
            });
            sync_workers.insert(repo.clone(), handle.abort_handle());
            to_sync.push((repo.clone(), handle));
            continue;
        }

        // === BOUNDED PARALLEL SYNC: PARALLEL PHASE ===
        // Dispatch every collected sync_repo call concurrently.
        // The original JoinHandle from the COLLECT phase wraps the
        // tokio task that runs sync_repo. Here we wrap each handle
        // in a `futures::future::RemoteHandle` equivalent: we
        // poll each handle in parallel using a `FuturesUnordered`
        // of coordinator-polled tagged joins. Tokio's multi-threaded runtime
        // schedules the spawned sync_repo tasks across worker
        // threads, so 4+ repos can be in-flight simultaneously.
        // CHANGED 2026-07-26 (v0.113.2, audit SYNC-H1): the gate
        // now ALSO opens when the detached registry is non-empty.
        // Previously, a repo whose task outlived the trailing
        // deadline stayed in `in_flight` and was skipped by the
        // no-redispatch check every cycle — and in a quiet daemon
        // (no other repo dispatching, e.g. overnight with a single
        // active repo) `to_sync` stayed empty, so the ENTIRE block
        // below was skipped: the finished/wedged task was never
        // polled or applied and the 15-minute wedge valve never
        // fired — a permanent in-flight wedge that `repos` reported
        // as actively-processing (false-healthy), re-opening the
        // 2026-06-15 permanent-skip class the registry was built
        // to fix. Both collection phases now poll only ready results,
        // including quiet cycles when nothing new was dispatched.
        let dispatched_any = !to_sync.is_empty();
        if dispatched_any || !detached_syncs.is_empty() {
            // FIXED 2026-10-03 (audit R4-SC-17): seed the drain set
            // from this cycle's to_sync BEFORE the drain below
            // consumes it — the old `in_flight.clone()` at the drain
            // site counted previous cycles' detached leftovers.
            let mut dispatched_this_cycle = drained_repo_set(&to_sync);
            let mut in_flight_tasks: FuturesUnordered<SyncTrioJoin> = FuturesUnordered::new();
            for (repo_path, handle) in to_sync.drain(..) {
                in_flight_tasks.push(tagged_sync_join(repo_path, handle));
                // Yield once after each spawn to let the runtime
                // schedule the newly-spawned task. This prevents a
                // tight spawn-loop from monopolizing the runtime.
                tokio::task::yield_now().await;
            }

            // === APPLY PHASE ===
            // Drain results serially. Per-repo state mutations
            // (activity map, remote_failures, failure_count) happen
            // here, single-threaded, so we don't need locks.
            //
            // The apply phase is intentionally simplified compared to
            // the original serial loop: it covers the common case
            // (success/failure, activity removal, failure counting) but
            // defers the deeply-nested stuck-ahead/behind/mirror
            // notifications, `repair warns` triage, and the post-sync
            // re-fetch to a follow-up. This keeps the diff focused on
            // the parallelization win.
            // A pending network operation must never consume scan-loop time.
            // Pending handles are retained below with their in-flight owner.
            while let Some(joined) = next_ready_result(&mut in_flight_tasks).await {
                let (repo, remote_failures, sync_res) = joined;
                release_sync_owner(
                    &repo,
                    &mut in_flight,
                    &mut sync_workers,
                    &mut dispatched_this_cycle,
                    &mut detached_since,
                );
                crate::daemon::scheduler_evidence::worker_idle(&repo);
                sync_recovery.finish(&repo, sync_res.is_err(), Instant::now());
                let Some(entry) = activity.get_mut(&repo) else {
                    continue;
                };
                // CHANGED 2026-07-27 (v0.113.5, audit M4): the
                // helper now owns the `remote_failures` write (it
                // sets `entry.remote_failures` and
                // `entry.mirror_consecutive_fails` together with
                // a single canonical source). Pre-fix this block
                // did both assignments manually, with the helper
                // doing them again — the duplication is removed.

                // CHANGED 2026-07-27 (v0.113.5, audit M4): route
                // the entire outcome match through the shared
                // `apply_outcome` helper (defined at the module
                // top, returns `ApplyOutcome`) so the main apply
                // phase and the trailing-drain path are
                // structurally identical. Pre-fix the two paths
                // each had their own `match sync_res { ... }`
                // block with two divergence bugs the audit caught
                // (NothingToDo dropped activity entries in the
                // trailing path; Synced did not clear stuck-push
                // ledger in the trailing path).
                let outcome = apply_outcome(
                    &repo,
                    &sync_res,
                    remote_failures,
                    entry,
                    &mut stage_cooldowns,
                    &mut stuck_push_repos,
                    false,
                );
                let sync_success = matches!(outcome, ApplyOutcome::Success);

                if sync_success {
                    // CHANGED 2026-07-27 (v0.113.5, audit M4):
                    // stuck_push_repos is now cleared inside the
                    // helper (it has the right args to call
                    // save_stuck_push_repos with the right type).
                    entry.failure_count = 0;
                    // ADDED 2026-07-21 (v0.112.33, audit M4/F1.6):
                    // a success clears the max-failures backoff too.
                    max_fail_cooldowns.remove(&repo);
                    activity.remove(&repo);
                } else if matches!(outcome, ApplyOutcome::Failure) {
                    // CHANGED 2026-07-27 (v0.113.5, audit M4): the
                    // helper already encodes which outcomes are
                    // failures; the previous `!blocked &&
                    // !backstop_skipped` check is replaced by the
                    // enum match (Blocked / BackstopSkipped /
                    // Success / Failure). `Success` already taken
                    // above; only `Failure` increments
                    // failure_count here.
                    entry.failure_count += 1;
                    // ADDED 2026-07-22 (v0.112.37): the repo is no
                    // longer blocked (a real failure or a
                    // still-success outcome that kept the entry) —
                    // clear the sustained-block timer so the
                    // notification only fires for CONTINUOUS blocks.
                    entry.blocked_since = None;
                }
            }

            // === TRAILING IN-FLIGHT DRAIN (ready results only) ===
            // Retain the persistent-registry fixes from v0.112.33 and
            // v0.113.2: pending handles and their in-flight ownership
            // survive cycles, and finished jobs are collected even when
            // no new work is dispatched. Polling does not cancel pushes.
            // The detached registry owns pending jobs across pulses. Waiting
            // here used to stall every other repo for up to 120 seconds.
            // trailing_drain_deadline_secs remains parseable for compatibility,
            // but is no longer a scheduler-blocking wait.
            // (`dispatched_this_cycle` was seeded from to_sync above;
            // the old `in_flight.clone()` here over-counted — R4-SC-17.)
            loop {
                if in_flight_tasks.is_empty() && detached_syncs.is_empty() {
                    break;
                }
                // CHANGED 2026-07-21 (v0.112.33, audit M8/F1.14):
                // drain BOTH this cycle's tasks AND previously-
                // detached tasks through the same apply path
                // (detached tasks are previous cycles' stragglers —
                // see the registry handoff below).
                let joined = if let Some(joined) = next_ready_result(&mut in_flight_tasks).await {
                    joined
                } else if let Some(joined) = next_ready_result(&mut detached_syncs).await {
                    joined
                } else {
                    break;
                };
                {
                    let (repo, remote_failures, sync_res) = joined;
                    // REMOVED 2026-10-03 (audit R4-SC-07): the M1/M8
                    // stale-result discard check lived here, but its
                    // marker map was never inserted anywhere — and
                    // arming it would be wrong, not just dead: the
                    // wedged task's own result is the only one and
                    // must be applied (R4-SC-02 routes the wedge
                    // abort to PushPaused). Every joined result falls
                    // through to the apply phase below.
                    release_sync_owner(
                        &repo,
                        &mut in_flight,
                        &mut sync_workers,
                        &mut dispatched_this_cycle,
                        &mut detached_since,
                    );
                    crate::daemon::scheduler_evidence::worker_idle(&repo);
                    sync_recovery.finish(&repo, sync_res.is_err(), Instant::now());
                    if let Some(entry) = activity.get_mut(&repo) {
                        // CHANGED 2026-07-27 (v0.113.5, audit M4):
                        // route the trailing-drain match through
                        // the same `apply_outcome` helper as the
                        // main apply phase. Pre-fix this match had
                        // two divergence bugs the audit caught:
                        //   - `NothingToDo` did nothing (no
                        //     activity.remove / failure_count
                        //     reset, leaking entries across cycles)
                        //   - `Synced` did not call
                        //     `stuck_push_repos.remove + save`
                        //     (ledger would stay stale until a
                        //     main-phase success).
                        let outcome = apply_outcome(
                            &repo,
                            &sync_res,
                            remote_failures,
                            entry,
                            &mut stage_cooldowns,
                            &mut stuck_push_repos,
                            true,
                        );
                        // CHANGED 2026-07-27 (v0.113.5, audit M4):
                        // trailing-drain path now performs the same
                        // success / failure bookkeeping as the
                        // main apply phase, using the helper's
                        // `ApplyOutcome` enum.
                        match outcome {
                            ApplyOutcome::Success => {
                                entry.failure_count = 0;
                                max_fail_cooldowns.remove(&repo);
                                activity.remove(&repo);
                            }
                            ApplyOutcome::Blocked
                            | ApplyOutcome::BackstopSkipped
                            | ApplyOutcome::PushPaused => {
                                // Keep the activity entry; no
                                // failure_count increment (matches
                                // the pre-helper behavior).
                            }
                            ApplyOutcome::Failure => {
                                entry.failure_count += 1;
                                // ADDED 2026-07-22 (v0.112.37):
                                // no longer blocked.
                                entry.blocked_since = None;
                            }
                        }
                    }
                }
            }
            // CHANGED 2026-07-21 (v0.112.33, audit M8/F1.14):
            // hand unfinished tasks to the persistent detached
            // registry instead of force-clearing `in_flight` while
            // they run. The pre-fix code (BUGFIX 2026-06-15)
            // removed the repos from `in_flight` here, so the next
            // cycle re-dispatched the SAME repo while the first
            // task was still running — duplicate concurrent
            // `sync_repo` (index.lock contention, concurrent
            // pushes, phantom stuck-ledger failures). Now the repo
            // STAYS in `in_flight` (no-redispatch invariant holds)
            // until the task actually finishes and is applied by
            // the select-drained loop above.
            // CHANGED 2026-07-26 (v0.113.2, audit SYNC-H1): only
            // when we actually dispatched — in quiet-maintenance
            // mode in_flight_tasks is already empty (nothing to
            // hand off) and the message would be per-cycle spam.
            if dispatched_any && !dispatched_this_cycle.is_empty() {
                eprintln!(
                    "🔄 trailing-drain: {} task(s) still running — deferred to detached registry (repos stay in-flight until tasks finish)",
                    dispatched_this_cycle.len()
                );
                let _ = std::io::stderr().flush();
                for handle in in_flight_tasks {
                    detached_syncs.push(handle);
                }
                for repo in &dispatched_this_cycle {
                    detached_since
                        .entry(repo.clone())
                        .or_insert_with(Instant::now);
                }
            }

            // Request cancellation after 15 minutes, but never release the
            // reservation here. Aborting is only a request: synchronous work
            // may still be running. The normal joined-result path above is
            // the sole authority to release ownership after worker teardown.
            let wedged = sync_recovery.expired(Instant::now(), Duration::from_secs(900));
            for repo in wedged {
                eprintln!(
                    "⚠️ {} sync task exceeded its execution budget — requesting cancellation; retaining ownership until worker joins",
                    repo.display()
                );
                request_worker_cancellation(&sync_workers, &repo);
                // Recovery records the request once; ownership stays held.
                // Queued workers are not execution-timeout victims.
            }
        }

        // Flush stderr after each full scan cycle so journald captures
        // all output from this cycle. Rust's block buffering under systemd
        // can delay output for minutes without explicit flushes.
        let _ = std::io::stderr().flush();
        let _ = std::io::stdout().flush();

        // === Persist in-flight state ===
        // Write the current `in_flight` set to a small JSON file so the
        // `repos` command can distinguish between "actively being
        // processed" and "stalled" rows. Self-cleaning: empty set
        // removes the file. Atomic write: temp file + rename.
        save_in_flight(&in_flight);
        // ADDED 2026-09-18 (v0.113.67): prune hold/liveness maps to the
        // live activity set, then snapshot dispatch holds for `repos` /
        // operators. Holds for repos that went clean or succeeded vanish
        // here; only currently-held dirty repos persist.
        prune_repo_liveness(&mut dispatch_holds, &activity);
        prune_repo_liveness(&mut last_dispatch, &activity);
        // ADDED 2026-09-19 (v0.113.80): same-entry persistence
        // observations follow activity — a clean repo restarts
        // its persistence window fresh.
        prune_repo_liveness(&mut stale_oldest_seen, &activity);
        // ADDED 2026-09-18 (v0.113.74, firehose fairness): pile-watch
        // windows follow the same activity-prune rule — a repo that
        // went clean or succeeded restarts its rate window fresh.
        prune_repo_liveness(&mut pile_watch, &activity);
        // ADDED 2026-09-18 (v0.113.68, watchdog audit): `quiet_evidence`
        // was removed only at the clean fast-path, so filter-clean and
        // vanished repos leaked entries (bounded by repo count, rebuilt
        // on demand — benign, but untidy). Same activity-prune rule.
        prune_repo_liveness(&mut quiet_evidence, &activity);
        // ADDED 2026-09-18 (v0.113.68, watchdog audit): drop expired
        // max-fail backoffs instead of carrying dead `until` stamps.
        let persist_now = Instant::now();
        if spool_maintenance
            .as_ref()
            .is_some_and(|job| job.is_finished())
        {
            let _ = spool_maintenance
                .take()
                .expect("finished maintenance job")
                .await;
        }
        // The reapers fence each spool and recheck its published proof
        // before removal. Scheduling one idle checkout at a time keeps
        // those walks off the local commit semaphore.
        if spool_maintenance.is_none()
            && persist_now >= next_spool_maintenance
            && sync_semaphore.available_permits() > 0
            && !memory_admission::maintenance_held()
        {
            next_spool_maintenance = persist_now + Duration::from_secs(15);
            let candidate = repo_set
                .range::<PathBuf, _>((
                    std::ops::Bound::Excluded(&last_spool_repo),
                    std::ops::Bound::Unbounded,
                ))
                .chain(repo_set.iter().take_while(|repo| *repo <= &last_spool_repo))
                .find(|repo| {
                    !in_flight.contains(*repo)
                        && !provisioning_jobs.contains_key(*repo)
                        && activity
                            .get(*repo)
                            .is_none_or(|row| row.dirty_since.is_none())
                })
                .cloned();
            if let Some(repo) = candidate {
                last_spool_repo = repo.clone();
                let policy = policy.clone();
                spool_maintenance = Some(tokio::spawn(async move {
                    if !crate::sync::commit_allowed_by_ownership(&repo, &policy) {
                        return;
                    }
                    crate::git::reap_abandoned_spools(
                        &repo,
                        policy.epoch_spool_max_age_secs,
                        policy.stage_op_timeout_secs,
                    )
                    .await;
                    crate::git::reap_redundant_spools_with_mode(
                        &repo,
                        policy.epoch_spool_max_age_secs,
                        policy.stage_op_timeout_secs,
                        policy.aggressive_epoch_spool_reclaim,
                    )
                    .await;
                }));
            }
        }
        prune_expired_cooldowns(&mut max_fail_cooldowns, persist_now);
        save_dispatch_holds(&dispatch_holds, persist_now);
        let evidence_probes = status_pending
            .union(&classification_pending)
            .cloned()
            .collect();
        let evidence_maintenance = provisioning_jobs.keys().cloned().collect();
        let retry_maps = [
            &status_retry_after,
            &classification_cooldowns,
            &branch_retry_after,
            &max_fail_cooldowns,
            &stage_cooldowns,
        ];
        let mut evidence = scheduler_evidence::build(
            scheduler_evidence::Inputs {
                activity: &activity,
                eligible: &evidence_eligible,
                probes: &evidence_probes,
                maintenance: &evidence_maintenance,
                retries: &retry_maps,
                recovery: &sync_recovery,
                admitted: &last_dispatch,
            },
            persist_now,
            scheduler_evidence::epoch(),
        );
        let memory_held = memory_admission::held();
        evidence.memory_admission_held = Some(memory_held);
        if memory_held {
            last_memory_hold = Some(persist_now);
            for (repo, (reason, started)) in &dispatch_holds {
                if reason == PRESSURE_PROBE_HOLD {
                    let row = evidence.repos.entry(repo.clone()).or_default();
                    if row.phase.is_none() {
                        row.phase = Some(scheduler_evidence::Phase::Queued);
                        row.pressure_wait_secs =
                            Some(persist_now.saturating_duration_since(*started).as_secs());
                    }
                }
            }
        }
        scheduler_evidence::save(&evidence);

        // === Sustained-state notifications ===
        // Check for repos that have been in a concerning state for too long.
        // These fire once per repo per sustained incident, rate-limited to 30 min.
        let notification_now = Instant::now();
        // CHANGED 2026-11-06 (sync-stall fix): the "Stuck Ahead" threshold is
        // no longer a flat 10 minutes. It is derived per repo from the
        // publication budget the daemon grants that queue depth — see
        // `stuck_ahead_threshold`.
        const STUCK_BEHIND_THRESHOLD: Duration = Duration::from_secs(1800); // 30 min
        const MIRROR_DEGRADED_THRESHOLD: usize = 3; // 3 consecutive fails
                                                    // ADDED 2026-07-22 (v0.112.37): sustained needs-human states.
        const BLOCKED_NOTIFY_THRESHOLD: Duration = scheduler_evidence::SUSTAINED_BLOCK;
        const UNOWNED_NOTIFY_THRESHOLD: Duration = Duration::from_secs(900); // 15 min

        for (repo, entry) in &activity {
            // Repo stuck ahead (unpushed commits piling up)
            //
            // CHANGED 2026-11-06 (sync-stall fix): the threshold is the
            // daemon's OWN publication budget for this queue depth, not a flat
            // 10 minutes. The daemon grants a deep queue half an hour
            // (`scale_push_timeout`), so warning after 10 minutes reported a
            // permitted, in-progress round as a possible failure — and that
            // alarm is what sent the coding agents into a hand-verification
            // loop against a daemon that was publishing normally.
            // CHANGED 2026-12-08 (stale-alert fix): activity is an in-memory
            // observation and can retain an old ahead_since while a late
            // worker result or remote refresh catches up. Revalidate only the
            // ref comparison before putting a repo in the desktop issue
            // summary. This is cheap and does not classify the worktree or
            // start a push.
            let verified_ahead = if entry.ahead_count > 0 {
                match crate::sync::count_ahead_commits(repo).await {
                    Ok(count) => count,
                    Err(error) => {
                        veprintln!(
                            2,
                            "🐛 {} stuck-ahead revalidation unavailable: {error:#}",
                            repo.display()
                        );
                        0
                    }
                }
            } else {
                0
            };
            let ahead_threshold =
                stuck_ahead_threshold(policy.push_op_timeout_secs, verified_ahead);
            if verified_ahead > 0
                && !memory_held
                && !scheduler_evidence::publication_admitted_or_waiting(repo)
                && sustained_threshold_met(entry.ahead_since, notification_now, ahead_threshold)
            {
                // ADDED 2026-09-20 (v0.113.83): while the repo is
                // Exhausted-paused the Push Stuck page (with repair
                // command) is already in the tray — skip the duplicate.
                // The throttle slot is NOT burned, so unpausing pages
                // promptly. Under-budget retries keep the early warning.
                let failure = get_stuck_push_info(repo).filter(|info| {
                    current_publication_failure(info, crate::git::head_tip(repo).as_deref())
                });
                let paused = failure.as_ref().is_some_and(|info| {
                    stuck_ahead_covered_by_pause(info.consecutive_failures, policy.push_max_retries)
                });
                if failure.is_none() {
                    // Age without a failed attempt is scheduler delay, not an
                    // inferred push error. Keep it visible in `repos`, with
                    // the fleet memory hold exposed separately in `health`.
                    if notify_throttled_escalating(
                        &mut remote_notify_cooldowns,
                        &mut remote_notify_streaks,
                        &format!("publication-delayed-{}", repo.display()),
                        Duration::from_secs(1800),
                        NOTIFY_ESCALATION_CAP,
                    ) {
                        eprintln!(
                            "⏳ {} publication delayed: {verified_ahead} unpublished commit(s), no push failure recorded",
                            repo.display()
                        );
                    }
                } else if paused {
                    if debug_enabled() {
                        eprintln!(
                            "🐛 {} stuck-ahead alert suppressed (push already Exhausted-paused; Push Stuck page stands)",
                            repo.display()
                        );
                    }
                } else {
                    let notify_key = format!("stuck-ahead-{}", repo.display());
                    // v0.113.84: condition-held → summary (ungated by the
                    // pause-suppress and the record throttle alike).
                    summary_issues.push((
                        repo.display().to_string(),
                        "Stuck Ahead (Unpushed)".to_string(),
                    ));
                    if notify_throttled(
                        &mut remote_notify_cooldowns,
                        &notify_key,
                        Duration::from_secs(1800),
                    ) {
                        // CHANGED 2026-11-06: the details carry what a reader
                        // needs to act — the depth, how long the queue has
                        // been non-empty, and the budget the daemon gave this
                        // round. "push may be failing" alone sent readers (and
                        // agents) to re-verify a push that was merely slow.
                        let queued = verified_ahead;
                        let waited = entry
                            .ahead_since
                            .map(|since| notification_now.duration_since(since).as_secs())
                            .unwrap_or(0);
                        crate::report::record_sync_alert(
                            repo,
                            "Stuck Ahead (Unpushed)",
                            &format!(
                                "{queued} commits not reaching origin for {}m (this round is allowed {}s) — push may be failing",
                                waited / 60,
                                ahead_threshold.as_secs(),
                            ),
                        );
                    }
                }
            }

            // Repo stuck behind (unpulled upstream changes)
            if sustained_threshold_met(entry.behind_since, notification_now, STUCK_BEHIND_THRESHOLD)
            {
                // v0.113.84: condition-held → summary (ungated by the
                // record throttle below).
                summary_issues.push((
                    repo.display().to_string(),
                    "Stuck Behind (Unpulled)".to_string(),
                ));
                let notify_key = format!("stuck-behind-{}", repo.display());
                if notify_throttled(
                    &mut remote_notify_cooldowns,
                    &notify_key,
                    Duration::from_secs(1800),
                ) {
                    crate::report::record_sync_alert(
                        repo,
                        "Stuck Behind (Unpulled)",
                        "upstream has unmerged changes for >30 min — pull may be failing",
                    );
                }
            }

            // ADDED 2026-09-18 (v0.113.67): dispatch-starved dirty repo.
            // Dirty longer than 10 min with no dispatch inside that window
            // pages WITH the current hold reason (classification-pending /
            // filter-clean / in-flight / reserve-race) instead of sitting
            // silent. Steady-but-slow repos (dispatch inside the window)
            // never trip.
            // CHANGED 2026-09-19 (v0.113.78, notification spam):
            // (1) boot grace — post-restart the fleet queues behind
            // the re-inspection storm, so starving inside the first
            // 15 min of uptime is expected backlog, not a stall;
            // (2) escalating throttle (30m → 8h cap) like the other
            // alerts, with streak reset on clear.
            let starved_key = format!("dispatch-starved-{}", repo.display());
            if let Some(dirty_at) = entry.dirty_since {
                let dirty_age = notification_now.saturating_duration_since(dirty_at);
                let dispatch_age = last_dispatch
                    .get(repo)
                    .copied()
                    .max(last_memory_hold)
                    .map(|t| notification_now.saturating_duration_since(t));
                if memory_held
                    || dispatch_holds
                        .get(repo)
                        .is_some_and(|(reason, _)| reason == PRESSURE_PROBE_HOLD)
                    || !dispatch_starved_past_boot_grace(scheduler_epoch.elapsed())
                    || !dispatch_starved(dirty_age, dispatch_age)
                {
                    reset_notify_streak(&mut remote_notify_streaks, &starved_key);
                } else if notify_throttled_escalating(
                    &mut remote_notify_cooldowns,
                    &mut remote_notify_streaks,
                    &starved_key,
                    Duration::from_secs(1800),
                    NOTIFY_ESCALATION_CAP,
                ) {
                    let hold = dispatch_holds
                        .get(repo)
                        .map(|(reason, since)| {
                            format!(
                                "{} for {}s",
                                reason,
                                notification_now.saturating_duration_since(*since).as_secs()
                            )
                        })
                        .unwrap_or_else(|| "no hold recorded (check journal)".to_string());
                    // CHANGED 2026-09-19 (v0.113.79): statistical
                    // notice, not an action-required conflict —
                    // transient popup instead of sticky Critical.
                    crate::report::send_sync_stat_notification(
                        repo,
                        "Dispatch Starved (>10 min)",
                        &format!(
                            "dirty but undispatched for {}s — hold: {}",
                            dirty_age.as_secs(),
                            hold
                        ),
                    );
                }
            }

            // Mirror degraded (one mirror consistently failing)
            for (mirror_name, fail_info) in &entry.mirror_consecutive_fails {
                if fail_info.consecutive >= MIRROR_DEGRADED_THRESHOLD {
                    // v0.113.84: condition-held → summary (ungated by
                    // throttle and incident-coalescing alike — the
                    // summary names live conditions; coalescing now only
                    // gates which RECORD wording lands).
                    summary_issues.push((
                        repo.display().to_string(),
                        format!("Mirror Degraded: {}", mirror_name),
                    ));
                    let notify_key = format!("mirror-{}-{}", repo.display(), mirror_name);
                    if notify_throttled(
                        &mut remote_notify_cooldowns,
                        &notify_key,
                        Duration::from_secs(1800),
                    ) {
                        // ADDED 2026-09-20 (v0.113.83): coalesce while a
                        // declared incident covers this repo — same shape
                        // as the stuck-retry/exhausted sites. During a
                        // fleet-wide outage (dead DNS 2026-09-20: every
                        // repo × every remote) per-mirror pages are the
                        // spam storm; the incident record covers them and
                        // per-repo pages resume on recovery (the throttle
                        // slot behaves exactly like the sibling
                        // stuck-retry/exhausted sites). The alerts-log /
                        // journal record still lands — only the DESKTOP
                        // page is coalesced.
                        if crate::forge::forge_incident_covers_repo(&repo.to_string_lossy()) {
                            if debug_enabled() {
                                eprintln!(
                                    "🐛 {} mirror-{} alert coalesced (forge incident covers this repo)",
                                    repo.display(),
                                    mirror_name
                                );
                            }
                            crate::report::record_sync_alert(
                                repo,
                                &format!("Mirror Degraded: {}", mirror_name),
                                &format!(
                                    "{} consecutive push failures — {} (coalesced: incident covers this repo)",
                                    fail_info.consecutive,
                                    crate::git::classify_push_failure(&fail_info.last_error)
                                ),
                            );
                            continue;
                        }
                        // CHANGED 2026-08-09 (v0.113.50, pi-goal-loop-audit
                        // divergence incident): the pre-fix text "mirror may
                        // be unreachable" misdirected the operator to
                        // network/credentials when the real cause was a
                        // history fork (non-fast-forward rejection). Name
                        // the classified cause instead.
                        let cause = crate::git::classify_push_failure(&fail_info.last_error);
                        // v0.113.84: desktop moved to the cycle-end
                        // summary; record keeps the paper trail.
                        crate::report::record_sync_alert(
                            repo,
                            &format!("Mirror Degraded: {}", mirror_name),
                            &format!(
                                "{} consecutive push failures — {}",
                                fail_info.consecutive, cause
                            ),
                        );
                    }
                }
            }

            // ADDED 2026-07-22 (v0.112.37): repo continuously
            // Blocked (merge/rebase in progress, commit-time
            // ownership guard, or another needs-human guard) for
            // >30 min. The darklord M10 block sat for ~a day with
            // zero desktop notifications.
            if sustained_threshold_met(
                entry.blocked_since,
                notification_now,
                BLOCKED_NOTIFY_THRESHOLD,
            ) {
                // v0.113.84: condition-held → summary (ungated by the
                // record throttle below).
                summary_issues.push((
                    repo.display().to_string(),
                    "Sync Blocked (>30 min)".to_string(),
                ));
                let notify_key = format!("blocked-{}", repo.display());
                if notify_throttled(
                    &mut remote_notify_cooldowns,
                    &notify_key,
                    Duration::from_secs(1800),
                ) {
                    crate::report::record_sync_alert(
                        repo,
                        "Sync Blocked (>30 min)",
                        &match crate::sync::last_deferral(repo) {
                            Some(reason) => format!("nothing is being committed; last refusal: {reason}"),
                            None => "blocked by a guard or needs manual intervention (merge/rebase in progress, or ownership/identity check) — run: dracon-sync repos -s".to_string(),
                        },
                    );
                }
            }

            // ADDED 2026-07-22 (v0.112.37): repo continuously
            // Unowned-skipped for >15 min. The F0.2 incident
            // (daemon's own source repo unowned for 25 minutes) had
            // no operator signal beyond the journal.
            if sustained_threshold_met(
                entry.unowned_since,
                notification_now,
                UNOWNED_NOTIFY_THRESHOLD,
            ) {
                // v0.113.84: condition-held → summary (ungated by the
                // record throttle below).
                summary_issues.push((
                    repo.display().to_string(),
                    "Repo Unowned (>15 min)".to_string(),
                ));
                let notify_key = format!("unowned-{}", repo.display());
                if notify_throttled(
                    &mut remote_notify_cooldowns,
                    &notify_key,
                    Duration::from_secs(1800),
                ) {
                    crate::report::record_sync_alert(
                        repo,
                        "Repo Unowned (>15 min)",
                        "daemon is skipping this repo (untrusted identity) — run: dracon-sync ownership --explain",
                    );
                }
            }
        }
        // ADDED 2026-09-19 (v0.113.79): persist throttle state so
        // the next restart resumes backoff instead of re-paging.
        // Tiny JSON, same once-per-cycle cadence as the in-flight
        // file — negligible cost.
        save_notify_state(&remote_notify_cooldowns, &remote_notify_streaks);

        // ADDED 2026-09-20 (v0.113.84): single tray item, re-derived
        // every cycle. Replaces the per-repo desktop pages above (now
        // log-only): at most one daemon notification exists, updated in
        // place on change, auto-cleared with an all-clear on resolve.
        // Declared forge incidents are named first — during an outage
        // the summary says WHAT is happening, not just which repos.
        {
            let mut summary = Vec::with_capacity(summary_issues.len() + 2);
            for host in crate::forge::forge_incident_hosts() {
                summary.push((
                    "fleet".to_string(),
                    format!("outage: {} (auto-retrying)", host),
                ));
            }
            summary.append(&mut summary_issues);
            crate::report::sync_summary_notification(&summary);
        }

        // ADDED 2026-07-30 (v0.113.25): periodic visibility sweep.
        // Spawned (non-blocking) once per sync_visibility_interval_hours;
        // `sync_mirror_visibility` itself early-returns on fresh caches,
        // so only genuinely stale/missing entries cost a `gh api` call.
        // Mirror flips use the same remotes as the sync-time path, so
        // visibility drift on idle repos is corrected identically.
        let sweep_due = policy.sync_visibility
            && last_visibility_sweep.is_none_or(|t| {
                t.elapsed()
                    >= Duration::from_secs(policy.sync_visibility_interval_hours.max(1) * 3600)
            });
        if sweep_due {
            last_visibility_sweep = Some(Instant::now());
            let sweep_repos: Vec<PathBuf> = repo_set.iter().cloned().collect();
            let sweep_remotes = policy.remotes.clone();
            let sweep_interval = policy.sync_visibility_interval_hours;
            tokio::task::spawn_blocking(move || {
                for repo in &sweep_repos {
                    let origin_raw = crate::git::multi_remote::get_remote_url(repo, "origin");
                    let vis_url = origin_raw
                        .as_ref()
                        .filter(|u| crate::visibility::parse_github_owner_repo(u).is_some())
                        .cloned()
                        .or_else(|| crate::git::multi_remote::get_remote_url(repo, "github"))
                        .or(origin_raw);
                    if let Some(url) = vis_url {
                        if crate::visibility::parse_github_owner_repo(&url).is_some() {
                            crate::visibility::sync_mirror_visibility(
                                &url,
                                &sweep_remotes,
                                repo,
                                sweep_interval,
                            );
                        }
                    }
                }
            });
        }

        if debug_enabled() {
            eprintln!(
                "scheduler: cycle_complete elapsed_ms={}",
                cycle_started.elapsed().as_millis()
            );
        }
        // CHANGED 2026-08-11 (audit LOW, daemon.rs:3524-3576): the
        // bottom-of-cycle sleep is responsive — it wakes early on
        // SIGHUP (reload lands at the next loop top) and on a fresh
        // freeze marker (pause lands at the next loop top instead of
        // a full pulse later). With `pulse_interval_secs` up to 120s+,
        // the plain `sleep(scan_interval)` kept operator remediations
        // (kill -HUP, `pause`/`resume`) blind for a whole pulse.
        sleep_responsive(
            &reload_notify,
            || freeze_reason(&policy_path).is_some(),
            next_quiet_deadline.map_or(
                remaining_pulse(Duration::from_secs(scan_interval), cycle_started.elapsed()),
                |deadline| {
                    remaining_pulse(Duration::from_secs(scan_interval), cycle_started.elapsed())
                        .min(deadline.saturating_duration_since(Instant::now()))
                },
            ),
        )
        .await;
    }
    // === Daemon shutdown: stop admission, cancel AND join owned work ===
    if let Some(job) = spool_maintenance {
        job.abort();
        let _ = job.await;
    }
    for job in provisioning_jobs.values() {
        job.abort();
    }
    for (repo, job) in provisioning_jobs {
        let _ = job.await;
        scheduler_evidence::worker_idle(&repo);
    }
    // Cancellation is a request. Clearing the in-flight/stopped evidence before
    // the owned workers actually exit would claim a clean stop while a push
    // hook or a local commit mutation is still running, and would let a
    // restarted daemon race the predecessor's hooks. Join with a bounded
    // deadline; escalation stays inside each worker's owned process group.
    for repo in in_flight.clone() {
        request_worker_cancellation(&sync_workers, &repo);
    }
    for repo in sync_workers.keys() {
        scheduler_evidence::worker_not_committing(repo);
    }
    let drain_secs = SyncPolicy::load(&policy_path)
        .map(|policy| policy.trailing_drain_deadline_secs)
        .unwrap_or(120)
        .max(5);
    // Join the owned workers. `sync_workers` is the authoritative set and
    // `detached_syncs` supplies the join results; counting BOTH as outstanding
    // double-counted the same tasks (a detached entry is also a live worker),
    // so the counter could never reach zero and shutdown burned the whole
    // budget on a fleet that had already stopped.
    let deadline = Instant::now() + Duration::from_secs(drain_secs);
    let unjoined = drain_owned_workers(
        &mut sync_workers,
        &mut detached_syncs,
        &mut in_flight,
        &mut detached_since,
        deadline,
    )
    .await;
    if unjoined > 0 {
        eprintln!(
            "⚠️ shutdown: {unjoined} owned sync task(s) did not join within {drain_secs}s — leaving their evidence in place rather than claiming a clean stop"
        );
        return Ok(());
    }
    // Removing the file signals to `repos` that the daemon is no
    // running, so no rows can be "actively being processed".
    save_in_flight(&HashSet::new());
    scheduler_evidence::save(&scheduler_evidence::Snapshot::empty("stopped"));
    Ok(())
}

#[cfg(test)]
mod submodule_materialize_tests {
    use super::*;
    use std::process::Command;

    /// Build a fixture parent with N submodules whose
    /// `.git/modules/<name>` gitdirs exist (mimicking
    /// post-`git submodule update --init` state). The watch root
    /// is the tempdir itself. Returns `(parent, [submodule_names])`.
    ///
    /// `sub_specs` is a list of `(gitmodules_name, worktree_name,
    /// path_in_parent)`. Splitting these out explicitly avoids
    /// fragile name parsing: the real operator config uses
    /// `web-games-polis` with path `web/games/wip/polis`, and
    /// the worktree name is the path's basename.
    fn build_fixture_with_submodules(tmp: &Path, sub_specs: &[(&str, &str, &str)]) -> PathBuf {
        let parent = tmp.join("dracon-platform");
        std::fs::create_dir_all(&parent).unwrap();
        let run = |args: &[&str]| {
            Command::new("git")
                .args(args)
                .current_dir(&parent)
                .output()
                .unwrap()
        };
        assert!(run(&["init", "-q"]).status.success());
        assert!(run(&["config", "user.email", "test@example.com"])
            .status
            .success());
        assert!(run(&["config", "user.name", "Test"]).status.success());
        assert!(run(&["config", "commit.gpgsign", "false"]).status.success());
        assert!(run(&["config", "tag.gpgsign", "false"]).status.success());
        // Disable hooks so globally-installed warden hooks don't reject
        // commits in temp test repos that lack `.gitattributes` with
        // `filter=dracon`. See AUDIT-3-UTILITIES-2026-07-10.md CONCERN #4.
        assert!(run(&["config", "core.hooksPath", "/dev/null"])
            .status
            .success());
        std::fs::write(parent.join("README.md"), b"# p\n").unwrap();
        assert!(run(&["add", "README.md"]).status.success());
        assert!(run(&["commit", "-q", "-m", "init"]).status.success());

        let mut gitmodules = String::new();
        for (subname, _worktree_name, path_in_parent) in sub_specs {
            let sub_gitdir = parent.join(".git/modules").join(subname);
            std::fs::create_dir_all(&sub_gitdir).unwrap();
            let run_sub = |args: &[&str]| {
                Command::new("git")
                    .args(args)
                    .current_dir(&sub_gitdir)
                    .output()
                    .unwrap()
            };
            assert!(run_sub(&["init", "-q"]).status.success());
            assert!(run_sub(&["config", "user.email", "test@example.com"])
                .status
                .success());
            assert!(run_sub(&["config", "user.name", "Test"]).status.success());
            assert!(run_sub(&["config", "commit.gpgsign", "false"])
                .status
                .success());
            assert!(run_sub(&["config", "tag.gpgsign", "false"])
                .status
                .success());
            // Disable hooks so globally-installed warden hooks don't reject
            // commits in temp test repos that lack `.gitattributes` with
            // `filter=dracon`. See AUDIT-3-UTILITIES-2026-07-10.md CONCERN #4.
            assert!(run_sub(&["config", "core.hooksPath", "/dev/null"])
                .status
                .success());
            std::fs::write(sub_gitdir.join("README.md"), b"# sub\n").unwrap();
            assert!(run_sub(&["add", "README.md"]).status.success());
            assert!(run_sub(&["commit", "-q", "-m", "init"]).status.success());
            let _ = run_sub(&["config", "--unset-all", "core.worktree"]);
            let _ = run_sub(&["reset"]);
            let sub_head = String::from_utf8_lossy(&run_sub(&["rev-parse", "HEAD"]).stdout)
                .trim()
                .to_string();
            std::fs::create_dir_all(parent.join(path_in_parent)).unwrap();
            std::fs::write(
                parent.join(format!("{}/.git", path_in_parent)),
                format!("gitdir: {}\n", sub_gitdir.display()),
            )
            .unwrap();
            Command::new("git")
                .args([
                    "update-index",
                    "--add",
                    "--cacheinfo",
                    &format!("160000,{},{}", sub_head, path_in_parent),
                ])
                .current_dir(&parent)
                .output()
                .unwrap();
            gitmodules.push_str(&format!(
                "[submodule \"{}\"]\n\tpath = {}\n\turl = git@github.com:DraconDev/{}.git\n",
                subname, path_in_parent, subname
            ));
        }
        std::fs::write(parent.join(".gitmodules"), gitmodules).unwrap();
        parent
    }

    #[tokio::test]
    async fn materialize_pending_submodules_does_not_create_standalone_worktrees() {
        // REGRESSION for goal `730eaf2a` (2026-07-08): the daemon must
        // NOT materialize top-level standalone worktrees at
        // `<watch_root>/<name>` (e.g. /tmp/.../polis/). Submodules are
        // watched only via their nested checkout. Build a parent with 3
        // submodules, run the materialize pass, and assert that NO
        // standalone worktrees appear at the path-basename anchor.
        let tmp = tempfile::tempdir().unwrap();
        let watch_root = tmp.path().to_path_buf();
        let parent = build_fixture_with_submodules(
            &watch_root,
            &[
                ("web-games-polis", "polis", "web/games/wip/polis"),
                ("web-games-deathrun", "deathrun", "web/games/wip/deathrun"),
                (
                    "web-games-junk-runner",
                    "junk-runner",
                    "web/games/wip/junk-runner",
                ),
            ],
        );

        let repos = vec![parent.clone()];
        let roots = vec![watch_root.clone()];
        // The test passes an empty policy (no remotes); the
        // materialize call should still succeed without adding
        // any remotes.
        let test_policy = crate::policy::SyncPolicy::default();
        materialize_pending_submodules(&repos, &roots, &test_policy).await;

        // After the pass, NO standalone worktrees may exist at the
        // path-basename anchor (e.g. /tmp/.../polis/). This is the
        // core invariant fixed by goal 730eaf2a.
        for name in &["polis", "deathrun", "junk-runner"] {
            let wt = watch_root.join(name);
            assert!(
                !wt.exists(),
                "materialize_pending_submodules must NOT create a standalone worktree at {} (goal 730eaf2a)",
                wt.display()
            );
        }
    }

    #[tokio::test]
    async fn materialize_pending_submodules_leaves_existing_dirs_untouched() {
        // REGRESSION for goal `730eaf2a`: even if a directory happens to
        // exist at the path-basename anchor (e.g. a user-created dir or a
        // leftover from a previous layout), the materialize pass must NOT
        // create/clobber a standalone worktree there.
        let tmp = tempfile::tempdir().unwrap();
        let watch_root = tmp.path().to_path_buf();
        let parent = build_fixture_with_submodules(
            &watch_root,
            &[
                ("web-games-polis", "polis", "web/games/wip/polis"),
                ("web-games-deathrun", "deathrun", "web/games/wip/deathrun"),
            ],
        );

        // Pre-create a polis directory with a marker file (simulating an
        // unrelated dir at the basename anchor).
        let polis = watch_root.join("polis");
        std::fs::create_dir_all(&polis).unwrap();
        std::fs::write(polis.join("marker.txt"), b"keep me").unwrap();

        let repos = vec![parent.clone()];
        let roots = vec![watch_root.clone()];
        let test_policy = crate::policy::SyncPolicy::default();
        materialize_pending_submodules(&repos, &roots, &test_policy).await;

        // The marker must still exist (not clobbered into a worktree).
        assert!(
            polis.join("marker.txt").exists(),
            "pre-existing dir at basename anchor was clobbered"
        );
        // And no standalone worktree was created for deathrun either.
        assert!(
            !watch_root.join("deathrun").exists(),
            "materialize_pending_submodules must NOT create a standalone worktree at deathrun (goal 730eaf2a)"
        );
    }

    // ── sleep_responsive (audit LOW 2026-08-11: SIGHUP / freeze
    //    marker latency — daemon.rs:3524-3576) ──

    #[tokio::test]
    async fn test_sleep_responsive_wakes_early_on_notify() {
        // A SIGHUP must end the sleep immediately (the reload flag is
        // set by the handler; the Notify only wakes the sleep).
        let notify = std::sync::Arc::new(tokio::sync::Notify::new());
        let n2 = notify.clone();
        let waker = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            n2.notify_waiters();
        });
        let start = Instant::now();
        sleep_responsive(&notify, || false, Duration::from_secs(5)).await;
        waker.await.unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "must wake on notify, slept {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn test_sleep_responsive_wakes_early_on_predicate() {
        // A freeze-marker flip (pause → resume) must end the sleep
        // within one slice.
        let notify = tokio::sync::Notify::new();
        let flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag2 = flag.clone();
        let flipper = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            flag2.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let start = Instant::now();
        sleep_responsive(
            &notify,
            || flag.load(std::sync::atomic::Ordering::SeqCst),
            Duration::from_secs(5),
        )
        .await;
        flipper.await.unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "must wake on predicate flip, slept {:?}",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn test_sleep_responsive_respects_total() {
        // Without notify or predicate activity the sleep must last
        // the full duration (no busy-loop / early return).
        let notify = tokio::sync::Notify::new();
        let start = Instant::now();
        sleep_responsive(&notify, || false, Duration::from_millis(300)).await;
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(250),
            "must not return early, slept {:?}",
            elapsed
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "must not oversleep, slept {:?}",
            elapsed
        );
    }
}
