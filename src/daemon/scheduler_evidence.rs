//! Versioned observational evidence; never changes admission or ownership.
use super::{recovery::SyncRecovery, RepoActivity};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Phase {
    Queued,
    Working,
    Cancelling,
    Inspecting,
    Retrying,
    Blocked,
    /// A local commit pass is running in this repository.
    Committing,
    /// An immutable-tip publication command is actually executing. Never set
    /// by reservation or by local ownership alone.
    Pushing,
}

/// Live worker stamps. Observational only: nothing here influences admission,
/// ownership, ordering or deadlines, so a stale/absent stamp can never change
/// behaviour — only what the operator is told is happening.
#[derive(Clone, Copy, Debug, Default)]
struct WorkerStamp {
    /// Local commit pass running for this repository.
    committing: bool,
    /// Immutable-tip publication command actually executing.
    publishing_since: Option<Instant>,
    running_commands: usize,
    waiting_commands: usize,
    queued_since: Option<Instant>,
    queue_time: Duration,
    publication_budget: Option<Duration>,
    /// Last observation time, used to expire abandoned stamps.
    touched: Option<Instant>,
}

/// Local-work stamps expire quickly: a `Committing` stamp nobody refreshed is
/// stale evidence. Publication stamps stay valid much longer because a real
/// pre-push gate legitimately runs for minutes; the upload's own deadline is
/// the bound, not this window.
const WORKER_STAMP_FRESH_SECS: u64 = 120;
const PUBLICATION_STAMP_FRESH_SECS: u64 = 3600;

static WORKER_PHASES: std::sync::OnceLock<
    std::sync::Mutex<std::collections::HashMap<PathBuf, WorkerStamp>>,
> = std::sync::OnceLock::new();

fn worker_phases() -> &'static std::sync::Mutex<std::collections::HashMap<PathBuf, WorkerStamp>> {
    WORKER_PHASES.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn update_stamp(repo: &Path, apply: impl FnOnce(&mut WorkerStamp)) {
    let mut map = worker_phases().lock().expect("worker phase map poisoned");
    let stamp = map.entry(repo.to_path_buf()).or_default();
    apply(stamp);
    stamp.touched = Some(Instant::now());
}

/// A local commit pass is starting (or has just finished).
pub(crate) fn worker_committing(repo: &Path) {
    update_stamp(repo, |stamp| stamp.committing = true);
}

/// Local work is no longer mutating this repository. Publication evidence, if
/// any, is deliberately preserved: the upload may still be running.
pub(crate) fn worker_not_committing(repo: &Path) {
    update_stamp(repo, |stamp| stamp.committing = false);
}

/// Inject an execution stamp for evidence fixtures.
#[cfg(test)]
pub(crate) fn worker_publishing(repo: &Path, active: bool) {
    update_stamp(repo, |stamp| {
        if active {
            stamp.publishing_since.get_or_insert_with(Instant::now);
        } else {
            stamp.publishing_since = None;
        }
    });
}

pub(crate) async fn local_commit_phase<T>(
    repo: &Path,
    work: impl std::future::Future<Output = T>,
) -> T {
    struct Stamp<'a>(&'a Path);
    impl Drop for Stamp<'_> {
        fn drop(&mut self) {
            worker_not_committing(self.0);
        }
    }
    worker_committing(repo);
    let _stamp = Stamp(repo);
    work.await
}

pub(crate) fn set_publication_budget(
    repo: &Path,
    policy: &crate::policy::SyncPolicy,
    timeout: u64,
    targets: u64,
) {
    update_stamp(repo, |stamp| {
        stamp.publication_budget = Some(super::recovery::planned_execution_budget(
            policy, timeout, targets,
        ));
    });
}

pub(super) fn publication_budget(repo: &Path) -> Option<Duration> {
    worker_phases()
        .lock()
        .expect("worker phase map poisoned")
        .get(repo)
        .and_then(|stamp| stamp.publication_budget)
}

pub(super) fn publication_admitted_or_waiting(repo: &Path) -> bool {
    worker_phases()
        .lock()
        .expect("worker phase map poisoned")
        .get(repo)
        .is_some_and(|stamp| stamp.running_commands + stamp.waiting_commands > 0)
}

/// Own one command's queue/execution evidence through completion or cancellation.
pub(crate) struct PublicationCommand {
    repo: PathBuf,
    running: bool,
}

fn update_publication(repo: &Path, update: impl FnOnce(&mut WorkerStamp)) {
    update_stamp(repo, |stamp| {
        let now = Instant::now();
        update(stamp);
        if stamp.running_commands > 0 {
            stamp.publishing_since.get_or_insert(now);
        } else {
            stamp.publishing_since = None;
        }
        if stamp.waiting_commands > 0 && stamp.running_commands == 0 {
            stamp.queued_since.get_or_insert(now);
        } else if let Some(started) = stamp.queued_since.take() {
            stamp.queue_time += now.saturating_duration_since(started);
        }
    });
}

pub(crate) fn publication_queued(repo: &Path) -> PublicationCommand {
    update_publication(repo, |stamp| stamp.waiting_commands += 1);
    PublicationCommand {
        repo: repo.to_path_buf(),
        running: false,
    }
}

impl PublicationCommand {
    pub(crate) fn started(mut self) -> Self {
        update_publication(&self.repo, |stamp| {
            stamp.waiting_commands -= 1;
            stamp.running_commands += 1;
        });
        self.running = true;
        self
    }
}

impl Drop for PublicationCommand {
    fn drop(&mut self) {
        update_publication(&self.repo, |stamp| {
            if self.running {
                stamp.running_commands -= 1;
            } else {
                stamp.waiting_commands -= 1;
            }
        });
    }
}

#[cfg(test)]
pub(crate) fn publication_waiters_for_fixture(repo: &Path) -> usize {
    worker_phases()
        .lock()
        .unwrap()
        .get(repo)
        .map_or(0, |stamp| stamp.waiting_commands)
}

pub(super) fn publication_queue_time(repo: &Path, now: Instant) -> Duration {
    worker_phases()
        .lock()
        .expect("worker phase map poisoned")
        .get(repo)
        .map(|stamp| {
            stamp.queue_time
                + stamp
                    .queued_since
                    .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
        })
        .unwrap_or_default()
}

/// Clear a finished worker's stamps so a stale phase cannot describe new work.
pub(crate) fn worker_idle(repo: &Path) {
    worker_phases()
        .lock()
        .expect("worker phase map poisoned")
        .remove(repo);
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct RepoEvidence {
    pub phase: Option<Phase>,
    pub execution_secs: Option<u64>,
    pub retry_secs: Option<u64>,
    /// First continuously dirty observation, NOT last commit/file age.
    pub dirty_secs: Option<u64>,
    /// Effective filter-aware classification completed this cycle.
    pub eligible: bool,
    /// Admission is not progress; kept separate from execution age.
    pub admitted_secs: Option<u64>,
    /// Publication waiting for admission or running independently of local work.
    #[serde(default)]
    pub publication_phase: Option<Phase>,
    /// Continuous age of the current publication phase.
    #[serde(default)]
    pub publication_secs: Option<u64>,
    /// A new probe is held by the daemon's memory-pressure brake.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pressure_wait_secs: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Snapshot {
    pub version: u32,
    pub written_at: u64,
    pub mode: String,
    #[serde(default)]
    pub memory_admission_held: Option<bool>,
    pub repos: BTreeMap<PathBuf, RepoEvidence>,
}
pub(crate) const FRESH_SECS: u64 = 30;

impl Snapshot {
    pub(super) fn empty(mode: &str) -> Self {
        Self {
            version: 1,
            written_at: epoch(),
            mode: mode.into(),
            memory_admission_held: None,
            repos: BTreeMap::new(),
        }
    }
    /// Future clocks and old/unknown schemas cannot establish current work.
    pub(crate) fn is_fresh(&self, now: u64) -> bool {
        self.version == 1
            && self.written_at <= now
            && now - self.written_at <= FRESH_SECS
            && matches!(
                self.mode.as_str(),
                "running" | "paused" | "discovering" | "stopped"
            )
    }
}

/// How long a repo must stay refused before it is reported and alerted as blocked.
pub(super) const SUSTAINED_BLOCK: std::time::Duration = std::time::Duration::from_secs(1800);

pub(super) struct Inputs<'a> {
    pub activity: &'a HashMap<PathBuf, RepoActivity>,
    pub eligible: &'a HashSet<PathBuf>,
    pub probes: &'a HashSet<PathBuf>,
    pub maintenance: &'a HashSet<PathBuf>,
    pub retries: &'a [&'a HashMap<PathBuf, Instant>],
    pub recovery: &'a SyncRecovery,
    pub admitted: &'a HashMap<PathBuf, Instant>,
}

pub(super) fn build(inputs: Inputs<'_>, now: Instant, written_at: u64) -> Snapshot {
    let mut repos = inputs.recovery.observations(now);
    for path in inputs
        .activity
        .keys()
        .chain(inputs.eligible)
        .chain(inputs.admitted.keys())
        .chain(inputs.probes)
        .chain(inputs.maintenance)
    {
        repos.entry(path.clone()).or_default();
    }
    for map in inputs.retries {
        for (path, until) in *map {
            if *until > now {
                let row = repos.entry(path.clone()).or_default();
                let wait = until.duration_since(now).as_secs().max(1);
                row.retry_secs = Some(row.retry_secs.unwrap_or(0).max(wait));
            }
        }
    }
    let stamps = worker_phases()
        .lock()
        .map(|map| {
            map.iter()
                .map(|(path, stamp)| (path.clone(), *stamp))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    for (path, stamp) in stamps {
        // An executing publication is NOT abandoned merely because it is slow:
        // real pre-push gates routinely take minutes, and the round holds its
        // publication lease for exactly that long. Its own operation deadline
        // (and the worker's execution budget) bound it, so the stamp stays
        // valid while the upload is genuinely running. Local-work stamps keep
        // the short window: a stuck `Commit` is a real problem worth expiring.
        let live = match stamp.publishing_since {
            Some(_) => stamp.touched.is_some_and(|at| {
                now.saturating_duration_since(at).as_secs() <= PUBLICATION_STAMP_FRESH_SECS
            }),
            None => stamp.touched.is_some_and(|at| {
                now.saturating_duration_since(at).as_secs() <= WORKER_STAMP_FRESH_SECS
            }),
        };
        if live || stamp.running_commands > 0 || stamp.waiting_commands > 0 {
            let row = repos.entry(path).or_default();
            // Real command execution outranks the reservation-derived
            // `Working`, and publication is reported independently of local
            // work so simultaneous committing + pushing stays visible.
            if let Some(started) = stamp.publishing_since {
                row.publication_phase = Some(Phase::Pushing);
                row.publication_secs = Some(now.saturating_duration_since(started).as_secs());
                if row.phase != Some(Phase::Cancelling) {
                    row.phase = Some(Phase::Pushing);
                }
            } else if stamp.committing && row.phase != Some(Phase::Cancelling) {
                row.phase = Some(Phase::Committing);
            }
            if let Some(started) = stamp.queued_since {
                row.publication_phase = Some(Phase::Queued);
                row.publication_secs = Some(now.saturating_duration_since(started).as_secs());
                if !matches!(row.phase, Some(Phase::Cancelling | Phase::Committing)) {
                    row.phase = Some(Phase::Queued);
                }
            }
        }
    }
    for (path, row) in &mut repos {
        let activity = inputs.activity.get(path);
        row.dirty_secs = activity
            .and_then(|a| a.dirty_since)
            .map(|since| now.saturating_duration_since(since).as_secs());
        row.eligible = inputs.eligible.contains(path);
        row.admitted_secs = inputs
            .admitted
            .get(path)
            .map(|since| now.saturating_duration_since(*since).as_secs());
        // A repo refused for this long is blocked, even while a retry is
        // looking at it again. Real commits and pushes still show as such.
        if matches!(row.phase, Some(Phase::Working | Phase::Inspecting))
            && activity
                .and_then(|a| a.blocked_since)
                .is_some_and(|since| now.saturating_duration_since(since) >= SUSTAINED_BLOCK)
        {
            row.phase = Some(Phase::Blocked);
        }
        // Actual ownership wins over old cooldowns, followed by known gates.
        if row.phase.is_none() {
            row.phase = if inputs.maintenance.contains(path) {
                // Handle ownership alone is not an execution-start stamp.
                Some(Phase::Queued)
            } else if inputs.probes.contains(path) {
                Some(Phase::Inspecting)
            } else if row.retry_secs.is_some()
                && activity.is_some_and(|a| a.blocked_since.is_some())
            {
                Some(Phase::Blocked)
            } else if row.retry_secs.is_some() {
                Some(Phase::Retrying)
            } else {
                None
            };
        }
    }
    Snapshot {
        version: 1,
        written_at,
        mode: "running".into(),
        memory_admission_held: None,
        repos,
    }
}

fn path() -> PathBuf {
    dirs::state_dir()
        .unwrap_or_else(|| PathBuf::from("/tmp"))
        .join("dracon/dracon-sync-scheduler-evidence.json")
}
pub(super) fn epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|t| t.as_secs())
        .unwrap_or(0)
}
pub(super) fn save(snapshot: &Snapshot) {
    if let Err(error) = save_at(&path(), snapshot) {
        eprintln!("⚠️ scheduler evidence write failed: {error}");
    }
}
fn save_at(path: &Path, snapshot: &Snapshot) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    let bytes = serde_json::to_vec(snapshot)?;
    std::fs::write(&tmp, bytes)?;
    if let Err(error) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(tmp);
        return Err(error);
    }
    Ok(())
}
pub(crate) fn load() -> Option<Snapshot> {
    let snapshot: Snapshot = serde_json::from_slice(&std::fs::read(path()).ok()?).ok()?;
    snapshot.is_fresh(epoch()).then_some(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn eligible_and_admitted_repos_survive_without_activity_entries() {
        let now = Instant::now();
        let eligible_repo = PathBuf::from("eligible-without-activity");
        let admitted_repo = PathBuf::from("admitted-without-activity");
        let eligible = HashSet::from([eligible_repo.clone()]);
        let admitted = HashMap::from([(admitted_repo.clone(), now)]);
        let snapshot = build(
            Inputs {
                activity: &HashMap::new(),
                eligible: &eligible,
                probes: &HashSet::new(),
                maintenance: &HashSet::new(),
                retries: &[],
                recovery: &SyncRecovery::default(),
                admitted: &admitted,
            },
            now,
            100,
        );
        let row = snapshot
            .repos
            .get(&eligible_repo)
            .expect("eligible evidence was dropped");
        assert!(row.eligible);
        assert_eq!(row.phase, None, "eligibility is not execution");
        let row = snapshot
            .repos
            .get(&admitted_repo)
            .expect("admission evidence was dropped");
        assert_eq!(row.admitted_secs, Some(0));
        assert_eq!(row.phase, None, "past admission is not current execution");
        assert!(!row.eligible, "admission does not establish current dirt");
        assert!(!snapshot.repos.contains_key(Path::new("unobserved")));
    }

    #[test]
    fn scheduler_evidence_freshness_and_roundtrip_are_fail_closed() {
        let mut snapshot = Snapshot::empty("running");
        snapshot.written_at = 100;
        for (now, expected) in [(99, false), (100, true), (130, true), (131, false)] {
            assert_eq!(snapshot.is_fresh(now), expected);
        }
        snapshot.version = 2;
        assert!(!snapshot.is_fresh(100));
        snapshot.version = 1;
        snapshot.mode = "invented".into();
        assert!(!snapshot.is_fresh(100));
        snapshot.mode = "running".into();
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("state.json");
        save_at(&file, &snapshot).unwrap();
        let decoded: Snapshot = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
        assert!(decoded.repos.is_empty());
        assert!(decoded.is_fresh(100));
        assert!(serde_json::from_slice::<Snapshot>(b"{}").is_err());
    }
    #[test]
    fn scheduler_evidence_distinguishes_admission_execution_cancel_and_retry() {
        let now = Instant::now();
        let path = PathBuf::from("fixture");
        let mut recovery = SyncRecovery::default();
        let stamp = recovery.reserve(&path);
        assert_eq!(recovery.observations(now)[&path].phase, Some(Phase::Queued));
        stamp.set(now).unwrap();
        assert_eq!(
            recovery.observations(now)[&path].phase,
            Some(Phase::Working)
        );
        recovery.expired(now, std::time::Duration::ZERO);
        assert_eq!(
            recovery.observations(now)[&path].phase,
            Some(Phase::Cancelling)
        );
        recovery.finish(&path, true, now);
        assert_eq!(
            recovery.observations(now)[&path].phase,
            Some(Phase::Retrying)
        );
        recovery.finish(&path, false, now);
        assert!(recovery.observations(now).is_empty());
    }
    #[test]
    fn scheduler_evidence_builder_keeps_confidence_and_gate_precedence() {
        let now = Instant::now();
        let age = now - std::time::Duration::from_secs(1000);
        let make_activity = |blocked: bool| RepoActivity {
            fingerprint: String::new(),
            changed_at: now,
            dirty_since: Some(age),
            ahead_since: None,
            ahead_count: 0,
            behind_since: None,
            mirror_consecutive_fails: HashMap::new(),
            failure_count: 0,
            remote_failures: HashMap::new(),
            ownership: None,
            ownership_at: None,
            blocked_since: blocked.then_some(age),
            unowned_since: None,
        };
        let eligible = PathBuf::from("eligible");
        let provisional = PathBuf::from("provisional");
        let blocked = PathBuf::from("blocked");
        let owned = PathBuf::from("owned");
        let activity = HashMap::from([
            (eligible.clone(), make_activity(false)),
            (provisional.clone(), make_activity(false)),
            (blocked.clone(), make_activity(true)),
        ]);
        let eligible_set = HashSet::from([eligible.clone()]);
        let probes = HashSet::from([provisional.clone()]);
        let maintenance = HashSet::from([PathBuf::from("provisioning")]);
        let retries = HashMap::from([
            (blocked.clone(), now + std::time::Duration::from_secs(300)),
            (owned.clone(), now + std::time::Duration::from_secs(30)),
        ]);
        let admitted = HashMap::from([(eligible.clone(), now - std::time::Duration::from_secs(5))]);
        let mut recovery = SyncRecovery::default();
        recovery.reserve(&owned).set(now).unwrap();
        let snapshot = build(
            Inputs {
                activity: &activity,
                eligible: &eligible_set,
                probes: &probes,
                maintenance: &maintenance,
                retries: &[&retries],
                recovery: &recovery,
                admitted: &admitted,
            },
            now,
            100,
        );
        assert_eq!(snapshot.repos[&eligible].dirty_secs, Some(1000));
        assert_eq!(snapshot.repos[&eligible].admitted_secs, Some(5));
        assert!(snapshot.repos[&eligible].eligible);
        assert!(!snapshot.repos[&provisional].eligible);
        assert_eq!(snapshot.repos[&provisional].phase, Some(Phase::Inspecting));
        assert_eq!(snapshot.repos[&blocked].phase, Some(Phase::Blocked));
        assert_eq!(snapshot.repos[&blocked].retry_secs, Some(300));
        assert_eq!(
            snapshot.repos[&owned].phase,
            Some(Phase::Working),
            "owner wins over an old cooldown"
        );
        assert!(
            recovery.observations(now).contains_key(&owned),
            "observation does not release ownership"
        );
        assert_eq!(
            snapshot.repos[&PathBuf::from("provisioning")].phase,
            Some(Phase::Queued)
        );
        assert_eq!(
            snapshot.repos[&PathBuf::from("provisioning")].execution_secs,
            None
        );
        let keys: Vec<_> = snapshot.repos.keys().cloned().collect();
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
    }

    #[test]
    fn retrying_a_long_blocked_repo_still_reports_blocked() {
        let now = Instant::now();
        let repo = PathBuf::from("long-blocked-retry");
        let phase_after = |blocked_secs: u64| {
            let activity = HashMap::from([(
                repo.clone(),
                RepoActivity {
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
                    blocked_since: Some(now - std::time::Duration::from_secs(blocked_secs)),
                    unowned_since: None,
                },
            )]);
            let mut recovery = SyncRecovery::default();
            recovery.reserve(&repo).set(now).unwrap();
            build(
                Inputs {
                    activity: &activity,
                    eligible: &HashSet::new(),
                    probes: &HashSet::new(),
                    maintenance: &HashSet::new(),
                    retries: &[],
                    recovery: &recovery,
                    admitted: &HashMap::new(),
                },
                now,
                100,
            )
            .repos[&repo]
                .phase
        };
        assert_eq!(phase_after(60), Some(Phase::Working));
        assert_eq!(phase_after(1800), Some(Phase::Blocked));
    }

    #[test]
    fn phase_stamps_report_real_execution_and_expire_when_abandoned() {
        let repo = PathBuf::from("stamped");
        let now = Instant::now();
        worker_phases()
            .lock()
            .unwrap()
            .insert(repo.clone(), WorkerStamp::default());
        worker_committing(&repo);
        let stamp_phase = |at: Instant| {
            let snapshot = build(
                Inputs {
                    activity: &HashMap::new(),
                    eligible: &HashSet::new(),
                    probes: &HashSet::new(),
                    maintenance: &HashSet::new(),
                    retries: &[],
                    recovery: &SyncRecovery::default(),
                    admitted: &HashMap::new(),
                },
                at,
                100,
            );
            snapshot.repos.get(&repo).cloned()
        };
        // A local commit pass is reported as committing, not as generic work.
        let row = stamp_phase(now).expect("stamp must appear");
        assert_eq!(row.phase, Some(Phase::Committing));
        assert_eq!(row.publication_phase, None);
        // Publication is a separate observation: local work stops, the upload
        // is what is executing, and it is timed from its own start.
        worker_not_committing(&repo);
        worker_publishing(&repo, true);
        let row = stamp_phase(now).expect("publication stamp must appear");
        assert_eq!(row.phase, Some(Phase::Pushing));
        assert_eq!(row.publication_phase, Some(Phase::Pushing));
        assert_eq!(row.publication_secs, Some(0));
        // Clearing publication must not leave a stale "pushing" claim behind.
        worker_publishing(&repo, false);
        let row = stamp_phase(now);
        assert!(
            row.is_none_or(
                |row| row.publication_phase.is_none() && row.phase != Some(Phase::Pushing)
            ),
            "cleared publication must not keep reporting a running push"
        );
        // A REAL long upload must keep reporting PUSHING: pre-push gates take
        // minutes, and dropping the stamp would make a blocked multi-minute
        // push render as QUEUED/STALLED instead of publishing.
        worker_publishing(&repo, true);
        let during_long_gate = now + std::time::Duration::from_secs(600);
        let row = stamp_phase(during_long_gate).expect("long upload stamp must persist");
        assert_eq!(row.publication_phase, Some(Phase::Pushing));
        assert!(
            row.publication_secs
                .is_some_and(|age| (595..=600).contains(&age)),
            "publication age must be reported for a long-running upload: {:?}",
            row.publication_secs
        );
        // Beyond the publication window the stamp IS abandoned (the upload has
        // its own deadline; this is the backstop for a leaked stamp).
        let abandoned = now + std::time::Duration::from_secs(4000);
        assert!(
            stamp_phase(abandoned).is_none_or(|row| row.publication_phase.is_none()),
            "a leaked publication stamp must not claim current execution forever"
        );
        // Local-work stamps still expire quickly: a stuck commit is real news.
        worker_publishing(&repo, false);
        worker_committing(&repo);
        let stale_local = now + std::time::Duration::from_secs(300);
        assert!(
            stamp_phase(stale_local).is_none_or(|row| row.phase.is_none()),
            "a stale local commit stamp must not claim current execution"
        );
        worker_phases().lock().unwrap().remove(&repo);
    }
}
