//! Monitor observations. No one-shot report, cache writes, filter execution,
//! network probes, or daemon control commands belong on this path.
use super::Options;
use crate::daemon::{
    self,
    push_history::Observation,
    scheduler_evidence::{self, Phase, RepoEvidence},
};
use anyhow::{ensure, Context, Result};
use futures::StreamExt;
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    process::Output,
    thread,
};
use tokio::sync::oneshot;

#[derive(Default)]
pub(super) struct Snapshot {
    pub rows: Vec<Row>,
    pub fleet: Fleet,
    pub sampled: u64,
    pub scheduler_at: Option<u64>,
    pub pause_requested: bool,
}

pub(super) const VIEW_FRESH_SECS: u64 = 30;

impl Snapshot {
    pub fn scheduler_current(&self, now: u64) -> bool {
        self.scheduler_at.is_some_and(|at| {
            now.checked_sub(at)
                .is_some_and(|age| age <= scheduler_evidence::FRESH_SECS)
        })
    }
}

#[derive(Default)]
pub(super) struct Fleet {
    pub mode: String,
    pub memory: Option<bool>,
    pub publishers: Option<(usize, usize)>,
    pub stuck: usize,
    pub inspected: usize,
    pub incomplete: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum State {
    Clean,
    Pending,
    Queued,
    Working,
    Publishing,
    Retrying,
    Blocked,
    Paused,
    Unknown,
}

impl State {
    pub fn label(self) -> &'static str {
        match self {
            Self::Clean => "CLEAN",
            Self::Pending => "PENDING",
            Self::Queued => "QUEUED",
            Self::Working => "WORKING",
            Self::Publishing => "PUBLISHING",
            Self::Retrying => "BACKOFF",
            Self::Blocked => "BLOCKED",
            Self::Paused => "PAUSED",
            Self::Unknown => "UNKNOWN",
        }
    }
}

pub(super) struct Row {
    pub path: PathBuf,
    pub git: Option<GitObservation>,
    pub state: State,
    pub phase: &'static str,
    pub age: Option<u64>,
    pub push: Option<Observation>,
    pub concern: Option<String>,
    pub warning: Option<String>,
}

impl Row {
    pub fn activity_at(&self, scheduler_current: bool) -> (State, &'static str, Option<u64>) {
        if !scheduler_current
            && matches!(
                self.state,
                State::Queued
                    | State::Working
                    | State::Publishing
                    | State::Retrying
                    | State::Paused
                    | State::Pending
                    | State::Blocked
            )
            && self.phase != "operator review"
        {
            (State::Unknown, "no fresh scheduler evidence", None)
        } else {
            (self.state, self.phase, self.age)
        }
    }
}

#[derive(Default)]
pub(super) struct GitObservation {
    pub branch: String,
    pub upstream: Option<String>,
    pub delta: Option<(usize, usize)>,
    /// Committable worktree modifications (excluded/oversized paths removed),
    /// matching the one-shot report's MODIFIED column.
    pub modified: usize,
    pub staged: usize,
    pub untracked: usize,
    /// Dirty entries the daemon will not commit by policy (or oversized
    /// worktree edits), matching the report's EXCLUDED column.
    pub excluded: usize,
    pub tip: Option<String>,
    pub committed_at: u64,
    pub author: String,
    pub subject: String,
    pub commits: [usize; 3],
    pub git_size_bytes: Option<u64>,
    /// True when submodule gitdirs exist but their bytes were not measured
    /// on this lightweight path (rendered as `own+?`, like the report).
    pub has_modules: bool,
    pub owner: Option<String>,
    pub push_legs: Vec<String>,
    pub push_forges: Vec<String>,
    pub nested: bool,
    pub private: Option<bool>,
}

impl GitObservation {
    pub fn is_aligned(&self) -> bool {
        self.delta == Some((0, 0)) && self.modified == 0 && self.staged == 0 && self.untracked == 0
    }

    pub fn has_local_work(&self) -> bool {
        self.modified > 0
            || self.staged > 0
            || self.untracked > 0
            || self.delta.is_some_and(|delta| delta != (0, 0))
    }
}

pub(super) fn name(path: &Path) -> &str {
    path.file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("(worktree)")
}

async fn git(repo: &Path, args: &[&str]) -> Result<Output> {
    git_with_index(repo, None, args).await
}

async fn git_with_index(repo: &Path, index: Option<&Path>, args: &[&str]) -> Result<Output> {
    let mut cmd = crate::policy::tokio_git_command();
    // The monitor must observe the discovered checkout, not an ambient
    // GIT_DIR/GIT_INDEX_FILE/alternate-object override inherited by the CLI.
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            cmd.env_remove(name);
        }
    }
    if let Some(index) = index {
        cmd.env("GIT_INDEX_FILE", index);
    }
    cmd.current_dir(repo)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_ALLOW_PROTOCOL", "")
        .env("GIT_TERMINAL_PROMPT", "0")
        .args([
            "--no-optional-locks",
            "--no-replace-objects",
            "-c",
            "core.fsmonitor=false",
            "-c",
            "core.splitIndex=false",
            "-c",
            "core.untrackedCache=false",
        ])
        .args(args);
    crate::git::run_command_captured_output(cmd.into_tokio(), 8, "monitor git probe", None).await
}

async fn list_paths(repo: &Path, index: &Path, args: &[&str]) -> Result<Vec<PathBuf>> {
    let output = git_with_index(repo, Some(index), args).await?;
    ensure!(
        output.status.success(),
        "{} failed ({})",
        args[0],
        output.status
    );
    ensure!(
        output.stdout.is_empty() || output.stdout.ends_with(&[0]),
        "incomplete path observation"
    );
    Ok(output
        .stdout
        .split(|&b| b == 0)
        .filter(|part| !part.is_empty())
        .map(|part| PathBuf::from(String::from_utf8_lossy(part).into_owned()))
        .collect())
}

fn parse_count_objects(stdout: &[u8]) -> Option<u64> {
    let mut loose = 0u64;
    let mut pack = 0u64;
    let mut garbage = 0u64;
    let mut saw_pack = false;
    for line in String::from_utf8_lossy(stdout).lines() {
        if let Some(rest) = line.strip_prefix("size:") {
            loose = rest.trim().parse().unwrap_or(0);
        } else if let Some(rest) = line.strip_prefix("size-pack:") {
            pack = rest.trim().parse().unwrap_or(0);
            saw_pack = true;
        } else if let Some(rest) = line.strip_prefix("size-garbage:") {
            garbage = rest.trim().parse().unwrap_or(0);
        }
    }
    saw_pack.then_some((loose + pack + garbage) * 1024)
}

async fn has_codeberg_tracking(repo: &Path, branch: &str) -> bool {
    let mut candidates = vec![branch];
    if branch != "main" {
        candidates.push("main");
    }
    for candidate in candidates {
        if !crate::git::is_safe_branch_name(candidate) {
            continue;
        }
        let reference = format!("refs/remotes/codeberg/{candidate}");
        if git(repo, &["rev-parse", "--verify", "-q", &reference])
            .await
            .is_ok_and(|out| out.status.success())
        {
            return true;
        }
    }
    false
}

async fn checkout_index(repo: &Path) -> Result<PathBuf> {
    let output = git(
        repo,
        &[
            "rev-parse",
            "--path-format=absolute",
            "--show-toplevel",
            "--git-path",
            "index",
        ],
    )
    .await?;
    ensure!(output.status.success(), "cannot resolve checkout root");
    let mut paths = std::str::from_utf8(&output.stdout)?.lines();
    let root = paths.next().context("missing checkout root")?;
    let index = Path::new(paths.next().context("missing index path")?);
    ensure!(
        paths.next().is_none()
            && index.is_absolute()
            && Path::new(root).canonicalize()? == repo.canonicalize()?,
        "Git resolved a different checkout"
    );
    Ok(index.to_owned())
}

// Git may freshen shared-index mtimes even with optional locks disabled.
// Validate an immutable private copy before passing it to Git; libgit2's
// standalone index reader refuses split/sparse mandatory extensions without
// visiting shared indexes. Never point an index-reading command at live state.
fn capture_index(path: &Path) -> Result<tempfile::TempDir> {
    const LIMIT: u64 = 32 * 1024 * 1024;
    let scratch = tempfile::Builder::new()
        .prefix("dracon-repos-index-")
        .tempdir_in(std::env::temp_dir().canonicalize()?)?;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = match options.open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(scratch),
        Err(error) => return Err(error.into()),
    };
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.len() <= LIMIT,
        "index is not a bounded regular file"
    );
    let mut data = Vec::new();
    file.take(LIMIT + 1).read_to_end(&mut data)?;
    ensure!(data.len() as u64 <= LIMIT, "index exceeds monitor budget");
    let copy = scratch.path().join("index");
    std::fs::File::create(&copy)?.write_all(&data)?;
    git2::Index::open(&copy).context("unsupported or unreadable index; worktree not probed")?;
    Ok(scratch)
}

// Cold index entries and timestamp-only edits appear in diff-files.
// Eliminate byte-identical regular files without filters or index writes.
// Keep uncertain paths in the count, including mode changes and conflicts.
fn matches_index(repo: &Path, rel: &Path, index: &git2::Index, budget: &mut u64) -> Option<bool> {
    let entry = index.get_path(rel, 0)?;
    if !matches!(entry.mode, 0o100644 | 0o100755) || rel.to_str()?.contains('�') {
        return None;
    }
    let path = repo.join(rel);
    let meta = path.symlink_metadata().ok()?;
    if !meta.is_file() || meta.len() > (*budget).min(4 * 1024 * 1024) {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o100 != entry.mode & 0o100 {
            return None;
        }
    }
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = options.open(path).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    *budget -= meta.len();
    let mut data = Vec::new();
    file.take(meta.len() + 1).read_to_end(&mut data).ok()?;
    Some(
        data.len() as u64 == meta.len()
            && git2::Oid::hash_object(git2::ObjectType::Blob, &data).ok()? == entry.id,
    )
}

async fn inspect(repo: &Path, policy: &crate::policy::SyncPolicy) -> Result<GitObservation> {
    let source_index = checkout_index(repo).await?;
    let scratch = capture_index(&source_index)?;
    let index = scratch.path().join("index");
    // diff-files without patches/rename detection relies on the index stat
    // cache. It deliberately does not refresh the index or run clean filters.
    // This may overcount stat-only churn, so the UI labels it accordingly.
    let modified_paths = list_paths(
        repo,
        &index,
        &[
            "diff-files",
            "--name-only",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "--ignore-submodules=all",
            "-z",
            "--",
        ],
    )
    .await?;
    let staged_paths = list_paths(
        repo,
        &index,
        &[
            "diff",
            "--cached",
            "--name-only",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "--ignore-submodules=dirty",
            "-z",
            "--",
        ],
    )
    .await?;
    let untracked_paths = list_paths(
        repo,
        &index,
        &["ls-files", "--others", "--exclude-standard", "-z"],
    )
    .await?;

    // Match the one-shot report's split: committable counts exclude
    // policy-excluded paths (and oversized worktree edits), while the
    // excluded paths are reported in their own column. Untracked follows
    // the report too: raw entries minus nested-repository entries.
    let repo_override = crate::policy::load_repo_override(repo);
    let auto_excludes = crate::policy::effective_auto_commit_excludes(policy, &repo_override);
    let mut excluded_paths = std::collections::HashSet::new();
    let mut modified = 0usize;
    let mut budget = 16 * 1024 * 1024;
    let comparison = (!modified_paths.is_empty())
        .then(|| git2::Index::open(&index))
        .transpose()?;
    for rel in &modified_paths {
        let full = repo.join(rel);
        if crate::exclude::matches_untracked_exclude(repo, &full, &auto_excludes) {
            excluded_paths.insert(rel.to_string_lossy().into_owned());
            continue;
        }
        let oversized = std::fs::metadata(&full).is_ok_and(|meta| {
            meta.is_file()
                && crate::exclude::exceeds_worktree_stage_limit(
                    repo,
                    &full,
                    meta.len(),
                    policy.max_stage_file_bytes,
                )
        });
        if oversized {
            excluded_paths.insert(rel.to_string_lossy().into_owned());
        } else if comparison
            .as_ref()
            .and_then(|idx| matches_index(repo, rel, idx, &mut budget))
            != Some(true)
        {
            modified += 1;
        }
    }
    drop(comparison);
    let mut staged = 0usize;
    for rel in &staged_paths {
        let full = repo.join(rel);
        if crate::exclude::matches_untracked_exclude(repo, &full, &auto_excludes) {
            excluded_paths.insert(rel.to_string_lossy().into_owned());
        } else {
            staged += 1;
        }
    }
    for rel in &untracked_paths {
        let full = repo.join(rel);
        if crate::exclude::matches_untracked_exclude(repo, &full, &auto_excludes)
            || crate::exclude::matches_untracked_exclude(
                repo,
                &full,
                &policy.untracked_exclude_patterns,
            )
        {
            excluded_paths.insert(rel.to_string_lossy().into_owned());
        }
    }
    let untracked_entries: Vec<String> = untracked_paths
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    let untracked =
        untracked_paths
            .len()
            .saturating_sub(crate::git::count_nested_repo_untracked_entries(
                repo,
                &untracked_entries,
            ));
    let excluded = excluded_paths.len();
    let branch = git(repo, &["symbolic-ref", "--quiet", "--short", "HEAD"]).await?;
    ensure!(
        branch.status.success() || branch.status.code() == Some(1),
        "cannot inspect branch"
    );
    let mut observed = GitObservation {
        branch: if branch.status.success() {
            String::from_utf8_lossy(&branch.stdout)
                .trim_end()
                .to_owned()
        } else {
            "(detached)".into()
        },
        modified,
        staged,
        untracked,
        excluded,
        nested: repo.join(".git").is_file(),
        private: crate::visibility::cached_repo_visibility_last_known(repo),
        has_modules: source_index
            .parent()
            .is_some_and(|gitdir| gitdir.join("modules").is_dir()),
        ..Default::default()
    };
    let tip = git(repo, &["rev-parse", "--verify", "--quiet", "HEAD"]).await?;
    if tip.status.code() == Some(1) && branch.status.success() {
        return Ok(observed);
    }
    ensure!(tip.status.success(), "cannot inspect HEAD");
    let tip = std::str::from_utf8(&tip.stdout)?.trim_end();
    ensure!(crate::git::is_valid_object_id(tip), "invalid HEAD identity");
    let commit = git(
        repo,
        &[
            "log",
            "-1",
            "--no-show-signature",
            "--format=%ct%x00%aN%x00%s",
            tip,
            "--",
        ],
    )
    .await?;
    ensure!(commit.status.success(), "cannot read HEAD commit");
    let text = String::from_utf8_lossy(&commit.stdout);
    let mut commit_fields = text.splitn(3, '\0');
    let stamp = commit_fields
        .next()
        .context("malformed commit observation")?;
    let author = commit_fields
        .next()
        .context("malformed commit observation")?;
    let subject = commit_fields
        .next()
        .context("malformed commit observation")?;
    observed.committed_at = stamp.parse()?;
    observed.author = author.trim().to_owned();
    observed.subject = subject.trim_end().to_owned();
    observed.tip = Some(tip.to_owned());
    let upstream = git(
        repo,
        &[
            "rev-parse",
            "--abbrev-ref",
            "--symbolic-full-name",
            "@{upstream}",
        ],
    )
    .await?;
    if upstream.status.success() {
        let out = git(
            repo,
            &["rev-list", "--left-right", "--count", "HEAD...@{upstream}"],
        )
        .await?;
        ensure!(out.status.success(), "cannot compare HEAD and upstream");
        let text = std::str::from_utf8(&out.stdout)?;
        let mut counts = text.split_whitespace();
        let ahead = counts.next().context("missing ahead count")?.parse()?;
        let behind = counts.next().context("missing behind count")?.parse()?;
        observed.delta = Some((ahead, behind));
        observed.upstream = Some(
            String::from_utf8_lossy(&upstream.stdout)
                .trim_end()
                .to_owned(),
        );
    }
    // Commit pulse (1h/6h/24h), Git size, and push targets: the same
    // fields the rich one-shot table shows, gathered through the same
    // checkout-bound, environment-stripped Git helper as the rest of
    // this observation. All run before the HEAD-moved guard below, so a
    // daemon commit landing mid-sample invalidates the whole row rather
    // than pairing fields from two different tips.
    let pulse = git(repo, &["log", "--format=%ct", "--after=1 day ago", "HEAD"]).await?;
    ensure!(pulse.status.success(), "cannot read commit pulse");
    {
        let now = crate::policy::timestamp_secs();
        let mut counts = [0usize; 3];
        for line in String::from_utf8_lossy(&pulse.stdout).lines() {
            let Ok(ts) = line.trim().parse::<u64>() else {
                continue;
            };
            counts[2] += 1;
            if ts >= now.saturating_sub(6 * 3600) {
                counts[1] += 1;
            }
            if ts >= now.saturating_sub(3600) {
                counts[0] += 1;
            }
        }
        observed.commits = counts;
    }
    let size = git(repo, &["count-objects", "-v"]).await?;
    if size.status.success() {
        observed.git_size_bytes = parse_count_objects(&size.stdout);
    }
    let origin = git(repo, &["remote", "get-url", "origin"]).await?;
    let origin_url = origin
        .status
        .success()
        .then(|| String::from_utf8_lossy(&origin.stdout).trim().to_owned());
    {
        let mut excluded_remotes =
            crate::report::effective_excluded_remotes(policy, &repo_override, repo);
        let has_codeberg = policy
            .remotes
            .iter()
            .any(|r| r.effective_auth_type() == crate::policy::AuthType::Codeberg);
        let tracking = has_codeberg && has_codeberg_tracking(repo, &observed.branch).await;
        if crate::git::multi_remote::codeberg_push_excluded_for_repo(
            &policy.remotes,
            repo_override.auto_create_on_codeberg,
            tracking,
            repo,
            policy.sync_visibility_interval_hours,
        ) && !excluded_remotes.iter().any(|e| e == "codeberg")
        {
            excluded_remotes.push("codeberg".to_string());
        }
        let filtered =
            crate::git::multi_remote::filter_remotes_by_exclude(&policy.remotes, &excluded_remotes);
        let targets = crate::git::multi_remote::effective_push_targets(
            origin_url.as_deref(),
            &filtered,
            name(repo),
        );
        observed.owner = origin_url
            .as_deref()
            .and_then(crate::visibility::parse_github_owner_repo)
            .or_else(|| {
                targets.kept.iter().find_map(|remote| {
                    crate::visibility::parse_github_owner_repo(&remote.resolve_push_url(name(repo)))
                })
            })
            .map(|(owner, _)| owner)
            .filter(|owner| {
                owner
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            });
        observed.push_legs = targets.legs();
        observed.push_forges = targets.forges();
    }
    // Do not pair the old commit with a new branch delta if the daemon just
    // advanced the ref during the sample.
    let after = git(repo, &["rev-parse", "--verify", "--quiet", "HEAD"]).await?;
    ensure!(
        after.status.success() && after.stdout == format!("{tip}\n").as_bytes(),
        "HEAD moved during inspection"
    );
    Ok(observed)
}

pub(super) fn activity(
    git: Option<&GitObservation>,
    evidence: Option<&RepoEvidence>,
    mode: &str,
    blocked: bool,
) -> (State, &'static str, Option<u64>) {
    use State::*;
    if blocked {
        return (Blocked, "operator review", None);
    }
    // Scheduler admission evidence can briefly contain fleet-wide queued
    // entries during a memory hold. A repository whose inspected Git state is
    // fully aligned has no work waiting for admission and must remain CLEAN.
    if git.is_some_and(GitObservation::is_aligned) {
        return (Clean, "aligned with local upstream ref", None);
    }
    if let Some(ev) = evidence {
        if ev.publication_phase == Some(Phase::Pushing) {
            return (Publishing, "publishing", ev.publication_secs);
        }
        match ev.phase {
            Some(Phase::Committing) => return (Working, "committing", ev.execution_secs),
            Some(Phase::Working) => return (Working, "working", ev.execution_secs),
            Some(Phase::Inspecting) => return (Working, "inspecting", ev.execution_secs),
            Some(Phase::Cancelling) => return (Working, "cancelling", ev.execution_secs),
            _ => {}
        }
        if let Some(age) = ev.pressure_wait_secs {
            return (Queued, "waiting for memory", Some(age));
        }
        if ev.publication_phase == Some(Phase::Queued) {
            if let Some(age) = ev.publication_secs.filter(|age| *age <= 600) {
                return (Queued, "publication admission", Some(age));
            }
            return (Pending, "publication queue evidence stale", None);
        }
        match ev.phase {
            Some(Phase::Queued) => {
                if let Some(age) = ev.admitted_secs.filter(|age| *age <= 600) {
                    return (Queued, "dispatch admission", Some(age));
                }
                return (Pending, "dispatch queue evidence stale", None);
            }
            Some(Phase::Retrying) => return (Retrying, "retry backoff", None),
            Some(Phase::Blocked) => return (Blocked, "scheduler blocked", None),
            _ => {}
        }
    }
    let Some(g) = git else {
        return (Unknown, "inspection incomplete", None);
    };
    if g.is_aligned() {
        return (Clean, "aligned with local upstream ref", None);
    }
    if mode == "paused" {
        return (Paused, "daemon paused", None);
    }
    if mode != "running" {
        return (Unknown, "no fresh running evidence", None);
    }
    if g.tip.is_none() {
        return (Pending, "awaiting first commit", None);
    }
    if g.delta.is_none() {
        return (Pending, "no upstream comparison", None);
    }
    (Pending, "awaiting observation", None)
}

pub(super) struct Job<T> {
    cancel: Option<oneshot::Sender<()>>,
    pub result: oneshot::Receiver<Result<T>>,
    pub started: std::time::Instant,
}

impl<T: Send + 'static> Job<T> {
    pub fn start<F, Fut>(work: F) -> Result<Self>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let (sender, result) = oneshot::channel();
        let (cancel, mut cancelled) = oneshot::channel();
        thread::Builder::new()
            .name("dracon-sync-repos-observer".into())
            .spawn(move || {
                let result = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime.block_on(async {
                        tokio::select! { biased;
                            _ = &mut cancelled => None,
                            value = async { work().await } => Some(value),
                        }
                    }),
                    Err(error) => Some(Err(error.into())),
                };
                if let Some(result) = result {
                    let _ = sender.send(result);
                }
            })
            .context("start repository observer")?;
        Ok(Self {
            cancel: Some(cancel),
            result,
            started: std::time::Instant::now(),
        })
    }

    // Keep ownership of the slot even if a filesystem call cannot be interrupted.
    pub fn expire(&mut self, budget: std::time::Duration) -> bool {
        self.started.elapsed() >= budget && self.cancel.take().is_some()
    }

    pub async fn stop(&mut self) {
        // Dropping the sender cancels owned Git futures. A stalled filesystem
        // is not joinable; restore the terminal first and bound this grace.
        self.cancel.take();
        let _ = tokio::time::timeout(std::time::Duration::from_millis(250), &mut self.result).await;
    }
}

fn discover(opts: &Options) -> Result<(Vec<PathBuf>, u64)> {
    let policy = crate::policy::SyncPolicy::load(&opts.policy)?;
    let roots = policy.watch_root_paths();
    let excludes = crate::exclude::excluded_dir_names_set(&policy);
    let spool_floor = policy.epoch_spool_max_age_secs;
    let repos = crate::git::discover_git_repos(
        &roots,
        &excludes,
        &policy.exclude_repos,
        Some(&policy.system_repo),
    );
    Ok((repos, spool_floor))
}

#[derive(Default)]
pub(super) struct Inventory {
    pub total: (usize, u64),
    pub by_repo: std::collections::HashMap<PathBuf, (usize, u64)>,
}

pub(super) async fn inventory(opts: Options) -> Result<Inventory> {
    let (repos, floor) = discover(&opts)?;
    let mut inventory = Inventory::default();
    let mut seen = std::collections::HashMap::new();
    for repo in repos {
        let gitdir =
            crate::git::path_gitdir(&repo).context("cannot resolve watched Git directory")?;
        let stat = match seen.entry(gitdir) {
            std::collections::hash_map::Entry::Occupied(e) => *e.get(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let (dirs, bytes) = crate::git::monitor_spool_inventory(e.key(), floor)?;
                inventory.total.0 = inventory.total.0.saturating_add(dirs);
                inventory.total.1 = inventory.total.1.saturating_add(bytes);
                *e.insert((dirs, bytes))
            }
        };
        inventory.by_repo.insert(repo, stat);
        tokio::task::yield_now().await;
    }
    Ok(inventory)
}

pub(super) fn sort_rows(rows: &mut [Row], sort: &str) {
    rows.sort_by(|a, b| {
        let order = match sort {
            "name" => name(&a.path).cmp(name(&b.path)),
            "ahead" => b
                .git
                .as_ref()
                .and_then(|g| g.delta)
                .map(|p| p.0)
                .cmp(&a.git.as_ref().and_then(|g| g.delta).map(|p| p.0)),
            "behind" => b
                .git
                .as_ref()
                .and_then(|g| g.delta)
                .map(|p| p.1)
                .cmp(&a.git.as_ref().and_then(|g| g.delta).map(|p| p.1)),
            "modified" => b
                .git
                .as_ref()
                .map(|g| g.modified)
                .cmp(&a.git.as_ref().map(|g| g.modified)),
            // Default (also the CLI's `updated`): newest HEAD commit first,
            // the same order the one-shot report uses. The table's Updated
            // column shows this commit's age, so the rows read in the same
            // direction as the ages they display.
            _ => b
                .git
                .as_ref()
                .map(|g| g.committed_at)
                .cmp(&a.git.as_ref().map(|g| g.committed_at)),
        };
        order.then_with(|| a.path.cmp(&b.path))
    });
}

pub(super) async fn collect(opts: Options) -> Result<Snapshot> {
    let (repos, _) = discover(&opts)?;
    let policy = crate::policy::SyncPolicy::load(&opts.policy)?;
    let total = repos.len();
    let rows = async {
        let selected: Vec<_> = repos
            .iter()
            .filter(|p| opts.repo.as_deref().is_none_or(|want| name(p) == want))
            .filter(|p| {
                opts.filter
                    .as_ref()
                    .is_none_or(|s| p.to_string_lossy().to_lowercase().contains(s))
            })
            .collect();
        if let Some(repo) = &opts.repo {
            ensure!(!selected.is_empty(), "no watched repository matches {repo}");
            ensure!(
                selected.len() == 1,
                "ambiguous repository {repo}: {}",
                selected
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        Ok::<_, anyhow::Error>(
            futures::stream::iter(selected.into_iter().map(|path| {
                let policy = policy.clone();
                async move {
                    let result = tokio::time::timeout(
                        std::time::Duration::from_secs(12),
                        inspect(path, &policy),
                    )
                    .await
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("repository observation timed out")));
                    (path.clone(), result)
                }
            }))
            .buffer_unordered(4)
            .collect::<Vec<_>>()
            .await,
        )
    };
    let rows = rows.await?;
    let pause_requested = crate::policy::freeze_state_readonly(&opts.policy).is_some();
    let now = crate::policy::timestamp_secs();
    let scheduler = scheduler_evidence::load().filter(|s| s.is_fresh(now));
    let mode = scheduler
        .as_ref()
        .map(|s| s.mode.clone())
        .unwrap_or_else(|| "unobserved".into());
    let stuck = daemon::load_stuck_push_repos();
    let mut fleet = Fleet {
        mode,
        stuck: stuck.len(),
        inspected: total,
        ..Default::default()
    };
    let running = scheduler.as_ref().filter(|s| s.mode == "running");
    if let Some(s) = running {
        fleet.memory = s.memory_admission_held;
        let count = |phase| {
            s.repos
                .values()
                .filter(|r| r.publication_phase == Some(phase))
                .count()
        };
        fleet.publishers = Some((count(Phase::Pushing), count(Phase::Queued)));
    }
    let mut result = Vec::new();
    for (path, observation) in rows {
        let (git, warning) = match observation {
            Ok(g) => (Some(g), None),
            Err(error) => {
                fleet.incomplete += 1;
                (None, Some(error.to_string()))
            }
        };
        let push = daemon::push_history::load(&path);
        let failure = stuck.get(&path).filter(|failure| {
            daemon::current_publication_failure(
                failure,
                git.as_ref().and_then(|g| g.tip.as_deref()),
            )
        });
        let first = git
            .as_ref()
            .filter(|g| g.tip.is_none())
            .and_then(|g| crate::bucket_guard::first_commit::pending(&path, &g.branch, now));
        let blocker = first.map(|f| f.hint());
        let concern = blocker
            .clone()
            .or_else(|| {
                failure.map(|f| {
                    format!(
                        "Current-tip publication failure: {}",
                        crate::ownership::redact_url_credentials(&f.last_error)
                    )
                })
            })
            .or_else(|| {
                git.as_ref()
                    .and_then(|g| g.delta)
                    .filter(|&(a, b)| a > 0 && b > 0)
                    .map(|_| "Local and upstream histories diverged".into())
            })
            .or_else(|| {
                crate::bucket_guard::pending_demotion(&path)
                    .ok()
                    .flatten()
                    .map(|d| d.summary())
            });
        let ev = running.and_then(|s| s.repos.get(&path));
        let (state, phase, age) = activity(git.as_ref(), ev, &fleet.mode, blocker.is_some());
        result.push(Row {
            path,
            git,
            state,
            phase,
            age,
            push,
            concern,
            warning,
        });
    }
    sort_rows(&mut result, &opts.sort);
    Ok(Snapshot {
        rows: result,
        fleet,
        sampled: now,
        scheduler_at: scheduler.map(|s| s.written_at),
        pause_requested,
    })
}

#[test]
fn cold_index_comparison_keeps_real_edits() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = git2::Repository::init(tmp.path()).unwrap();
    let path = Path::new("file");
    let full = tmp.path().join(path);
    std::fs::write(&full, "old").unwrap();
    let mut index = repo.index().unwrap();
    index.add_path(path).unwrap();
    let mut budget = 6;
    assert_eq!(
        matches_index(tmp.path(), path, &index, &mut budget),
        Some(true)
    );
    std::fs::write(&full, "new").unwrap();
    assert_eq!(
        matches_index(tmp.path(), path, &index, &mut budget),
        Some(false)
    );
    assert_eq!(matches_index(tmp.path(), path, &index, &mut budget), None);
}
