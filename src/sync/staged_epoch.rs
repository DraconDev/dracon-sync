//! Immutable commit epochs. Neither refusal nor publication installs an index.
use super::*;
use crate::git::staged_intent::{CapturedHead, StagedIntentSnapshot};
use anyhow::ensure;
use tokio::time::Instant;
#[cfg(unix)]
#[path = "unmerged_epoch.rs"]
mod unmerged;

/// Bounded wall clock for the duplication proof on the release path. Verifying a
/// multi-gigabyte pack means reading its index and hashing members, so this is
/// generous but finite; a timeout preserves the spool rather than guessing.
const SPOOL_RELEASE_TIMEOUT_SECS: u64 = 180;

pub(super) async fn reconcile_unmerged(
    repo: &Path,
    enabled: bool,
    deadline: Instant,
) -> Result<Option<(Epoch, usize)>> {
    #[cfg(unix)]
    {
        unmerged::reconcile(repo, enabled, deadline).await
    }
    #[cfg(not(unix))]
    {
        let _ = (repo, enabled, deadline);
        anyhow::bail!("descriptor-bound unmerged reconciliation unsupported; index retained")
    }
}

#[derive(Debug)]
enum EpochConflict {
    LockBusy,
    LockReplaced,
    ReferenceChanged,
    IndexChanged,
    DeletionPathReturned(PathBuf),
}

impl std::fmt::Display for EpochConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::LockBusy => "epoch index lock held by another operation",
            Self::LockReplaced => "epoch index lock was replaced; retained foreign lock",
            Self::ReferenceChanged => "epoch branch changed",
            Self::IndexChanged => {
                "epoch index or parent changed; actual staged/worktree data retained"
            }
            Self::DeletionPathReturned(path) => {
                return write!(
                    f,
                    "bulk deletion path no longer provably absent: {}",
                    path.display()
                )
            }
        })
    }
}
impl std::error::Error for EpochConflict {}

pub(super) fn provably_absent(repo: &Path, path: &Path) -> bool {
    std::fs::symlink_metadata(repo.join(path))
        .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
}

pub(super) fn is_conflict(error: &anyhow::Error) -> bool {
    error.is::<EpochConflict>()
}

fn acquire_epoch_lock(path: PathBuf) -> Result<crate::git::IndexLock> {
    match crate::git::IndexLock::try_acquire_path(path) {
        Ok(lock) => Ok(lock),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Err(anyhow::Error::new(EpochConflict::LockBusy))
        }
        Err(error) => Err(error).context("cannot acquire epoch index lock"),
    }
}

pub(super) struct Epoch {
    snapshot: StagedIntentSnapshot,
    reference: Option<String>,
    deadline: Instant,
    // Keep the independent pack after installation: a later actual-index
    // replacement must not make the proven candidate collectible by prune.
    retained: Option<PathBuf>,
    // Diagnostic path holder only: it is not a cross-process lease and
    // dropping it never authorizes deletion. Unsettled recovery remains
    // retained until its exact contents can be proven safe to remove.
    spool_lease: crate::git::SpoolLease,
    // Verified artifact de-index authorization: raw path -> captured HEAD object
    // id. Re-proved against HEAD in the commit transaction; never a general
    // exclusion waiver, and empty for every captured (user) entry epoch.
    deletions: std::collections::BTreeMap<Vec<u8>, String>,
    // Deferred canonical ignore rules for this ordinary cycle. Written only
    // after a successful publication so staging never sees its own new rules.
    ignore_patterns: Vec<String>,
}

pub(super) async fn git(
    repo: &Path,
    args: &[&str],
    input: Option<&[u8]>,
) -> Result<std::process::Output> {
    if args.first() == Some(&"pack-objects") {
        if let Some(spool) = args.last().and_then(|prefix| Path::new(prefix).parent()) {
            if let Some(output) = crate::git::run_spool_git(repo, spool, args, input, None).await? {
                ensure!(
                    output.status.success(),
                    "scoped retention refused: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                return Ok(output);
            }
        }
    }
    let mut command = crate::policy::tokio_git_command();
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    command
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .args(["--no-optional-locks", "-c", "core.fsmonitor=false"])
        .args(args)
        .current_dir(repo);
    let output =
        crate::git::run_command_captured_output(command.into_tokio(), 3600, "staged epoch", input)
            .await?;
    ensure!(
        output.status.success(),
        "staged epoch Git {:?} refused: {}",
        args.first(),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output)
}

async fn reference(repo: &Path) -> Result<Option<String>> {
    // --quiet's sole expected non-success denotes detached HEAD.
    let child = crate::git::spawn_git_command_cancellable_stdin(
        repo,
        &["symbolic-ref", "--quiet", "HEAD"],
        "epoch reference",
    )?;
    let (status, out, err) =
        crate::git::run_git_captured_output(child, repo, "epoch reference").await?;
    if status.code() == Some(1) {
        return Ok(None);
    }
    ensure!(
        status.success(),
        "cannot resolve epoch reference: {}",
        String::from_utf8_lossy(&err)
    );
    let name = std::str::from_utf8(&out)?
        .strip_suffix('\n')
        .context("unterminated ref")?;
    ensure!(
        name.starts_with("refs/heads/") && !name.bytes().any(|b| b.is_ascii_whitespace()),
        "invalid epoch reference"
    );
    Ok(Some(name.to_owned()))
}

impl Epoch {
    pub(super) async fn capture(repo: &Path, timeout_secs: u64) -> Result<Self> {
        let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));
        tokio::time::timeout_at(deadline, async {
            let reference = reference(repo).await?;
            let snapshot = StagedIntentSnapshot::capture(repo, deadline).await?;
            ensure!(
                reference == self::reference(repo).await?,
                "branch changed during capture"
            );
            Ok(Self {
                snapshot,
                reference,
                deadline,
                retained: None,
                spool_lease: crate::git::SpoolLease::new(None),
                deletions: std::collections::BTreeMap::new(),
                ignore_patterns: Vec::new(),
            })
        })
        .await
        .context("epoch capture deadline expired")?
    }

    /// Reconciliation precedes ordinary capture, but its complete raw-index
    /// observation and private candidate are themselves the entry provenance.
    pub(super) async fn capture_entry(
        repo: &Path,
        timeout_secs: u64,
        auto_resolve: bool,
    ) -> Result<Self> {
        let deadline = Instant::now() + Duration::from_secs(timeout_secs.max(1));
        tokio::time::timeout_at(deadline, async {
            match Self::capture(repo, timeout_secs).await {
                Ok(mut epoch) => {
                    epoch.deadline = deadline;
                    #[cfg(target_os = "linux")]
                    {
                        epoch.deletions =
                            super::hygiene::recover(repo, &epoch.snapshot, deadline).await?;
                    }
                    Ok(epoch)
                }
                Err(original) if auto_resolve => {
                    if let Some((epoch, _)) = reconcile_unmerged(repo, true, deadline).await? {
                        Ok(epoch)
                    } else {
                        Err(original)
                            .context("unmerged/uncertain entry retained; no verified resolution")
                    }
                }
                Err(error) => Err(error),
            }
        })
        .await
        .context("entry capture/reconciliation absolute deadline expired")?
    }

    /// Deferred canonical ignore rules for this ordinary cycle. Read BEFORE
    /// `commit` consumes the epoch; the caller applies them only after the
    /// commit landed so the new rules can never block their own staging.
    pub(super) fn deferred_ignore(&self) -> Option<(Vec<String>, Instant)> {
        (!self.ignore_patterns.is_empty()).then(|| (self.ignore_patterns.clone(), self.deadline))
    }

    pub(super) fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(super) fn has_intent(&self) -> bool {
        !self.snapshot.changed.is_empty()
    }

    pub(super) fn deletion_only(&self) -> bool {
        self.has_intent() && self.snapshot.changed.values().all(Option::is_none)
    }

    pub(super) fn is_gitlink(&self, path: &Path) -> bool {
        self.snapshot
            .entries
            .get(path.as_os_str().as_encoded_bytes())
            .is_some_and(|entry| entry.mode == 0o160000)
    }

    pub(super) fn can_bulk_delete(&self, entry: &dracon_git::types::DiffFile) -> bool {
        entry.status == dracon_git::types::FileStatus::Deleted
            && self
                .snapshot
                .entries
                .get(entry.path.as_os_str().as_encoded_bytes())
                .is_some_and(|entry| matches!(entry.mode, 0o100644 | 0o100755 | 0o120000))
    }

    /// Git reports a tracked file as deleted when a directory now occupies its
    /// path. The entry is gone, but the path is not absent, so it needs an
    /// index-only removal instead of `git add` or the bulk absence proof.
    pub(super) fn replaced_by_directory(&self, repo: &Path, path: &str) -> bool {
        self.snapshot
            .entries
            .get(path.as_bytes())
            .is_some_and(|entry| matches!(entry.mode, 0o100644 | 0o100755 | 0o120000))
            && std::fs::symlink_metadata(repo.join(path)).is_ok_and(|meta| meta.is_dir())
    }

    pub(super) async fn follows_bulk_deletion(&self, repo: &Path) -> Result<bool> {
        let CapturedHead::Commit(oid) = &self.snapshot.head else {
            return Ok(false);
        };
        // Classify the exact previous tree delta, not its message (hooks may
        // rewrite the subject). No mutable in-memory cursor can be lost on restart.
        let output = git(
            repo,
            &[
                "--no-replace-objects",
                "diff-tree",
                "--no-commit-id",
                "--name-status",
                "--no-renames",
                "-r",
                "-z",
                oid,
            ],
            None,
        )
        .await?;
        let Some(records) = output.stdout.strip_suffix(&[0]) else {
            return Ok(false);
        };
        let mut records = records.split(|byte| *byte == 0);
        let mut count = 0;
        while let Some(kind) = records.next() {
            if kind != b"D" || records.next().is_none_or(|path| path.is_empty()) {
                return Ok(false);
            }
            count += 1;
        }
        Ok(count >= super::BULK_DELETE_MIN)
    }

    /// Empty candidates still owe a truthful read-only follow-up. A foreign
    /// index/ref update is pending work, not permission to acquire/reset it.
    pub(super) async fn index_changed(&self, repo: &Path) -> Result<bool> {
        tokio::time::timeout_at(self.deadline, async {
            Ok(
                self.snapshot != StagedIntentSnapshot::capture(repo, self.deadline).await?
                    || self.reference != reference(repo).await?,
            )
        })
        .await
        .context("empty epoch follow-up deadline expired")?
    }

    /// Publication and an empty candidate are not metadata-recovery waivers.
    /// Every removal uses the same family-settlement and durable-recovery gate.
    pub(super) async fn release_spool(&mut self, repo: &Path) {
        self.release_spool_if_lossless(repo).await;
    }

    pub(super) fn entries(&self) -> Result<Vec<dracon_git::types::DiffFile>> {
        use dracon_git::types::{DiffFile, FileStatus};
        self.snapshot
            .changed
            .iter()
            .map(|(path, value)| {
                #[cfg(unix)]
                let path = {
                    use std::os::unix::ffi::OsStringExt;
                    PathBuf::from(std::ffi::OsString::from_vec(path.clone()))
                };
                #[cfg(not(unix))]
                let path = PathBuf::from(std::str::from_utf8(path)?);
                Ok(DiffFile::new(
                    path,
                    if value.is_some() {
                        FileStatus::Modified
                    } else {
                        FileStatus::Deleted
                    },
                ))
            })
            .collect()
    }

    async fn unchanged(&self, repo: &Path, lock: &crate::git::IndexLock) -> Result<()> {
        ensure!(lock.is_owned(), EpochConflict::LockReplaced);
        ensure!(
            self.reference == reference(repo).await?,
            EpochConflict::ReferenceChanged
        );
        if self.snapshot != StagedIntentSnapshot::capture(repo, self.deadline).await? {
            // Include the retained candidate path in the conflict diagnosis.
            let retained = self.spool_lease.named().or(self.retained.as_deref());
            return Err(anyhow::Error::new(EpochConflict::IndexChanged))
                .with_context(|| format!("candidate backup: {retained:?}"));
        }
        Ok(())
    }

    async fn eligible(
        &self,
        repo: &Path,
        policy: &SyncPolicy,
        excluded: &BTreeSet<String>,
    ) -> Result<()> {
        // `max_stage_batch_files` bounds what the DAEMON stages on its own
        // initiative, so a single auto-commit stays reviewable (operator
        // decision 2026-06-20, lowered 100000 -> 100).
        //
        // It must NOT bound a staged set the USER or an agent already built,
        // because that staging is one atomic intent: the epoch commits the
        // whole index or none of it (`materialize_tree` writes every captured
        // entry), so refusing on count is not "defer to the next cycle" — it
        // is a PERMANENT deferral. Nothing the daemon does can make an existing
        // 127-entry index shrink. Measured 2026-10-28: junk-runner had 127
        // staged files, all small (8.24 MiB total, largest 3.6 MiB, far below
        // `max_stage_file_bytes`), and the daemon failed the same commit every
        // few minutes for days with "captured staged intent exceeds strict
        // batch limit" while its journal reported Dispatch Starved for 99252s.
        //
        // Captured intent has its own resource ceiling. A pure deletion can
        // use a larger default since it introduces no payload; this must also
        // work when recovering an installed index after a refusal or restart.
        // Explicit captured limits and every per-file/tree guard still apply.
        let limit = if self.deletion_only() {
            policy.captured_deletion_limit()
        } else {
            policy.captured_stage_limit()
        };
        ensure!(
            self.snapshot.changed.len() <= limit,
            "captured staged intent exceeds strict batch limit"
        );
        let rejected = self.ineligible_paths(repo, policy, excluded).await?;
        if let Some(path) = rejected.first() {
            anyhow::bail!(
                "captured staged path is excluded or oversized: {}",
                path_from_git_bytes(path)?.display()
            );
        }
        Ok(())
    }

    // Inspection errors are never eligibility decisions. Only policy/size
    // rejection may prune an OWNED ordinary candidate; captured user staging
    // still goes through eligible() and is refused intact. The ONE exception is
    // a verified artifact de-index recorded by this epoch's own plan: the path
    // is absent from the candidate and its captured HEAD identity is retained.
    async fn ineligible_paths(
        &self,
        repo: &Path,
        policy: &SyncPolicy,
        excluded: &BTreeSet<String>,
    ) -> Result<Vec<Vec<u8>>> {
        let overrides = load_repo_override(repo);
        let excludes = crate::policy::effective_auto_commit_excludes(policy, &overrides);
        // Query captured object IDs, not worktree sizes or path-resolved live blobs.
        let mut input = Vec::new();
        let mut paths = Vec::new();
        for (path, entry) in &self.snapshot.changed {
            if let Some(entry) = entry {
                if entry.mode != 0o160000 {
                    input.extend_from_slice(entry.oid.as_bytes());
                    input.push(b'\n');
                    paths.push(path);
                }
            }
        }
        ensure!(
            input.len() <= 16 * 1024 * 1024,
            "cached size input budget exceeded"
        );
        let sizes = if paths.is_empty() {
            Vec::new()
        } else {
            git(
                repo,
                &[
                    "cat-file",
                    "--batch-check=%(objectname) %(objecttype) %(objectsize)",
                ],
                Some(&input),
            )
            .await?
            .stdout
        };
        let mut records = sizes.split(|b| *b == b'\n').filter(|v| !v.is_empty());
        let mut measured = HashMap::new();
        for path in paths {
            let fields: Vec<_> =
                std::str::from_utf8(records.next().context("missing cached size")?)?
                    .split(' ')
                    .collect();
            let entry = self.snapshot.changed[path].as_ref().unwrap();
            ensure!(
                fields.len() == 3 && fields[0] == entry.oid && fields[1] == "blob",
                "unmeasurable captured blob"
            );
            measured.insert(path, fields[2].parse::<u64>()?);
        }
        ensure!(records.next().is_none(), "extra cached size records");
        let reviewed_lfs = crate::exclude::reviewed_lfs_payloads(repo).unwrap_or_default();
        let mut rejected = Vec::new();
        for ((raw, entry), path) in self.snapshot.changed.iter().zip(self.entries()?) {
            let size = measured.get(raw).copied().unwrap_or(0);
            if entry.is_none() && self.deletions.contains_key(raw) {
                // Only the directory exclusion can be waived. Explicit repo
                // opt-outs and file-pattern exclusions remain binding, including
                // after hooks. A captured user epoch never has this authority.
                let cleanup = overrides
                    .build_artifact_cleanup
                    .unwrap_or(policy.build_artifact_cleanup);
                if !cleanup
                    || !crate::exclude::should_stage_entry_with_blob_size(
                        repo,
                        &path,
                        size,
                        &BTreeSet::new(),
                        &policy.exclude_file_patterns,
                        policy.max_stage_file_bytes,
                        &excludes,
                    )
                {
                    rejected.push(raw.clone());
                }
                continue;
            }
            if !(crate::exclude::should_stage_entry_with_blob_size(
                repo,
                &path,
                size,
                excluded,
                &policy.exclude_file_patterns,
                policy.max_stage_file_bytes,
                &excludes,
            )) {
                rejected.push(raw.clone());
                continue;
            }
            if let (Some(entry), Some(expected)) = (entry, reviewed_lfs.get(&path.path)) {
                // Only the reviewed payload may cross the worktree size gate.
                // Read the captured blob after its size is bounded, even if an
                // attribute or filter changed between inspection and staging.
                let approved = if size <= 1024 && matches!(entry.mode, 0o100644 | 0o100755) {
                    let blob = git(repo, &["cat-file", "blob", &entry.oid], None).await?;
                    dracon_sync::storage_core::reference::Pointer::parse(&blob.stdout)
                        .is_ok_and(|pointer| pointer.payload() == expected)
                } else {
                    false
                };
                if !approved {
                    rejected.push(raw.clone());
                    continue;
                }
            }
            // Preserve the existing untracked opt-outs, without interpreting a
            // worktree rewrite as the content of an already-staged blob.
            if matches!(self.snapshot.head, CapturedHead::Unborn { .. })
                && entry.is_some()
                && crate::exclude::matches_untracked_exclude(
                    repo,
                    &path.path,
                    &policy.untracked_exclude_patterns,
                )
            {
                rejected.push(raw.clone());
            }
        }
        Ok(rejected)
    }

    async fn check_bucket_guard(
        &self,
        repo: &Path,
        tree: &str,
        timeout_secs: u64,
    ) -> Result<Option<crate::bucket_guard::GuardDemotion>> {
        let verdict = crate::bucket_guard::check_staged_forward_only(
            repo,
            timeout_secs,
            std::env::var("DRACON_BUCKET_GUARD").ok().as_deref(),
        )
        .await;
        if let CapturedHead::Unborn { symbolic_ref } = &self.snapshot.head {
            crate::bucket_guard::first_commit::observe_unborn(repo, symbolic_ref, tree, &verdict);
        }
        verdict
    }

    /// Returns true when index/worktree follow-up remains. One absolute deadline
    /// owns every child, hook, guard, signing operation and ref transaction.
    pub(super) async fn commit(
        mut self,
        repo: &Path,
        message: &str,
        policy: &SyncPolicy,
        excluded: &BTreeSet<String>,
        prepared: Option<&crate::bucket_assets::Prepared>,
    ) -> Result<bool> {
        let deadline = self.deadline;
        let mut published = false;
        let result = tokio::time::timeout_at(deadline, async {
            ensure!(
                policy.auto_commit && self.has_intent(),
                "no authorized staged commit intent"
            );
            ensure!(
                commit_allowed_by_ownership(repo, policy),
                "epoch ownership guard refused"
            );
            crate::ownership::ensure_commit_identity(repo).await?;
            let index = git(
                repo,
                &["rev-parse", "--path-format=absolute", "--git-path", "index"],
                None,
            )
            .await?;
            let index = PathBuf::from(std::str::from_utf8(&index.stdout)?.trim_end_matches('\n'));
            ensure!(index.is_absolute(), "index identity is not absolute");
            let lock = acquire_epoch_lock(index.with_extension("lock"))?;
            self.unchanged(repo, &lock).await?;
            self.eligible(repo, policy, excluded).await?;
            super::hygiene::verify_deletions(repo, excluded, &self.deletions, deadline).await?;
            let tree = self.snapshot.materialize_tree(repo, deadline).await?;
            let private = if prepared.is_none() {
                prepare_private(repo, policy).await?
            } else {
                None
            };
            let prepared = prepared.or(private.as_ref());
            let guards = async {
                if let Some(prepared) = prepared {
                    prepared
                        .verify_staged(repo, policy.stage_op_timeout_secs)
                        .await?;
                }
                self.check_bucket_guard(repo, &tree, policy.stage_op_timeout_secs)
                    .await
            };
            // A demoted forward-only refusal is an ADMITTED refusal, not a
            // clean pass: keep it so publication records it instead of
            // reporting this round as healthy. `None` is a genuinely clean
            // guard verdict.
            let demotion = guards.await?;
            self.unchanged(repo, &lock).await?;
            // Original hook order/arguments/editor semantics; hook edits are
            // read back, refusals propagate, and no hook runs twice.
            let required_binding =
                verify_storage(repo, &tree, policy.stage_op_timeout_secs, false).await?;
            let approved =
                run_sealed_commit_hooks(repo, message, policy.stage_op_timeout_secs).await?;
            self.unchanged(repo, &lock).await?;
            if let Some(prepared) = prepared {
                prepared
                    .verify_staged(repo, policy.stage_op_timeout_secs)
                    .await?;
            }
            self.check_bucket_guard(repo, &tree, policy.stage_op_timeout_secs)
                .await?;
            verify_storage(repo, &tree, policy.stage_op_timeout_secs, required_binding).await?;
            self.eligible(repo, policy, excluded).await?;
            self.unchanged(repo, &lock).await?;
            ensure!(
                commit_allowed_by_ownership(repo, policy),
                "epoch ownership changed"
            );
            let mut args = vec!["commit-tree", tree.as_str()];
            let parent = match &self.snapshot.head {
                CapturedHead::Commit(parent) => Some(parent.as_str()),
                _ => None,
            };
            if let Some(parent) = parent {
                args.extend(["-p", parent]);
            }
            // commit-tree doesn't honor commit.gpgSign by itself.
            let mut config = crate::policy::tokio_git_command();
            config
                .args(["config", "--bool", "--get", "commit.gpgSign"])
                .current_dir(repo);
            let signing = crate::git::run_command_captured_output(
                config.into_tokio(),
                policy.stage_op_timeout_secs,
                "epoch signing config",
                None,
            )
            .await?;
            if signing.status.success() {
                ensure!(
                    matches!(signing.stdout.as_slice(), b"true\n" | b"false\n"),
                    "invalid signing policy"
                );
                if signing.stdout == b"true\n" {
                    args.push("-S");
                }
            } else {
                ensure!(
                    signing.status.code() == Some(1),
                    "cannot read signing policy"
                );
            }
            let message = format!("{}\n", approved.message);
            ensure!(
                message.len() <= 1024 * 1024,
                "commit message exceeds budget"
            );
            let commit = git(repo, &args, Some(message.as_bytes())).await?;
            let oid = std::str::from_utf8(&commit.stdout)?.trim();
            ensure!(
                crate::git::is_valid_object_id(oid),
                "invalid created commit identity"
            );
            self.unchanged(repo, &lock).await?;
            let zero = "0".repeat(oid.len());
            let previous = parent.unwrap_or(&zero);
            let transaction = if let Some(reference) = &self.reference {
                // HEAD and its referent cannot both be transaction updates:
                // Git also records HEAD's reflog for this branch update. The
                // owned index lock blocks cooperative checkout, unchanged()
                // checked HEAD immediately above, and the explicit captured
                // branch CAS can never update a newly selected other branch.
                format!("start\nupdate {reference} {oid} {previous}\nprepare\ncommit\n")
            } else {
                format!("start\noption no-deref\nupdate HEAD {oid} {previous}\nprepare\ncommit\n")
            };
            git(
                repo,
                &[
                    "update-ref",
                    "-m",
                    "commit: captured staged epoch",
                    "--stdin",
                ],
                Some(transaction.as_bytes()),
            )
            .await?;
            published = true;
            let lock_retained = !lock.is_owned();
            drop(lock);
            // Native post-commit runs after publication and does not control its
            // success. A failing hook remains diagnostic and pending follow-up.
            if let Err(error) =
                run_configured_hook(repo, "post-commit", &[], policy.stage_op_timeout_secs).await
            {
                // The ref update above is the commit/publication boundary.
                // A post-commit freshness hook runs after that boundary and
                // cannot make the commit unpublished. Keep this as an
                // advisory dimension so stale-build checks do not create a
                // false pending publication or retain a fresh full-tree spool.
                eprintln!(
                    "⚠️ {} post-commit freshness warning AFTER epoch publication: {error:#}",
                    repo.display()
                );
            }
            let after = StagedIntentSnapshot::capture(repo, deadline).await?;
            let child = crate::git::spawn_git_command_cancellable_stdin(
                repo,
                &["diff", "--quiet", "HEAD", "--"],
                "epoch follow-up",
            )?;
            let (status, _, _) =
                crate::git::run_git_captured_output(child, repo, "epoch follow-up").await?;
            ensure!(
                status.success() || status.code() == Some(1),
                "cannot inspect post-publication work"
            );
            let untracked = git(
                repo,
                &["ls-files", "--others", "--exclude-standard", "-z"],
                None,
            )
            .await?;
            let paths = untracked
                .stdout
                .split(|byte| *byte == 0)
                .filter(|raw| !raw.is_empty())
                .map(path_from_git_bytes)
                .collect::<Result<Vec<_>>>()?;
            let untracked_pending = match prepared {
                Some(prepared) => prepared.has_untracked_followup(repo, &paths).await?,
                None => !paths.is_empty(),
            };
            let branch_changed = reference(repo).await? != self.reference;
            let pending = lock_retained
                || branch_changed
                || !after.changed.is_empty()
                || !status.success()
                || untracked_pending;
            // The demotion belongs to the commit that actually landed. Persist
            // it now so the report can name the retirement while it is fresh:
            // once published the staged tree is clean and the guard is silent.
            if let Some(demotion) = &demotion {
                crate::bucket_guard::record_demotion(repo, demotion);
            }
            Ok(pending)
        })
        .await;
        // ADDED 2026-10-26: deterministic release of the retained spool.
        //
        // This is the half that actually STOPS the leak. The original
        // rationale ("a later foreign index replacement can remove its only
        // ordinary index root before this epoch commits") is satisfied once
        // the commit published: the candidate is reachable through normal
        // history and the pack's only remaining purpose was crash diagnosis.
        // An age-only floor still leaked a full-tree index plus pack per
        // cycle (~875 MiB on browser-extensions-shared; 9 GiB in 4 minutes
        // measured after 0.113.96 shipped the age-only sweep).
        //
        // Publication is not an independent removal authority. A published or
        // deadline-settled candidate uses the same stronger recovery predicate.
        // Refusals and conflicts retain their diagnostic source.
        //
        // `pending` deliberately does NOT block the release: an unstaged
        // edit or untracked file is follow-up work for the NEXT epoch, which
        // allocates its own fresh spool. A post-commit freshness warning is
        // advisory after the ref update and is intentionally not pending.
        if published || result.is_err() {
            self.release_spool_if_lossless(repo).await;
        }
        match result {
            Ok(Ok(pending)) => Ok(pending),
            Ok(Err(error)) => {
                if published {
                    // Recovery cleanup was independently gated above; a
                    // published ref does not bypass that preservation check.
                    eprintln!(
                        "\u{26a0}\u{fe0f} {} epoch was published; follow-up remains unverified: {error:#}",
                        repo.display()
                    );
                    Ok(true)
                } else {
                    Err(error)
                }
            }
            Err(error) => {
                if published {
                    eprintln!(
                        "\u{26a0}\u{fe0f} {} epoch was published; deadline cancelled post-publication follow-up",
                        repo.display()
                    );
                    Ok(true)
                } else {
                    // A deadline is not a refusal: nothing was rejected, and the
                    // next epoch re-stages the same worktree from the same files.
                    // Holding a multi-gigabyte spool "for diagnosis" is what let
                    // the spools reach ~15 GiB. Release only when the contents are
                    // durably preserved with recovery semantics after verified
                    // producer settlement. Otherwise the source remains.
                    Err(error).context(
                        "staged epoch deadline expired; ref outcome may require inspection",
                    )
                }
            }
        }
    }

    /// Drop the retained spool if, and only if, nothing it holds can be lost.
    ///
    /// Delegates to the same predicate the daemon sweep uses, so the deadline
    /// path cannot invent a second, weaker definition of "safe to delete".
    async fn release_spool_if_lossless(&mut self, repo: &Path) {
        // Conflict recovery retains original stages which need not be in the
        // selected commit. Never discard that evidence on this path either.
        if self.retained.as_ref().is_some_and(|path| {
            path.join("original-index").exists() || path.join("preserve-rejected").exists()
        }) {
            return;
        }
        let Some(path) = self.retained.clone() else {
            return;
        };
        if let Err(error) = self
            .spool_lease
            .settle_for_reclaim(Duration::from_secs(30))
            .await
        {
            eprintln!(
                "⚠️ {}: spool producer settlement uncertain; retained {}: {error:#}",
                repo.display(),
                path.display()
            );
            return;
        }
        // A source this epoch just produced is never legacy; the legacy fence
        // floor is passed anyway so an unexpected source cannot be treated as
        // abandoned by age.
        if !crate::git::reclaim_spool_if_lossless(
            repo,
            &path,
            SPOOL_RELEASE_TIMEOUT_SECS,
            std::time::Duration::from_secs(3600),
        )
        .await
        {
            return;
        }
        // The directory is already gone; drop the references without re-removing.
        self.retained = None;
        self.spool_lease = crate::git::SpoolLease::new(None);
    }
}

pub(super) async fn prepare_private(
    repo: &Path,
    policy: &SyncPolicy,
) -> Result<Option<crate::bucket_assets::Prepared>> {
    match crate::bucket_runner_bridge::prepare(repo, false, policy).await? {
        Some(prepared) => Ok(Some(prepared)),
        None => crate::bucket_assets::prepare(repo, false, policy.stage_op_timeout_secs).await,
    }
}

async fn verify_storage(
    repo: &Path,
    tree: &str,
    timeout_secs: u64,
    require_binding: bool,
) -> Result<bool> {
    // Parent owns the private directory, including cancellation cleanup.
    let workspace = tempfile::tempdir()?;
    let index = workspace.path().join("candidate.index");
    let mut command = crate::policy::tokio_git_command();
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    command
        .args(["read-tree", tree])
        .env("GIT_INDEX_FILE", &index)
        .current_dir(repo);
    let result = crate::git::run_command_captured_output(
        command.into_tokio(),
        timeout_secs,
        "epoch private view",
        None,
    )
    .await?;
    ensure!(
        result.status.success(),
        "cannot construct private storage view"
    );
    let executable = std::env::current_exe()?;
    #[cfg(test)]
    let executable = {
        let _ = executable;
        PathBuf::from(
            std::env::var_os("DRACON_EPOCH_TEST_HELPER")
                .context("matching revision-qualified epoch test helper is required")?,
        )
    };
    // CHANGED 2026-11-07: a replaced own binary resolves `current_exe()` to
    // "… (deleted)", so this spawn failed with a bare `os error 2` on every
    // commit for 8.5h (see src/self_executable.rs). Record the self-executable
    // identity BEFORE spawning so a stale image is reported as such; a spawn
    // failure with an intact image keeps its own separate error.
    let self_executable = crate::self_executable::probe().ok();
    ensure!(
        self_executable.as_ref().is_none_or(|e| !e.is_stale()),
        "{}",
        self_executable
            .as_ref()
            .map(crate::self_executable::SelfExecutable::diagnosis)
            .unwrap_or_default()
    );
    ensure!(
        executable.is_absolute(),
        "epoch helper executable must be absolute"
    );
    let mut command = tokio::process::Command::new(executable);
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    command
        .env("TOKIO_WORKER_THREADS", "2")
        .arg("storage")
        .arg("verify-configured-tree")
        .arg("--repo")
        .arg(repo)
        .arg("--tree")
        .arg(tree)
        .arg("--index")
        .arg(&index)
        .current_dir(repo);
    if require_binding {
        command.arg("--require-binding");
    }
    let result = crate::git::run_command_captured_output(
        command,
        timeout_secs,
        "epoch storage verifier",
        None,
    )
    .await?;
    ensure!(
        result.status.success(),
        "immutable storage verifier refused: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    let bound = format!("{} {} bound\n", env!("DRACON_EPOCH_SOURCE_ID"), tree);
    let ordinary = format!("{} {} ordinary\n", env!("DRACON_EPOCH_SOURCE_ID"), tree);
    ensure!(
        result.stdout == bound.as_bytes()
            || (!require_binding && result.stdout == ordinary.as_bytes()),
        "immutable storage verifier executable/source identity or binding mismatch"
    );
    Ok(result.stdout == bound.as_bytes())
}

/// All Git mutations on this view are child-scoped. This runner never changes
/// the daemon's environment or substitutes an alternate index globally.
pub(super) async fn run_index_git(
    repo: &Path,
    args: &[&str],
    timeout_secs: u64,
    label: &str,
    index: Option<&Path>,
) -> Result<()> {
    if let Some(index) = index {
        if let Some(spool) = index.parent() {
            if let Some(output) =
                crate::git::run_spool_git(repo, spool, args, None, Some(index)).await?
            {
                ensure!(
                    output.status.success(),
                    "{label} refused: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                return Ok(());
            }
        }
    }
    let mut command = crate::policy::tokio_git_command();
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    command
        .args(args)
        .current_dir(repo)
        .env("GIT_NO_LAZY_FETCH", "1");
    if let Some(index) = index {
        ensure!(index.is_absolute(), "private index must be absolute");
        command.env("GIT_INDEX_FILE", index);
    }
    let output =
        crate::git::run_command_captured_output(command.into_tokio(), timeout_secs, label, None)
            .await?;
    ensure!(
        output.status.success(),
        "{label} refused: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

/// A retained private staging view. Refusals keep its index and object pack for
/// diagnosis; successful installation removes only this exclusively owned dir.
pub(super) struct Staging {
    baseline: Epoch,
    directory: PathBuf,
    index: PathBuf,
    admitted_large: Vec<PathBuf>,
    spool_lease: crate::git::SpoolLease,
}
impl Staging {
    pub(super) async fn new(repo: &Path, baseline: Epoch) -> Result<Self> {
        ensure!(
            !baseline.has_intent(),
            "ordinary staging cannot replace staged intent"
        );
        let directory = git(repo, &["rev-parse", "--absolute-git-dir"], None).await?;
        let directory =
            PathBuf::from(std::str::from_utf8(&directory.stdout)?.trim_end_matches('\n'));
        let mut builder = tempfile::Builder::new();
        builder.prefix("dracon-staging-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let directory = builder.tempdir_in(directory)?.keep();
        let mut spool_lease = crate::git::SpoolLease::acquire(&directory)?;
        let runtime = baseline
            .deadline
            .saturating_duration_since(Instant::now())
            .as_secs()
            .clamp(1, 3600);
        if let Err(error) = spool_lease.begin_producers(Duration::from_secs(runtime)) {
            // Unsupported containment must not invent a completion proof. The
            // historical staging runner may proceed, but this source remains
            // ineligible for cleanup and reports why at settlement.
            eprintln!(
                "⚠️ private epoch containment unavailable; spool remains protected: {error:#}"
            );
        }
        let index = directory.join("index");
        let staging = Self {
            baseline,
            directory,
            index,
            admitted_large: Vec::new(),
            spool_lease,
        };
        let deadline = staging.baseline.deadline;
        tokio::time::timeout_at(deadline, async {
            // The empty staged delta proves the captured index has the
            // same entries as this commit. Seed the private index directly
            // without rebuilding every tree in a large repository.
            let mut args = vec!["--no-replace-objects", "read-tree"];
            match &staging.baseline.snapshot.head {
                CapturedHead::Commit(oid) => args.push(oid),
                CapturedHead::Unborn { .. } => args.push("--empty"),
            }
            run_index_git(
                repo,
                &args,
                3600,
                "initialize private staging",
                Some(&staging.index),
            )
            .await
        })
        .await
        .context("private staging initialization deadline")??;
        Ok(staging)
    }
    pub(super) fn index(&self) -> &Path {
        &self.index
    }

    /// Caller has already excluded private assets and auto-stage opt-outs.
    pub(super) fn with_large_candidates(mut self, entries: &[dracon_git::types::DiffFile]) -> Self {
        self.admitted_large = entries
            .iter()
            .filter(|entry| matches!(entry.status, dracon_git::types::FileStatus::Added))
            .map(|entry| entry.path.clone())
            .collect();
        self
    }

    pub(super) async fn finish(
        self,
        repo: &Path,
        policy: &SyncPolicy,
        excluded: &BTreeSet<String>,
        cleanup: bool,
        dry_run: bool,
    ) -> Result<Epoch> {
        self.finish_candidate(repo, policy, excluded, cleanup, dry_run, None)
            .await
    }

    pub(super) async fn finish_bulk_deletion(
        self,
        repo: &Path,
        policy: &SyncPolicy,
        excluded: &BTreeSet<String>,
        missing: &[&dracon_git::types::DiffFile],
        dry_run: bool,
    ) -> Result<Epoch> {
        self.finish_candidate(repo, policy, excluded, false, dry_run, Some(missing))
            .await
    }

    async fn finish_candidate(
        self,
        repo: &Path,
        policy: &SyncPolicy,
        excluded: &BTreeSet<String>,
        cleanup: bool,
        dry_run: bool,
        bulk: Option<&[&dracon_git::types::DiffFile]>,
    ) -> Result<Epoch> {
        if dry_run {
            return Ok(self.baseline);
        }
        let deadline = self.baseline.deadline;
        let retained = self.directory.clone();
        tokio::time::timeout_at(deadline, async {
            // Hygiene is ordinary-cycle only: a captured entry epoch must never
            // re-add, delete or widen operator staging.
            let plan = if let Some(missing) = bulk {
                // Subtract the exact admitted baseline paths. No wildcards or
                // giant argv, worktree reads/filters, or opaque path manifests
                // in the spool. Reuse the same immutable tree writer as commit.
                let mut candidate = self.baseline.snapshot.clone();
                for entry in missing {
                    ensure!(
                        Instant::now() < deadline,
                        "bulk deletion selection deadline expired"
                    );
                    ensure!(
                        self.baseline.can_bulk_delete(entry),
                        "bulk deletion path not an eligible baseline entry"
                    );
                    ensure!(
                        candidate
                            .entries
                            .remove(entry.path.as_os_str().as_encoded_bytes())
                            .is_some(),
                        "duplicate bulk deletion path"
                    );
                }
                let tree = candidate.materialize_tree(repo, deadline).await?;
                run_index_git(
                    repo,
                    &["--no-replace-objects", "read-tree", &tree],
                    3600,
                    "select bulk deletion candidate",
                    Some(&self.index),
                )
                .await?;
                None
            } else {
                super::hygiene::plan(
                    repo,
                    policy,
                    excluded,
                    &self.baseline.snapshot,
                    cleanup,
                    &self.admitted_large,
                    deadline,
                )
                .await?
            };
            if let Some(plan) = &plan {
                // Index-side work happens FIRST: writing ignore rules before
                // staging would make an ordinary `git add` refuse the very
                // paths we still need to stage. Canonical ignore bytes are
                // written by the committed epoch after publication.
                super::hygiene::deindex(repo, &self.index, plan, deadline).await?;
            }
            let mut command = crate::policy::tokio_git_command();
            command
                .args(["write-tree"])
                .current_dir(repo)
                .env("GIT_INDEX_FILE", &self.index);
            let output = match crate::git::run_spool_git(
                repo,
                &self.directory,
                &["write-tree"],
                None,
                Some(&self.index),
            )
            .await?
            {
                Some(output) => output,
                None => {
                    crate::git::run_command_captured_output(
                        command.into_tokio(),
                        3600,
                        "private staged tree",
                        None,
                    )
                    .await?
                }
            };
            ensure!(
                output.status.success(),
                "cannot close private staging epoch"
            );
            let tree = std::str::from_utf8(&output.stdout)?.trim();
            ensure!(
                crate::git::is_valid_object_id(tree),
                "invalid private staged tree"
            );
            // A durable pack preserves candidate payloads even if an external
            // prune runs after refusal. This is not a ref/publication waiver.
            let prefix = self.directory.join("retained");
            let mut pack_input = format!("{tree}\n");
            if let CapturedHead::Commit(parent) = &self.baseline.snapshot.head {
                // The no-rewrite parent remains reachable in normal history.
                // Retain only the candidate's new objects, not another copy of
                // every unchanged historical asset on every staging pass.
                // Positive roots are trees. Excluding only a commit does not
                // mark its tree closure uninteresting in Git's tree-root walk;
                // explicitly exclude the parent tree or every unchanged blob
                // is recopied into every retained pack.
                pack_input.push_str(&format!("^{parent}^{{tree}}\n"));
            }
            git(
                repo,
                &[
                    "pack-objects",
                    "--revs",
                    "--window=0",
                    "--depth=0",
                    prefix.to_str().context("unsupported retention path")?,
                ],
                Some(pack_input.as_bytes()),
            )
            .await?;
            for entry in std::fs::read_dir(&self.directory)? {
                let path = entry?.path();
                if path
                    .extension()
                    .is_some_and(|ext| ext == "pack" || ext == "idx")
                {
                    std::fs::File::open(path)?.sync_all()?;
                }
            }
            std::fs::File::open(&self.directory)?.sync_all()?;
            let entries = git(
                repo,
                &[
                    "--no-replace-objects",
                    "ls-tree",
                    "-r",
                    "-z",
                    "--full-tree",
                    tree,
                ],
                None,
            )
            .await?;
            let mut candidate = std::collections::BTreeMap::new();
            for record in entries.stdout.split(|b| *b == 0).filter(|r| !r.is_empty()) {
                let tab = record
                    .iter()
                    .position(|b| *b == b'\t')
                    .context("invalid candidate path")?;
                let fields: Vec<_> = std::str::from_utf8(&record[..tab])?.split(' ').collect();
                ensure!(
                    fields.len() == 3 && crate::git::is_valid_object_id(fields[2]),
                    "invalid candidate identity"
                );
                candidate.insert(
                    record[tab + 1..].to_vec(),
                    crate::git::staged_intent::CachedIdentity {
                        mode: u32::from_str_radix(fields[0], 8)?,
                        oid: fields[2].to_owned(),
                    },
                );
            }
            let mut changed = std::collections::BTreeMap::new();
            for (path, entry) in &candidate {
                if self.baseline.snapshot.entries.get(path) != Some(entry) {
                    changed.insert(path.clone(), Some(entry.clone()));
                }
            }
            for path in self.baseline.snapshot.entries.keys() {
                if !candidate.contains_key(path) {
                    changed.insert(path.clone(), None);
                }
            }
            if let Some(missing) = bulk {
                ensure!(
                    changed.len() == missing.len()
                        && missing.iter().all(|entry| {
                            changed.get(entry.path.as_os_str().as_encoded_bytes()) == Some(&None)
                        }),
                    "private bulk deletion index differs from the admitted removals"
                );
            }
            let expected = StagedIntentSnapshot {
                head: self.baseline.snapshot.head.clone(),
                entries: candidate,
                changed,
            };
            let mut epoch = Epoch {
                snapshot: expected,
                reference: self.baseline.reference.clone(),
                deadline,
                retained: Some(self.directory.clone()),
                spool_lease: self.spool_lease,
                deletions: plan
                    .as_ref()
                    .map(|plan| plan.deleted.clone())
                    .unwrap_or_default(),
                ignore_patterns: plan
                    .as_ref()
                    .map(|plan| plan.patterns.clone())
                    .unwrap_or_default(),
            };
            // Only this epoch's own verified artifact de-index survives the
            // exclusion gate; every other excluded path is still refused.
            let rejected = epoch.ineligible_paths(repo, policy, excluded).await?;
            let reuse_candidate_tree = rejected.is_empty() && epoch.deletions.is_empty();
            if !rejected.is_empty() {
                std::fs::write(
                    self.directory.join("preserve-rejected"),
                    b"unpublished candidate bytes\n",
                )?;
            }
            for path in rejected {
                // This view began without staged intent. Restore only our
                // candidate to its baseline; never reset the actual index or
                // touch the worktree. The original candidate pack is retained.
                if let Some(original) = self.baseline.snapshot.entries.get(&path) {
                    epoch
                        .snapshot
                        .entries
                        .insert(path.clone(), original.clone());
                } else {
                    epoch.snapshot.entries.remove(&path);
                }
                epoch.snapshot.changed.remove(&path);
            }
            epoch.eligible(repo, policy, excluded).await?;
            // With no removed paths or artifact reconciliation, the tree
            // already written by the private index is the eligible candidate.
            let selected = if reuse_candidate_tree {
                tree.to_owned()
            } else {
                epoch.snapshot.materialize_tree(repo, deadline).await?
            };
            run_index_git(
                repo,
                &["--no-replace-objects", "read-tree", &selected],
                3600,
                "select eligible private candidate",
                Some(&self.index),
            )
            .await?;
            // No candidate delta means there is NOTHING to install or commit.
            // Requiring the actual index lock here starves already committed
            // publication behind an unrelated editor/Git index owner. Return
            // only the empty epoch; foreign actual staging remains untouched.
            if !epoch.has_intent() {
                // Release only a genuinely empty original candidate.
                // release_spool preserves preserve-rejected candidates, whose
                // original pack may still contain unpublished bytes.
                epoch.release_spool(repo).await;
                return Ok(epoch);
            }
            // Persist typed artifact intent before installing an index that a
            // commit actor can publish. Later HEAD no longer contains these
            // paths, so rediscovery is not a durable retry strategy.
            #[cfg(target_os = "linux")]
            super::hygiene::persist(
                repo,
                &self.baseline.snapshot,
                &epoch.snapshot,
                &selected,
                &epoch.deletions,
            )?;
            #[cfg(not(target_os = "linux"))]
            ensure!(
                epoch.deletions.is_empty(),
                "durable artifact reconciliation unsupported; candidate retained"
            );
            let actual_index = git(
                repo,
                &["rev-parse", "--path-format=absolute", "--git-path", "index"],
                None,
            )
            .await?;
            let actual_index =
                PathBuf::from(std::str::from_utf8(&actual_index.stdout)?.trim_end_matches('\n'));
            let mut lock = acquire_epoch_lock(actual_index.with_extension("lock"))?;
            self.baseline.unchanged(repo, &lock).await?;
            if let Some(missing) = bulk {
                ensure!(epoch.deletion_only(), "bulk candidate contains new payload");
                for entry in missing {
                    ensure!(
                        Instant::now() < deadline,
                        "bulk deletion recheck deadline expired"
                    );
                    // lstat distinguishes a returning dangling symlink from
                    // absence; permission/I/O failures are not deletions.
                    ensure!(
                        provably_absent(repo, &entry.path),
                        EpochConflict::DeletionPathReturned(entry.path.clone())
                    );
                }
            }
            lock.install_index(repo, &self.index, &actual_index, deadline)
                .await?;
            // The returned identities are the proven private candidate, not
            // a read-after-install observation of a concurrently replaced index.
            // Commit's unchanged check must reject any later delta intact.
            drop(lock);
            // Do not erase the independent candidate pack merely because
            // install succeeded. A later foreign replacement can remove its
            // only ordinary index root before this epoch commits.
            Ok(epoch)
        })
        .await
        .context("private staging deadline expired")?
        .with_context(|| format!("private staging retained at {}", retained.display()))
    }
}

pub(super) fn path_from_git_bytes(raw: &[u8]) -> Result<PathBuf> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        Ok(PathBuf::from(std::ffi::OsString::from_vec(raw.to_vec())))
    }
    #[cfg(not(unix))]
    {
        Ok(PathBuf::from(std::str::from_utf8(raw)?))
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    async fn fixture() -> (tempfile::TempDir, SyncPolicy) {
        let root = tempfile::tempdir().unwrap();
        git(root.path(), &["init", "-q", "-b", "main"], None)
            .await
            .unwrap();
        std::fs::write(root.path().join("file"), b"base\n").unwrap();
        git(root.path(), &["add", "--", "file"], None)
            .await
            .unwrap();
        git(
            root.path(),
            &[
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "user.name=Epoch Fixture",
                "-c",
                "user.email=epoch@example.invalid",
                "-c",
                "commit.gpgSign=false",
                "commit",
                "-q",
                "-m",
                "fixture",
            ],
            None,
        )
        .await
        .unwrap();
        let policy = SyncPolicy {
            max_stage_batch_files: 10,
            max_stage_file_bytes: 1024,
            stage_op_timeout_secs: 60,
            ..SyncPolicy::default()
        };
        (root, policy)
    }

    #[tokio::test]
    async fn settled_epoch_preserves_original_conflicts_and_rejected_bytes() {
        for marker in ["original-index", "preserve-rejected"] {
            let (root, _) = fixture().await;
            let mut epoch = Epoch::capture(root.path(), 60).await.unwrap();
            let directory = tempfile::tempdir_in(root.path().join(".git")).unwrap();
            std::fs::write(directory.path().join(marker), b"unpublished evidence").unwrap();
            epoch.retained = Some(directory.path().to_owned());
            epoch.release_spool(root.path()).await;
            assert_eq!(
                std::fs::read(directory.path().join(marker)).unwrap(),
                b"unpublished evidence"
            );
        }
    }

    async fn private_candidate(repo: &Path) -> (Staging, String) {
        let baseline = Epoch::capture(repo, 60).await.unwrap();
        let staging = Staging::new(repo, baseline).await.unwrap();
        std::fs::write(repo.join("file"), b"private candidate\n").unwrap();
        run_index_git(
            repo,
            &["add", "--", "file"],
            60,
            "fixture private add",
            Some(staging.index()),
        )
        .await
        .unwrap();
        let oid = git(
            repo,
            &["hash-object", "--stdin"],
            Some(b"private candidate\n"),
        )
        .await
        .unwrap();
        (
            staging,
            String::from_utf8(oid.stdout).unwrap().trim().to_owned(),
        )
    }

    async fn refused_install_preserves_actual_and_pack(child: bool) {
        let (root, policy) = fixture().await;
        let repo = root.path();
        let (staging, candidate_oid) = private_candidate(repo).await;
        let retained = staging.directory.clone();
        let foreign = if child {
            "directory/late-child"
        } else {
            "file"
        };
        if child {
            std::fs::create_dir(repo.join("directory")).unwrap();
        }
        std::fs::write(repo.join(foreign), b"foreign staged\n").unwrap();
        git(repo, &["add", "--", foreign], None).await.unwrap();
        std::fs::write(repo.join(foreign), b"foreign unstaged\n").unwrap();
        let actual_index = std::fs::read(repo.join(".git/index")).unwrap();
        let actual = Epoch::capture(repo, 60).await.unwrap();
        let error = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .err()
            .unwrap();
        assert!(
            format!("{error:#}").contains("index or parent changed"),
            "{error:#}"
        );
        assert_eq!(
            std::fs::read(repo.join(".git/index")).unwrap(),
            actual_index
        );
        assert_eq!(
            std::fs::read(repo.join(foreign)).unwrap(),
            b"foreign unstaged\n"
        );
        assert_eq!(
            Epoch::capture(repo, 60).await.unwrap().snapshot,
            actual.snapshot
        );
        assert!(retained.join("index").is_file());
        let pack_index = std::fs::read_dir(&retained)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "idx"))
            .expect("durable candidate pack index");
        let contents = git(
            repo,
            &["verify-pack", "-v", pack_index.to_str().unwrap()],
            None,
        )
        .await
        .unwrap();
        assert!(
            String::from_utf8(contents.stdout)
                .unwrap()
                .contains(&candidate_oid),
            "candidate payload must survive outside Git's loose-object GC reachability"
        );
        assert!(!repo.join(".git/index.lock").exists());
    }

    #[tokio::test]
    async fn empty_candidate_does_not_install_or_require_foreign_index_admission() {
        let (root, policy) = fixture().await;
        let _qualified_fixture = crate::git::allow_reclaim_in_fixture(&root).unwrap();
        let repo = root.path();
        let baseline = Epoch::capture(repo, 60).await.unwrap();
        let staging = Staging::new(repo, baseline).await.unwrap();
        std::fs::write(repo.join("file"), b"foreign staged bytes\n").unwrap();
        git(repo, &["add", "--", "file"], None).await.unwrap();
        std::fs::write(repo.join("file"), b"foreign unstaged bytes\n").unwrap();
        let retained = staging.directory.clone();
        let foreign_index = std::fs::read(repo.join(".git/index")).unwrap();
        std::fs::write(repo.join(".git/index.lock"), b"foreign lock owner").unwrap();
        let epoch = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        assert!(!epoch.has_intent(), "foreign staging must not be absorbed");
        assert!(
            !retained.exists(),
            "an empty original candidate must not leak a spool"
        );
        assert_eq!(
            std::fs::read(repo.join(".git/index")).unwrap(),
            foreign_index
        );
        assert_eq!(
            std::fs::read(repo.join(".git/index.lock")).unwrap(),
            b"foreign lock owner"
        );
        assert_eq!(
            std::fs::read(repo.join("file")).unwrap(),
            b"foreign unstaged bytes\n"
        );
    }

    #[tokio::test]
    async fn reviewed_large_lfs_path_requires_the_exact_pointer() {
        use dracon_sync::storage_core::reference::{Fingerprint, Pointer};

        let (root, policy) = fixture().await;
        let repo = root.path();
        let path = Path::new("reviewed.mp4");
        let sha = "a".repeat(64);
        let bytes = 2048;
        let limit = 1024;
        let oversized = || crate::exclude::exceeds_worktree_stage_limit(repo, path, bytes, limit);
        assert!(oversized());
        std::fs::write(
            repo.join(".git/dracon-lfs-stage"),
            format!("{sha}\t{bytes}\treviewed.mp4\n"),
        )
        .unwrap();
        assert!(oversized());
        std::fs::write(repo.join(".gitattributes"), b"reviewed.mp4 filter=lfs\n").unwrap();
        assert!(!oversized());
        assert!(crate::exclude::exceeds_worktree_stage_limit(
            repo,
            Path::new("other.mp4"),
            bytes,
            limit
        ));

        for (fingerprint, eligible) in [(sha, true), ("b".repeat(64), false)] {
            let pointer = Pointer::new(Fingerprint::new(fingerprint, bytes).unwrap()).unwrap();
            let blob = git(
                repo,
                &["hash-object", "-w", "--stdin"],
                Some(&pointer.encode()),
            )
            .await
            .unwrap();
            let oid = std::str::from_utf8(&blob.stdout).unwrap().trim();
            git(
                repo,
                &[
                    "update-index",
                    "--add",
                    "--cacheinfo",
                    &format!("100644,{oid},reviewed.mp4"),
                ],
                None,
            )
            .await
            .unwrap();
            let epoch = Epoch::capture(repo, 60).await.unwrap();
            assert_eq!(
                epoch
                    .ineligible_paths(repo, &policy, &BTreeSet::new())
                    .await
                    .unwrap()
                    .is_empty(),
                eligible
            );
        }
    }

    #[tokio::test]
    async fn ordinary_size_rejection_prunes_only_private_delta_but_refuses_captured_intent() {
        let (root, mut policy) = fixture().await;
        let repo = root.path();
        policy.auto_commit = true;
        policy.watch_roots = vec![repo.to_string_lossy().into_owned()];
        let baseline = Epoch::capture(repo, 60).await.unwrap();
        let staging = Staging::new(repo, baseline).await.unwrap();
        std::fs::write(repo.join("file"), b"eligible change\n").unwrap();
        let large = vec![b'x'; 2048];
        std::fs::write(repo.join("large"), &large).unwrap();
        run_index_git(
            repo,
            &["add", "--", "file", "large"],
            60,
            "fixture owned candidate",
            Some(staging.index()),
        )
        .await
        .unwrap();
        let retained = staging.directory.clone();
        let epoch = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        assert_eq!(epoch.snapshot.changed.len(), 1);
        assert!(epoch.snapshot.changed.contains_key(b"file".as_slice()));
        assert!(!epoch.snapshot.entries.contains_key(b"large".as_slice()));
        assert_eq!(std::fs::read(repo.join("large")).unwrap(), large);
        assert_eq!(
            std::fs::read(repo.join("file")).unwrap(),
            b"eligible change\n"
        );
        let observed = Epoch::capture(repo, 60).await.unwrap();
        assert_eq!(observed.snapshot, epoch.snapshot);
        let large_oid = String::from_utf8(
            git(repo, &["hash-object", "--stdin"], Some(&large))
                .await
                .unwrap()
                .stdout,
        )
        .unwrap();
        let pack_index = std::fs::read_dir(retained)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "idx"))
            .expect("original candidate retained independently of the selected index");
        let packed = git(
            repo,
            &["verify-pack", "-v", pack_index.to_str().unwrap()],
            None,
        )
        .await
        .unwrap()
        .stdout;
        assert!(
            String::from_utf8(packed)
                .unwrap()
                .contains(large_oid.trim()),
            "even the rejected candidate blob must survive independently of loose-object pruning"
        );

        epoch
            .commit(
                repo,
                "publish eligible subset",
                &policy,
                &BTreeSet::new(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            git(repo, &["show", "HEAD:file"], None)
                .await
                .unwrap()
                .stdout,
            b"eligible change\n"
        );
        let packed_after_commit = git(
            repo,
            &["verify-pack", "-v", pack_index.to_str().unwrap()],
            None,
        )
        .await
        .unwrap();
        assert!(
            String::from_utf8(packed_after_commit.stdout)
                .unwrap()
                .contains(large_oid.trim()),
            "publishing the eligible subset must preserve the rejected original payload"
        );

        // A user's existing oversized staging is not OUR candidate to prune.
        git(repo, &["add", "--", "large"], None).await.unwrap();
        let bytes = std::fs::read(repo.join(".git/index")).unwrap();
        let captured = Epoch::capture(repo, 60).await.unwrap();
        assert!(captured
            .eligible(repo, &policy, &BTreeSet::new())
            .await
            .is_err());
        assert_eq!(std::fs::read(repo.join(".git/index")).unwrap(), bytes);
        assert_eq!(std::fs::read(repo.join("large")).unwrap(), large);
    }

    #[tokio::test]
    async fn retention_pack_excludes_unchanged_parent_tree_but_keeps_new_payload() {
        let (root, policy) = fixture().await;
        let repo = root.path();
        let baseline_oid = git(repo, &["rev-parse", "HEAD:file"], None).await.unwrap();
        let baseline_oid = std::str::from_utf8(&baseline_oid.stdout).unwrap().trim();
        let staging = Staging::new(repo, Epoch::capture(repo, 60).await.unwrap())
            .await
            .unwrap();
        let retained = staging.directory.clone();
        let payload = b"new candidate only\n";
        std::fs::write(repo.join("new-file"), payload).unwrap();
        run_index_git(
            repo,
            &["add", "--", "new-file"],
            60,
            "retention delta",
            Some(staging.index()),
        )
        .await
        .unwrap();
        let epoch = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        let index = std::fs::read_dir(&retained)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|ext| ext == "idx"))
            .unwrap();
        let packed = git(repo, &["verify-pack", "-v", index.to_str().unwrap()], None)
            .await
            .unwrap();
        let packed = String::from_utf8(packed.stdout).unwrap();
        assert!(
            !packed.lines().any(|line| line.starts_with(baseline_oid)),
            "unchanged baseline blobs must not be copied on every cycle"
        );
        let added_oid = &epoch
            .snapshot
            .entries
            .get(b"new-file".as_slice())
            .unwrap()
            .oid;
        assert!(
            packed.lines().any(|line| line.starts_with(added_oid)),
            "the unpublished candidate must remain independently recoverable"
        );
        // Disposable negative control: reproduce the former commit-only
        // exclusion using this fixture's immutable candidate tree.
        let tree = epoch
            .snapshot
            .materialize_tree(repo, epoch.deadline)
            .await
            .unwrap();
        let bad_prefix = retained.join("bad-control");
        git(
            repo,
            &[
                "pack-objects",
                "--revs",
                "--window=0",
                "--depth=0",
                bad_prefix.to_str().unwrap(),
            ],
            Some(format!("{tree}\n^HEAD\n").as_bytes()),
        )
        .await
        .unwrap();
        let bad_index = std::fs::read_dir(&retained)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("bad-control-")
                    && p.extension().is_some_and(|ext| ext == "idx")
            })
            .unwrap();
        let bad = git(
            repo,
            &["verify-pack", "-v", bad_index.to_str().unwrap()],
            None,
        )
        .await
        .unwrap();
        assert!(
            String::from_utf8(bad.stdout)
                .unwrap()
                .lines()
                .any(|line| line.starts_with(baseline_oid)),
            "the negative control must demonstrate full-tree duplication"
        );
    }

    #[tokio::test]
    async fn all_rejected_empty_selection_preserves_original_pack() {
        let (root, policy) = fixture().await;
        let repo = root.path();
        let staging = Staging::new(repo, Epoch::capture(repo, 60).await.unwrap())
            .await
            .unwrap();
        let retained = staging.directory.clone();
        let bytes = vec![b'x'; 2048];
        std::fs::write(repo.join("oversized"), &bytes).unwrap();
        run_index_git(
            repo,
            &["add", "--", "oversized"],
            60,
            "all rejected",
            Some(staging.index()),
        )
        .await
        .unwrap();
        let epoch = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        assert!(!epoch.has_intent());
        assert!(retained.join("preserve-rejected").exists());
        let index = std::fs::read_dir(&retained)
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|ext| ext == "idx"))
            .unwrap();
        let oid = git(repo, &["hash-object", "--stdin"], Some(&bytes))
            .await
            .unwrap();
        let packed = git(repo, &["verify-pack", "-v", index.to_str().unwrap()], None)
            .await
            .unwrap();
        assert!(String::from_utf8(packed.stdout)
            .unwrap()
            .contains(std::str::from_utf8(&oid.stdout).unwrap().trim()));
        assert_eq!(std::fs::read(repo.join("oversized")).unwrap(), bytes);
    }

    #[tokio::test]
    async fn zero_batch_limit_accepts_all_captured_files_without_relaxing_positive_limit() {
        let (root, mut policy) = fixture().await;
        let names: Vec<_> = (0..120)
            .map(|number| format!("related-{number:03}"))
            .collect();
        for name in &names {
            std::fs::write(root.path().join(name), b"related\n").unwrap();
        }
        let mut args = vec!["add", "--"];
        args.extend(names.iter().map(String::as_str));
        git(root.path(), &args, None).await.unwrap();
        let epoch = Epoch::capture(root.path(), 30).await.unwrap();
        assert_eq!(epoch.snapshot.changed.len(), 120);
        policy.max_stage_batch_files = 100;
        // CHANGED 2026-10-28: the DAEMON's staging batch limit no longer gates
        // captured intent (see `captured_stage_limit`), so the previous
        // assertion here — `eligible()` must fail at 120 > 100 — encoded the
        // permanent-deferral bug this test now guards against.
        assert_eq!(policy.stage_batch_limit(), 100);
        assert_eq!(
            policy.captured_deletion_limit(),
            SyncPolicy::MAX_BULK_DELETIONS
        );
        assert_eq!(policy.captured_stage_limit(), 10_000);
        epoch
            .eligible(root.path(), &policy, &BTreeSet::new())
            .await
            .unwrap();
        // The captured-intent bound still exists; it is just its own knob.
        policy.max_captured_staged_files = Some(100);
        assert_eq!(policy.captured_deletion_limit(), 100);
        assert!(epoch
            .eligible(root.path(), &policy, &BTreeSet::new())
            .await
            .is_err());
        policy.max_captured_staged_files = Some(0);
        assert_eq!(policy.captured_deletion_limit(), usize::MAX);
        assert_eq!(policy.captured_stage_limit(), usize::MAX);
        policy.max_stage_file_bytes = 1;
        assert!(
            epoch
                .eligible(root.path(), &policy, &BTreeSet::new())
                .await
                .is_err(),
            "unlimited file count must still enforce blob size"
        );
        policy.max_stage_file_bytes = 1024;
        policy.auto_commit_exclude_patterns = vec!["related-000".into()];
        assert!(
            epoch
                .eligible(root.path(), &policy, &BTreeSet::new())
                .await
                .is_err(),
            "unlimited file count must still enforce exclusions"
        );
        assert_eq!(
            git(
                root.path(),
                &["diff", "--cached", "--name-only", "-z"],
                None
            )
            .await
            .unwrap()
            .stdout
            .iter()
            .filter(|byte| **byte == 0)
            .count(),
            120
        );
    }

    /// INCIDENT 2026-10-28 (junk-runner): 127 small staged files could never be
    /// committed.
    ///
    /// `max_stage_batch_files = 100` paces what the DAEMON stages on its own so
    /// one auto-commit stays reviewable. It was also being applied to intent the
    /// user/agent had already staged. That is not a deferral: `materialize_tree`
    /// writes the whole captured index, so the epoch either commits all 127 or
    /// none, and nothing the daemon does makes an existing index shrink. The
    /// journal showed the identical failure every few minutes for days:
    ///
    ///   "captured staged intent exceeds strict batch limit"
    ///   "Dispatch Starved (>10 min): dirty but undispatched for 99252s"
    ///
    /// The two limits are now separate. This test fixes the symptom contract:
    /// a hand-built staging well above the daemon's review batch still commits,
    /// and every per-file guard (size, exclusion) still applies to it.
    #[tokio::test]
    async fn captured_staging_above_the_daemon_batch_limit_is_not_permanently_deferred() {
        let (root, mut policy) = fixture().await;
        // The real shape: 127 small files, all far below max_stage_file_bytes.
        let names: Vec<_> = (0..127).map(|n| format!("staged-{n:03}.md")).collect();
        for name in &names {
            std::fs::write(root.path().join(name), b"small payload\n").unwrap();
        }
        let mut args = vec!["add", "--"];
        args.extend(names.iter().map(String::as_str));
        git(root.path(), &args, None).await.unwrap();

        let epoch = Epoch::capture(root.path(), 30).await.unwrap();
        assert_eq!(epoch.snapshot.changed.len(), 127);

        // The operator's real configuration: daemon batch 100.
        policy.max_stage_batch_files = 100;
        assert_eq!(policy.stage_batch_limit(), 100);
        // The default for a captured mixed/content epoch.
        assert_eq!(policy.captured_stage_limit(), 10_000);

        // 127 > 100 no longer refuses: captured intent is one atomic unit.
        epoch
            .eligible(root.path(), &policy, &BTreeSet::new())
            .await
            .expect("127 already-staged small files must not be refused forever");

        // The captured-intent ceiling still bounds tree materialization.
        policy.max_captured_staged_files = Some(126);
        assert!(
            epoch
                .eligible(root.path(), &policy, &BTreeSet::new())
                .await
                .is_err(),
            "the captured-intent ceiling must still bound one materialization"
        );

        // And per-file guards are unaffected by the count change.
        policy.max_captured_staged_files = Some(10_000);
        policy.max_stage_file_bytes = 1;
        assert!(
            epoch
                .eligible(root.path(), &policy, &BTreeSet::new())
                .await
                .is_err(),
            "a captured staging batch must still respect the blob-size guard"
        );
        policy.max_stage_file_bytes = 1024;
        policy.auto_commit_exclude_patterns = vec!["staged-000.md".into()];
        assert!(
            epoch
                .eligible(root.path(), &policy, &BTreeSet::new())
                .await
                .is_err(),
            "a captured staging batch must still respect exclusions"
        );
    }

    #[test]
    fn lock_contention_is_deferred_but_filesystem_failure_is_not() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("index.lock");
        let owner = acquire_epoch_lock(path.clone()).unwrap();
        let busy = acquire_epoch_lock(path.clone()).err().expect("held lock");
        assert!(is_conflict(&busy));
        let failed = acquire_epoch_lock(root.path().join("missing/index.lock"))
            .err()
            .expect("missing parent must be an I/O failure");
        assert!(
            !is_conflict(&failed),
            "real I/O failure cannot be hidden as contention"
        );
        drop(owner);
        drop(acquire_epoch_lock(path).expect("owner cleanup permits retry"));
    }

    #[test]
    fn only_typed_intent_conflicts_are_nonfailure_deferrals() {
        let changed =
            anyhow::Error::new(EpochConflict::IndexChanged).context("retained candidate fixture");
        assert!(is_conflict(&changed));
        assert!(!is_conflict(&anyhow::anyhow!(
            "epoch index or parent changed"
        )));
        assert!(!is_conflict(&anyhow::anyhow!(
            "permission denied reading index"
        )));
    }

    #[tokio::test]
    async fn private_staging_same_path_conflict_retains_both_payloads() {
        refused_install_preserves_actual_and_pack(false).await;
    }

    #[tokio::test]
    async fn private_staging_foreign_child_is_not_a_prefix_waiver() {
        refused_install_preserves_actual_and_pack(true).await;
    }

    #[tokio::test]
    async fn failing_post_commit_freshness_hook_is_advisory_after_publication() {
        use std::os::unix::fs::PermissionsExt;
        let (root, mut policy) = fixture().await;
        let _qualified_fixture = crate::git::allow_reclaim_in_fixture(&root).unwrap();
        let repo = root.path();
        policy.auto_commit = true;
        policy.watch_roots = vec![repo.to_string_lossy().into_owned()];
        let hooks = repo.join(".git/freshness-hooks");
        std::fs::create_dir(&hooks).unwrap();
        let post = hooks.join("post-commit");
        std::fs::write(&post, "#!/bin/sh\nprintf 'STALE: home\\n' >&2\nexit 1\n").unwrap();
        std::fs::set_permissions(&post, std::fs::Permissions::from_mode(0o755)).unwrap();
        git(
            repo,
            &["config", "core.hooksPath", hooks.to_str().unwrap()],
            None,
        )
        .await
        .unwrap();
        std::fs::write(repo.join("file"), b"freshness warning is advisory\n").unwrap();
        let baseline = Epoch::capture(repo, 60).await.unwrap();
        let staging = Staging::new(repo, baseline).await.unwrap();
        let retained = staging.directory.clone();
        run_index_git(
            repo,
            &["add", "--", "file"],
            60,
            "freshness advisory add",
            Some(staging.index()),
        )
        .await
        .unwrap();
        let epoch = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        let pending = epoch
            .commit(
                repo,
                "freshness advisory fixture",
                &policy,
                &BTreeSet::new(),
                None,
            )
            .await
            .unwrap();
        assert!(
            !pending,
            "a stale post-commit hook must not create follow-up work"
        );
        assert_eq!(
            git(repo, &["show", "HEAD:file"], None)
                .await
                .unwrap()
                .stdout,
            b"freshness warning is advisory\n"
        );
        assert!(
            !retained.exists(),
            "a published epoch must release its spool despite an advisory freshness warning"
        );
    }

    #[tokio::test]
    async fn published_epoch_deadline_is_pending_not_a_failed_commit() {
        use std::os::unix::fs::PermissionsExt;
        let (root, mut policy) = fixture().await;
        let _qualified_fixture = crate::git::allow_reclaim_in_fixture(&root).unwrap();
        let repo = root.path();
        policy.auto_commit = true;
        policy.watch_roots = vec![repo.to_string_lossy().into_owned()];
        let hooks = repo.join(".git/epoch-hooks");
        std::fs::create_dir(&hooks).unwrap();
        let post = hooks.join("post-commit");
        std::fs::write(&post, "#!/bin/sh\nsleep 30\n").unwrap();
        std::fs::set_permissions(&post, std::fs::Permissions::from_mode(0o755)).unwrap();
        git(
            repo,
            &["config", "core.hooksPath", hooks.to_str().unwrap()],
            None,
        )
        .await
        .unwrap();
        std::fs::write(repo.join("file"), b"published before follow-up\n").unwrap();
        let baseline = Epoch::capture(repo, 60).await.unwrap();
        let staging = Staging::new(repo, baseline).await.unwrap();
        let retained = staging.directory.clone();
        run_index_git(
            repo,
            &["add", "--", "file"],
            60,
            "deadline private candidate",
            Some(staging.index()),
        )
        .await
        .unwrap();
        let mut epoch = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        epoch.deadline = Instant::now() + Duration::from_secs(10);
        let result = tokio::time::timeout(
            Duration::from_secs(15),
            epoch.commit(
                repo,
                "fixture bounded publication",
                &policy,
                &BTreeSet::new(),
                None,
            ),
        )
        .await
        .expect("absolute epoch deadline must terminate post hook");
        assert!(
            matches!(result, Ok(true)),
            "known publication must remain pending, not failure: {result:?}"
        );
        assert!(
            !retained.exists(),
            "a published ordinary spool must be released even when post-commit times out"
        );
        assert_eq!(
            git(repo, &["show", "HEAD:file"], None)
                .await
                .unwrap()
                .stdout,
            b"published before follow-up\n"
        );
        assert_eq!(
            std::fs::read(repo.join("file")).unwrap(),
            b"published before follow-up\n"
        );
        assert!(!repo.join(".git/index.lock").exists());
    }

    /// REGRESSION (2026-10-26 disk-exhaustion incident): a PUBLISHED epoch
    /// must release its retained spool.
    ///
    /// Every epoch allocates `<gitdir>/dracon-staging-*` containing a
    /// full-tree index plus an independent pack (~875 MiB on a large repo)
    /// and deliberately retains it so prune cannot collect a proven
    /// candidate. Nothing ever released it, so the leak was one full spool
    /// PER SYNC CYCLE: browser-extensions-shared reached 141 spools / 101 GiB
    /// in one afternoon and filled the root filesystem, wedging the fleet
    /// with `os error 28`.
    ///
    /// An age-based sweep alone was not enough (9 GiB still leaked in 4
    /// minutes after 0.113.96 shipped it), because the sweep can only ever
    /// lag the leak. Once the commit is on the ref the candidate is reachable
    /// through normal history, so the spool has no remaining purpose.
    ///
    /// The companion guarantee is asserted too: an UNPUBLISHED epoch (here a
    /// deadline before any commit) must still keep its spool for diagnosis.
    #[tokio::test]
    async fn published_epoch_releases_its_spool_and_unpublished_release_requires_proof() {
        let (root, mut policy) = fixture().await;
        let _qualified_fixture = crate::git::allow_reclaim_in_fixture(&root).unwrap();
        let repo = root.path();
        policy.auto_commit = true;
        policy.watch_roots = vec![repo.to_string_lossy().into_owned()];

        // --- published path: the spool must be gone afterwards.
        // Do a whole ordinary cycle (capture -> private staging -> finish ->
        // commit) so `retained` is genuinely allocated, not faked.
        std::fs::write(repo.join("file"), b"published content\n").unwrap();
        let baseline = Epoch::capture(repo, 60).await.unwrap();
        let staging = Staging::new(repo, baseline).await.unwrap();
        let retained = staging.directory.clone();
        std::fs::write(repo.join("file"), b"published content\n").unwrap();
        run_index_git(
            repo,
            &["add", "--", "file"],
            60,
            "fixture publish add",
            Some(staging.index()),
        )
        .await
        .unwrap();
        let epoch = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        assert!(epoch.has_intent(), "fixture must produce a candidate");
        assert_eq!(
            epoch.spool_lease.named(),
            Some(retained.as_path()),
            "the epoch must lease the spool it retained"
        );
        let committed = epoch
            .commit(repo, "fixture publishes", &policy, &BTreeSet::new(), None)
            .await
            .unwrap();
        let _ = committed;
        assert!(
            !retained.exists(),
            "a PUBLISHED epoch must release its spool: {} still exists",
            retained.display()
        );
        assert_eq!(
            git(repo, &["show", "HEAD:file"], None)
                .await
                .unwrap()
                .stdout,
            b"published content\n",
            "the release must not disturb the published commit"
        );

        // --- unpublished path, refusal evidence: the spool must survive.
        // A deadline is not a refusal, so an ordinary unpublished spool may now
        // be released when its contents are provably preserved. A payload marked
        // as rejected is evidence, and no proof overrides that.
        std::fs::write(repo.join("file"), b"never published\n").unwrap();
        let baseline = Epoch::capture(repo, 60).await.unwrap();
        let staging = Staging::new(repo, baseline).await.unwrap();
        let marked = staging.directory.clone();
        run_index_git(
            repo,
            &["add", "--", "file"],
            60,
            "fixture unpublished add",
            Some(staging.index()),
        )
        .await
        .unwrap();
        std::fs::write(marked.join("preserve-rejected"), b"rejected payload").unwrap();
        // Expire the deadline so nothing can publish.
        let mut expired = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        expired.deadline = tokio::time::Instant::now();
        let result = expired
            .commit(repo, "must not publish", &policy, &BTreeSet::new(), None)
            .await;
        assert!(result.is_err(), "an expired deadline cannot publish");
        // `commit` consumed `expired`, so assert on the directory the epoch
        // was leasing: the reset above does not clear `spool_lease`.
        assert!(
            marked.exists(),
            "a marked UNPUBLISHED epoch must keep its spool as evidence: {} is gone",
            marked.display()
        );
    }

    #[tokio::test]
    async fn installed_epoch_keeps_proven_identity_and_rejects_late_replacement() {
        let (root, policy) = fixture().await;
        let repo = root.path();
        let (staging, expected_oid) = private_candidate(repo).await;
        let epoch = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        assert_eq!(epoch.snapshot.entries[b"file".as_slice()].oid, expected_oid);
        let retained = epoch
            .retained
            .as_ref()
            .expect("installed candidate retention");
        assert!(retained.join("index").is_file());
        std::fs::write(repo.join("file"), b"late foreign replacement\n").unwrap();
        git(repo, &["add", "--", "file"], None).await.unwrap();
        std::fs::create_dir(repo.join("directory")).unwrap();
        std::fs::write(repo.join("directory/late-child"), b"late child\n").unwrap();
        git(repo, &["add", "--", "directory/late-child"], None)
            .await
            .unwrap();
        let bytes = std::fs::read(repo.join(".git/index")).unwrap();
        let lock = crate::git::IndexLock::acquire(repo).unwrap();
        assert!(epoch.unchanged(repo, &lock).await.is_err());
        assert_eq!(epoch.snapshot.entries[b"file".as_slice()].oid, expected_oid);
        assert!(!epoch
            .snapshot
            .entries
            .contains_key(b"directory/late-child".as_slice()));
        assert_eq!(std::fs::read(repo.join(".git/index")).unwrap(), bytes);
        let pack_index = std::fs::read_dir(retained)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().is_some_and(|ext| ext == "idx"))
            .expect("candidate pack survives late replacement");
        let objects = git(
            repo,
            &["verify-pack", "-v", pack_index.to_str().unwrap()],
            None,
        )
        .await
        .unwrap();
        assert!(String::from_utf8(objects.stdout)
            .unwrap()
            .contains(&expected_oid));
        assert_eq!(
            std::fs::read(repo.join("file")).unwrap(),
            b"late foreign replacement\n"
        );
        assert_eq!(
            std::fs::read(repo.join("directory/late-child")).unwrap(),
            b"late child\n"
        );
    }

    #[tokio::test]
    async fn unpublished_epoch_releases_its_spool_when_contents_are_provably_stored() {
        // A deadline is not a refusal: nothing was rejected, and the next epoch
        // re-stages the same worktree. Retention "for diagnosis" is what let the
        // spools reach ~15 GiB, so an unpublished epoch releases its spool once
        // independently durable recovery preserves the staged content and
        // index, not merely because the main object database has them now.
        let (root, mut policy) = fixture().await;
        let _qualified_fixture = crate::git::allow_reclaim_in_fixture(&root).unwrap();
        let repo = root.path();
        policy.auto_commit = true;
        policy.watch_roots = vec![repo.to_string_lossy().into_owned()];

        std::fs::write(repo.join("file"), b"released but preserved\n").unwrap();
        let baseline = Epoch::capture(repo, 60).await.unwrap();
        let staging = Staging::new(repo, baseline).await.unwrap();
        let released = staging.directory.clone();
        run_index_git(
            repo,
            &["add", "--", "file"],
            60,
            "fixture provable add",
            Some(staging.index()),
        )
        .await
        .unwrap();
        let staged_blob = git(repo, &["hash-object", "--", "file"], None)
            .await
            .unwrap()
            .stdout;
        let staged_blob = String::from_utf8_lossy(&staged_blob).trim().to_string();
        let mut expired = staging
            .finish(repo, &policy, &BTreeSet::new(), false, false)
            .await
            .unwrap();
        let archived_index = std::fs::read(released.join("index")).unwrap();
        let head_before = git(repo, &["rev-parse", "HEAD"], None)
            .await
            .unwrap()
            .stdout;
        expired.deadline = tokio::time::Instant::now();
        let result = expired
            .commit(repo, "must not publish", &policy, &BTreeSet::new(), None)
            .await;
        assert!(result.is_err(), "an expired deadline cannot publish");
        assert!(
            !released.exists(),
            "an UNPUBLISHED epoch with independently durable recovery must \
             release its spool: {} still exists",
            released.display()
        );
        assert!(
            git(repo, &["cat-file", "-e", &staged_blob], None)
                .await
                .unwrap()
                .status
                .success(),
            "releasing the spool must not cost the staged content: {staged_blob} is gone"
        );
        assert_eq!(
            git(repo, &["rev-parse", "HEAD"], None)
                .await
                .unwrap()
                .stdout,
            head_before
        );
        let record = std::fs::read_dir(repo.join(".git/dracon-rescue"))
            .unwrap()
            .filter_map(|entry| {
                let path = entry.ok()?.path();
                let source = std::fs::read(path.join("source.json")).ok()?;
                let source: serde_json::Value = serde_json::from_slice(&source).ok()?;
                (source["spool_path_bytes"]
                    == serde_json::json!(released.as_os_str().as_encoded_bytes()))
                .then_some(path)
            })
            .next()
            .expect("deadline release must leave a source-bound recovery record");
        assert!(record.join("receipt").is_file());
        assert!(record.join("reclaimed.json").is_file());
        assert_eq!(
            std::fs::read(record.join("metadata/index")).unwrap(),
            archived_index
        );
        let store = record.join("store.git");
        assert!(!store.join("objects/info/alternates").exists());
        git(&store, &["gc", "--prune=now"], None).await.unwrap();
        assert_eq!(
            git(&store, &["cat-file", "-p", &staged_blob], None)
                .await
                .unwrap()
                .stdout,
            b"released but preserved\n",
            "deadline recovery must survive ordinary GC without main/spool fallback"
        );
    }
}
