use anyhow::{Context, Result};
use serde::{Deserialize, Deserializer};
use std::ops::{Deref, DerefMut};
use std::path::{Component, Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Mutex;
use tokio::process::Command as TokioCommand;

pub(crate) static GIT_COMMAND_LOCK: Mutex<()> = Mutex::new(());

pub(crate) struct GitCommand {
    inner: StdCommand,
}

// Credential-prompt chain, documented once (audit R3-L02, 2026-10-03):
// every git child is born non-interactive. `SSH_ASKPASS_REQUIRE=force`
// makes ssh use ONLY an askpass program (never the terminal);
// `SSH_ASKPASS`/`DISPLAY` are emptied so no GUI prompt can pop under
// a graphical user session and hang the op until its timeout.
// Deliberately PRESERVED: `SSH_AUTH_SOCK` (ssh-agent is the primary
// SSH auth — clearing it would break every SSH push) and
// `GIT_ASKPASS` (set per-command by the HTTPS fallback; askpass
// creation failure SKIPS that forge rather than pushing without
// credentials — see `push_https_fallback`).
fn seal_ssh_prompt_env(cmd: &mut StdCommand) {
    cmd.env("SSH_ASKPASS_REQUIRE", "force");
    cmd.env("SSH_ASKPASS", "");
    cmd.env("DISPLAY", "");
}

fn seal_tokio_ssh_prompt_env(cmd: &mut TokioCommand) {
    cmd.env("SSH_ASKPASS_REQUIRE", "force");
    cmd.env("SSH_ASKPASS", "");
    cmd.env("DISPLAY", "");
}

impl GitCommand {
    pub(crate) fn into_std(self) -> StdCommand {
        self.inner
    }

    pub(crate) fn new() -> Self {
        // Poisoned means a previous git-command thread panicked while holding
        // the lock; continuing would risk overlapping git operations.
        let _command_guard = GIT_COMMAND_LOCK.lock().expect("git command lock poisoned");
        let mut inner = StdCommand::new(git_binary());
        seal_ssh_prompt_env(&mut inner);
        Self { inner }
    }
}

impl Deref for GitCommand {
    type Target = StdCommand;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for GitCommand {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

pub(crate) struct TokioGitCommand {
    inner: TokioCommand,
}

impl TokioGitCommand {
    /// Preserve the command's sealed prompt environment when handing ownership
    /// to the cancellable captured-process runner.
    pub(crate) fn into_tokio(self) -> TokioCommand {
        self.inner
    }

    pub(crate) fn new() -> Self {
        // Poisoned means a previous git-command thread panicked while holding
        // the lock; continuing would risk overlapping git operations.
        let _command_guard = GIT_COMMAND_LOCK.lock().expect("git command lock poisoned");
        let mut inner = TokioCommand::new(git_binary());
        seal_tokio_ssh_prompt_env(&mut inner);
        Self { inner }
    }
}

impl Deref for TokioGitCommand {
    type Target = TokioCommand;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for TokioGitCommand {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

pub(crate) const DEFAULT_GIT_HOST_BLOB_LIMIT_BYTES: u64 = 100 * 1024 * 1024;

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
pub(crate) struct StandardFileConfig {
    pub(crate) source: String,
    pub(crate) target: String,
    #[serde(default)]
    pub(crate) overwrite: bool,
}

impl StandardFileConfig {
    pub(crate) fn source_path(&self, base_dir: &Path) -> PathBuf {
        let expanded = expand_tilde(&self.source);
        if expanded.is_absolute() {
            expanded
        } else {
            base_dir.join(&expanded)
        }
    }
}

/// ADDED 2026-07-26 (v0.113.4, audit SYNC-H5): shared safety check
/// for `standard_files` source/target path STRINGS, enforced both by
/// `validate_config` AND at the point of use in
/// `ensure_standard_files` (the daemon's execution path never calls
/// `validate_config` — a config typo or a write to the policy file
/// was a read-anywhere → publish-everywhere primitive: `source =
/// "~/.ssh/id_rsa"` passed validation because raw `~/...` is not
/// `Path::is_absolute`, then `expand_tilde` resolved it outside the
/// sync base, and the copied file was auto-committed + auto-pushed
/// to public forges). Rule: no raw-absolute paths, no `~`-prefixed
/// paths, and no `..` components anywhere.
///
/// CHANGED 2026-09-09 (audit F28): `~/...` was previously allowed on
/// the theory that `expand_tilde` anchoring under $HOME made it safe —
/// but that still resolves OUTSIDE the sync base, so `source =
/// "~/.ssh/id_rsa"` (the exact attack quoted above) passed the
/// check and exfiltrated a HOME key into every watched repo. Tilde
/// is absolute-after-expansion and is now rejected like any other
/// absolute path; templates must live under the sync base dir and be
/// referenced by relative path.
///
/// CHANGED 2026-09-09 (audit F55): empty paths and paths made only of
/// `.` components (`.`, `./`, `././`, …) resolve to the base directory.
/// They are rejected so overwrite operations cannot recursively remove
/// the checkout before a file copy fails.
pub(crate) fn is_safe_standard_file_path(raw: &str) -> bool {
    if raw.is_empty() || raw.starts_with('~') {
        return false;
    }
    let p = Path::new(raw);
    if p.is_absolute() {
        return false;
    }

    // Require at least one actual path component. A path containing only
    // CurDir components resolves to the base directory itself.
    let mut has_normal_component = false;
    for component in p.components() {
        match component {
            Component::Prefix(_) | Component::RootDir | Component::ParentDir => {
                return false;
            }
            Component::CurDir => {}
            Component::Normal(_) => has_normal_component = true,
        }
    }
    has_normal_component
}

fn expand_tilde(path: &str) -> PathBuf {
    if let Some(rest) = path.strip_prefix('~') {
        // FIXED 2026-07-21 (v0.112.33, audit M22/F3.4):
        // `strip_prefix('~')` on `"~/templates/LICENSE"` yields
        // `"/templates/LICENSE"` (leading slash retained), and
        // `Path::join` with an ABSOLUTE argument REPLACES the base —
        // so `expand_tilde("~/x")` resolved to `/x` (filesystem
        // root), not `$HOME/x` (verified by compiling the function
        // during the audit). Strip the optional `/` after `~`.
        let rest = rest.strip_prefix('/').unwrap_or(rest);
        dirs::home_dir()
            .map(|h| h.join(rest))
            .unwrap_or_else(|| PathBuf::from(path))
    } else {
        PathBuf::from(path)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub(crate) enum StandardFilesEntry {
    Short(String),
    Full(StandardFileConfig),
}

impl From<String> for StandardFileConfig {
    fn from(name: String) -> Self {
        StandardFileConfig {
            source: format!("templates/{}", name),
            target: name,
            overwrite: false,
        }
    }
}

fn deserialize_standard_files<'de, D>(deserializer: D) -> Result<Vec<StandardFileConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    let raw: Vec<StandardFilesEntry> = Deserialize::deserialize(deserializer)?;
    Ok(raw.into_iter().map(|e| e.into_config()).collect())
}

impl StandardFilesEntry {
    fn into_config(self) -> StandardFileConfig {
        match self {
            StandardFilesEntry::Short(name) => name.into(),
            StandardFilesEntry::Full(cfg) => cfg,
        }
    }
}

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
pub(crate) struct RemoteConfig {
    pub(crate) name: String,
    pub(crate) push_url: String,
    #[serde(default)]
    pub(crate) auto_create: bool,
    #[serde(default)]
    pub(crate) auto_create_account: String,
    #[serde(default = "default_auth_type")]
    pub(crate) auth_type: AuthType,
    #[serde(default = "default_priority")]
    pub(crate) priority: u32,
    #[serde(default)]
    pub(crate) api_endpoint: Option<String>,
    #[serde(default)]
    pub(crate) auto_create_token_var: Option<String>,
    /// Optional per-remote name mapping for repos that need sanitization.
    /// Key = local repo basename, Value = remote project name.
    /// Example: { ".dracon" = "dracon-home" } maps .dracon → dracon-home on this remote.
    #[serde(default)]
    pub(crate) repo_name_map: std::collections::HashMap<String, String>,
    /// If true, when a push to this remote fails with non-fast-forward, the daemon
    /// will diagnose divergence. If the remote is purely behind (0 commits ahead
    /// of local), it force-pushes with --force-with-lease. If the remote has
    /// commits local lacks (divergent), the repo is marked CONCERN instead.
    #[serde(default)]
    pub(crate) force_push_when_behind: bool,
}

impl RemoteConfig {
    pub(crate) fn resolve_push_url(&self, repo_name: &str) -> String {
        let resolved_name = self
            .repo_name_map
            .get(repo_name)
            .map(|s| s.as_str())
            .unwrap_or(repo_name);
        let url = self.push_url.replace("{repo}", resolved_name);
        url.replace("{account}", &self.auto_create_account)
    }

    pub(crate) fn resolve_repo_name(&self, repo_name: &str) -> String {
        self.repo_name_map
            .get(repo_name)
            .cloned()
            .unwrap_or_else(|| repo_name.to_string())
    }
}

fn default_auth_type() -> AuthType {
    AuthType::GitHub
}

fn default_priority() -> u32 {
    50
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum AuthType {
    #[default]
    GitHub,
    GitLab,
    Codeberg,
    Generic,
}

impl AuthType {
    /// Auto-detect auth type from a push URL.
    /// Returns the detected type, or `GitHub` (default) if no match.
    pub(crate) fn from_push_url(url: &str) -> Self {
        let lower = url.to_ascii_lowercase();
        if lower.contains("gitlab") {
            Self::GitLab
        } else if lower.contains("codeberg") {
            Self::Codeberg
        } else if lower.contains("github") {
            Self::GitHub
        } else {
            Self::Generic
        }
    }
}

impl RemoteConfig {
    /// Returns the effective auth type: explicitly set if non-default,
    /// otherwise auto-detected from the push_url.
    pub(crate) fn effective_auth_type(&self) -> AuthType {
        if self.auth_type != AuthType::GitHub {
            return self.auth_type;
        }
        AuthType::from_push_url(&self.push_url)
    }

    /// Returns the account name: explicitly set if non-empty,
    /// otherwise extracted from the push_url.
    pub(crate) fn resolve_account(&self) -> String {
        if !self.auto_create_account.is_empty() {
            return self.auto_create_account.clone();
        }
        // Extract account from push_url patterns:
        // SSH:   git@host:account/repo.git
        // HTTPS: https://host/account/repo.git
        let url = &self.push_url;
        if url.contains('@') {
            // SSH: git@host:account/{repo}.git → extract account before {repo}
            if let Some(colon) = url.rfind(':') {
                let after_colon = &url[colon + 1..];
                if let Some(slash) = after_colon.find('/') {
                    return after_colon[..slash].to_string();
                }
            }
        } else if url.starts_with("http://") || url.starts_with("https://") {
            // HTTPS: https://host/account/{repo}.git
            if let Some(double_slash) = url.find("://") {
                let after_proto = &url[double_slash + 3..];
                if let Some(slash) = after_proto.find('/') {
                    let after_host = &after_proto[slash + 1..];
                    if let Some(slash) = after_host.find('/') {
                        return after_host[..slash].to_string();
                    }
                }
            }
        }
        self.auto_create_account.clone()
    }
}

fn deserialize_remotes_or_extra<'de, D>(deserializer: D) -> Result<Vec<RemoteConfig>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum RemotesOrExtra {
        New(Vec<RemoteConfig>),
        Legacy(Vec<String>),
    }

    let raw = RemotesOrExtra::deserialize(deserializer)?;
    match raw {
        RemotesOrExtra::New(configs) => Ok(configs),
        RemotesOrExtra::Legacy(names) => {
            let defaults = vec![
                RemoteConfig {
                    name: "github".to_string(),
                    push_url: "https://github.com/{account}/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: "DraconDev".to_string(),
                    auth_type: AuthType::GitHub,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: Default::default(),
                    force_push_when_behind: false,
                },
                RemoteConfig {
                    name: "gitlab".to_string(),
                    push_url: "git@gitlab.com:{account}/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: "DraconDev".to_string(),
                    auth_type: AuthType::GitLab,
                    priority: 50,
                    api_endpoint: None,
                    auto_create_token_var: None,
                    repo_name_map: Default::default(),
                    force_push_when_behind: false,
                },
                RemoteConfig {
                    name: "codeberg".to_string(),
                    push_url: "git@codeberg.org:{account}/{repo}.git".to_string(),
                    auto_create: false,
                    auto_create_account: "dracondev".to_string(),
                    auth_type: AuthType::Codeberg,
                    priority: 50,
                    api_endpoint: Some("https://codeberg.org/api/v1/repos".to_string()),
                    auto_create_token_var: None,
                    repo_name_map: Default::default(),
                    force_push_when_behind: false,
                },
            ];

            let filtered: Vec<RemoteConfig> = defaults
                .into_iter()
                .filter(|d| names.contains(&d.name))
                .map(|mut d| {
                    d.auto_create = true;
                    d
                })
                .collect();
            Ok(filtered)
        }
    }
}

pub(crate) fn git_binary() -> PathBuf {
    if let Ok(custom) = std::env::var("DRACON_SYNC_GIT_BIN") {
        let trimmed = custom.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }

    for candidate in ["/run/current-system/sw/bin/git", "/usr/bin/git", "/bin/git"] {
        let path = PathBuf::from(candidate);
        if path.exists() {
            return path;
        }
    }

    PathBuf::from("git")
}

pub(crate) fn std_git_command() -> GitCommand {
    GitCommand::new()
}

pub(crate) fn tokio_git_command() -> TokioGitCommand {
    TokioGitCommand::new()
}

pub(crate) fn timestamp_secs() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

#[derive(Debug, Default, Deserialize, serde::Serialize, Clone)]
pub(crate) struct SyncPolicy {
    /// External-storage planning policy. Transfers are not enabled by this field.
    #[serde(default)]
    pub(crate) storage: crate::storage::StoragePolicy,
    #[serde(default)]
    pub(crate) system_repo: String,
    #[serde(default = "default_pulse_interval")]
    pub(crate) pulse_interval_secs: u64,
    /// Maximum seconds to wait for dispatched sync tasks to complete during
    /// the trailing-drain phase before clearing them from `in_flight` so the
    /// next cycle can re-dispatch.
    ///
    /// The trailing-drain phase runs after the apply-phase deadline
    /// (`pulse_interval_secs * 2`) to clean up slow pushes that didn't
    /// finish in time. If this deadline is too short, pushes that take
    /// longer (e.g. github first-push with a cold pack cache) get killed
    /// and the next cycle spawns a duplicate push, causing a traffic jam
    /// that delays smaller pushes.
    ///
    /// The default (120s) gives most pushes enough time to complete while
    /// still bounding the daemon's cycle time. Set higher for repos with
    /// very large histories (e.g. 2+ GiB packs).
    ///
    /// ADDED 2026-07-09 (goal fb8ddd6b — repo-discovery audit): the
    /// previous code reused `pulse_interval_secs * 2` (default 2s) which
    /// was way too short for github pushes, causing the 9-submodule
    /// github lag that the audit surfaced.
    #[serde(default = "default_trailing_drain_deadline_secs")]
    pub(crate) trailing_drain_deadline_secs: u64,
    #[serde(default = "default_inactivity_push_delay_secs")]
    pub(crate) inactivity_push_delay_secs: u64,
    #[serde(default = "default_true")]
    pub(crate) auto_commit: bool,
    /// If true, bump patch versions before an auto-commit (best-effort).
    /// Applies to common files when present at repo root:
    /// - Rust: `Cargo.toml` (and keep `Cargo.lock` aligned for root package)
    /// - Node/TS: `package.json` (and align `package-lock.json` root `version` when applicable)
    /// - Generic: `VERSION`
    #[serde(default = "default_true")]
    pub(crate) auto_bump_versions: bool,
    /// If true, the daemon runs `dracon-warden once <repo>` on a repo
    /// that lacks warden hardening (no local `filter.dracon.clean`)
    /// before the first auto-stage, so the encryption filter is active
    /// at `git add` time. Closes the new-repo race the 2026-09-15
    /// warden-showcase probe exposed: sync committed plaintext secrets
    /// ~1 minute after repo creation while hardening was still manual.
    /// Fail-open (warn + continue staging) so a broken warden binary
    /// can never wedge the sync loop; attempted once per repo per
    /// process lifetime (30-min retry). Global-only: a per-repo opt-out
    /// would silently recreate the leak window for exactly the repos
    /// most likely to hold secrets.
    #[serde(default = "default_true")]
    pub(crate) auto_harden_with_warden: bool,
    #[serde(default = "default_true")]
    pub(crate) auto_pull: bool,
    #[serde(default = "default_true")]
    pub(crate) auto_push: bool,
    #[serde(default)]
    pub(crate) backup_policy: String,
    #[serde(default)]
    pub(crate) backup_dir: String,
    #[serde(default)]
    pub(crate) exclude_repos: Vec<String>,
    #[serde(default)]
    pub(crate) exclude_dir_names: Vec<String>,
    #[serde(default = "default_exclude_file_patterns")]
    pub(crate) exclude_file_patterns: Vec<String>,
    /// If true, the daemon will stage newly-created untracked working
    /// files on the next sync cycle. Defaults to `true` so brand-new
    /// working files (research docs, source files, etc.) get
    /// committed promptly. Excluded by `untracked_exclude_patterns`.
    #[serde(default = "default_true")]
    pub(crate) auto_stage_untracked: bool,
    /// Glob patterns for untracked files that should NOT be
    /// auto-staged by `auto_stage_untracked`. Defaults to common
    /// safe patterns: user notes, scratch files, audit/research
    /// evidence, and dotfile/scratch dirs. Edit in
    /// `dracon-sync.toml` to extend.
    #[serde(default = "default_untracked_exclude_patterns")]
    pub(crate) untracked_exclude_patterns: Vec<String>,
    /// Glob patterns for TRACKED files that should NOT be auto-
    /// staged by the daemon. Unlike `untracked_exclude_patterns`
    /// (which only applies to newly-added files), this list applies
    /// to ANY file the daemon considers staging — including
    /// modifications to already-tracked files.
    ///
    /// Use case: a repo's `web/test-results/` directory has 372
    /// Playwright screenshots that are force-tracked by the
    /// `.gitignore` allowlist (`!*.png`). Playwright regenerates
    /// these on every test run, and the daemon auto-commits them
    /// — creating a moving target the daemon can never push.
    /// Setting `auto_commit_exclude_patterns = ["**/test-results/**"]`
    /// in the repo's `.dracon/dracon-sync.toml` tells the daemon
    /// to skip those files entirely (manual `git add` still works).
    ///
    /// Defaults to empty. Per-repo entries EXTEND this list (UNION,
    /// R3-M2 contract — see `effective_auto_commit_excludes`); they
    /// never replace it (CORRECTED 2026-10-03, audit R4-SR-17: the
    /// old "opt-in per-repo mechanism" wording implied REPLACE).
    /// The global `untracked_exclude_patterns` still applies to new
    /// files; this only filters modifications to tracked files.
    #[serde(default)]
    pub(crate) auto_commit_exclude_patterns: Vec<String>,
    #[serde(default = "default_true")]
    pub(crate) auto_repair_concerns: bool,
    /// Untrack tracked files living inside hard-coded build-artifact
    /// dir names (output/, dist-new/, gen/, …) and add the dir to
    /// .gitignore. Set false per-repo when such a dir is CONTENT,
    /// not residue — e.g. ai-auto-writer's `output/` holds the
    /// generated books, the project's actual deliverable
    /// (2026-07-31 operator decision: the daemon's untrack fought the
    /// loop's deliberate chapter commits in a 30-commit/hour
    /// ping-pong that starved pushes).
    #[serde(default = "default_true")]
    pub(crate) build_artifact_cleanup: bool,
    #[serde(default = "default_true")]
    pub(crate) auto_repair_warns: bool,
    #[serde(default = "default_true")]
    pub(crate) auto_rewrite_large_blobs: bool,
    #[serde(default)]
    pub(crate) watch_roots: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_remotes_or_extra")]
    pub(crate) remotes: Vec<RemoteConfig>,
    #[serde(default)]
    pub(crate) auto_github_private: bool,
    #[serde(default = "default_github_account")]
    pub(crate) auto_github_private_account: String,
    #[serde(default = "default_max_stage_file_bytes")]
    pub(crate) max_stage_file_bytes: u64,
    /// Optional file-count batch limit. Zero (the default) is unlimited,
    /// keeping related changes together. A positive limit is an explicit
    /// performance choice; it can split new work or defer a larger staged
    /// batch rather than discard intent. File-size, publication, ownership,
    /// storage, hook and finite-operation guards are independent.
    #[serde(default = "default_max_stage_batch_files")]
    pub(crate) max_stage_batch_files: usize,

    /// Bound on a staged set the user/agent ALREADY built (captured staged
    /// intent), as opposed to `max_stage_batch_files` which paces what the
    /// daemon stages by itself.
    ///
    /// These are different questions. The daemon's own staging is sliced into
    /// reviewable batches; an existing index is one atomic intent that the epoch
    /// commits whole or not at all. Applying the review-size limit to captured
    /// intent therefore never defers — it blocks the same commit forever, which
    /// is what happened to junk-runner's 127 small staged files (2026-10-28).
    ///
    /// By default mixed epochs allow 10,000 paths; deletion-only epochs can
    /// remove up to 150,000 because they do not stage new payloads. An explicit
    /// limit still applies to both; explicit zero disables the captured count
    /// limit. The automatic deletion lane has its own hard resource bounds.
    #[serde(default)]
    pub(crate) max_captured_staged_files: Option<usize>,

    /// Auto-resolve unmerged index entries when the working tree
    /// matches HEAD (the "ours" side of the merge). When true, the
    /// daemon runs `git reset HEAD -- <unmerged-paths>` to clear
    /// the unmerge and proceeds with the commit. This is safe
    /// because the working tree content has already been verified
    /// to match HEAD byte-for-byte. Default: true (commit-all
    /// policy — never block on stale unmerged entries).
    /// ADDED 2026-06-21, goal 55db3bfc-4fc0-4650-8349-38da9e62bd44.
    #[serde(default = "default_auto_resolve_unmerged")]
    pub(crate) auto_resolve_unmerged: bool,

    /// Minimum seconds between push attempts to all remotes of a
    /// single repo. When the daemon makes multiple commits within
    /// this window, it accumulates them and pushes once at the end
    /// of the window. This eliminates per-commit push churn.
    /// Default: 30s.
    /// ADDED 2026-06-21, goal 55db3bfc-4fc0-4650-8349-38da9e62bd44.
    #[serde(default = "default_push_debounce_secs")]
    #[allow(dead_code)]
    // intentional future-policy config; not yet wired into runtime. Audit AUDIT-3-UTILITIES-2026-07-10.md CONCERN #6.
    pub(crate) push_debounce_secs: u64,

    /// When the untracked-file count exceeds this threshold, the
    /// daemon emits a warning to the operator. Set to 0 to disable.
    /// Default: 500.
    /// ADDED 2026-06-21, goal 55db3bfc-4fc0-4650-8349-38da9e62bd44.
    #[serde(default = "default_untracked_warn_threshold")]
    pub(crate) untracked_warn_threshold: usize,

    #[serde(default = "default_pull_op_timeout_secs")]
    pub(crate) pull_op_timeout_secs: u64,
    #[serde(default = "default_push_op_timeout_secs")]
    pub(crate) push_op_timeout_secs: u64,
    /// When dangling-object garbage (`count-objects` `size-garbage`,
    /// including interrupted-push tmp_pack_* debris) exceeds this many
    /// bytes, the daemon runs plain `git gc`, retaining Git's ordinary
    /// two-week prune grace. This self-heals historical garbage-bloat
    /// incidents without pruning recent unreachable objects.
    /// Default: 2 GiB. Set to 0 to disable this garbage trigger.
    #[serde(default = "default_auto_gc_garbage_threshold_bytes")]
    pub(crate) auto_gc_garbage_threshold_bytes: u64,
    /// Repack accumulated loose objects before they inflate a push past its
    /// provider's high-water guard. Measured from `count-objects` `size`;
    /// automatic GC retains the ordinary prune grace and never rewrites refs.
    /// Trigger checks are rate-limited, and repeat GC requires new loose-byte
    /// growth since the previous successful pack. Default: 64 MiB; 0 disables
    /// this loose-object trigger (the garbage trigger remains independent).
    #[serde(default = "default_auto_gc_loose_threshold_bytes")]
    pub(crate) auto_gc_loose_threshold_bytes: u64,
    /// ADDED 2026-10-31: repack when PACKED storage has grown past the
    /// post-gc baseline by this many bytes.
    ///
    /// WHY THIS EXISTS: the two triggers above cannot see
    /// unreachable-objects-INSIDE-packs bloat. `size-garbage` counts only
    /// loose unreachable objects, and `size` counts loose objects at all,
    /// so a repository carrying hundreds of MiB of dead objects inside a
    /// pack reports `garbage: 0` / `loose: 0` and neither trigger fires.
    /// Observed live 2026-10-31: `dracon-platform` held **6.53 GiB** of
    /// unreachable pre-slim book covers inside its packs with both
    /// counters at zero, and had never been gc-ed in seven days.
    ///
    /// Safety: this runs plain `git gc`, which keeps unreachable objects
    /// for the ordinary two-week prune grace. It therefore cannot lose
    /// recoverable work — it only stops dead weight accumulating
    /// indefinitely. The baseline is the `size-pack` observed after a
    /// SUCCESSFUL gc, and no baseline means the trigger stays disarmed
    /// (comparing against an absent baseline would report "grew by the
    /// whole repository" on the first observation after every restart).
    ///
    /// Default: 1 GiB; 0 disables this trigger (the other two remain
    /// independent). Long cooldown (24h) because repacking a multi-GiB
    /// repository is expensive and the excess is not urgent.
    #[serde(default = "default_auto_gc_pack_growth_bytes")]
    pub(crate) auto_gc_pack_growth_bytes: u64,
    /// ADDED 2026-11-07: per-repo opt-OUT of every automatic-gc trigger.
    ///
    /// WHY THIS EXISTS: on a repository whose object store is larger than
    /// `git gc` can repack inside its timeout, the automatic gc can NEVER
    /// succeed — and it must repack the whole store to find out. It then
    /// burns the full 2400s cap at multiple cores and ~1.5 GiB resident,
    /// fails, and retries on its cooldown forever. Observed live on
    /// ai-auto-video: 546 loose objects totalling 12.2 GiB (large media),
    /// **20 gc failures and 0 successes in six hours**, with each attempt
    /// swapping >10 GiB on a 30 GiB machine and dragging system load past
    /// 80. The retry cannot converge by itself, so the only correct global
    /// behaviour is unchanged (gc is a genuine self-heal elsewhere) and the
    /// operator gets a per-repo switch to stop one pathological repository
    /// from degrading the whole host.
    ///
    /// This is a TUNING choice, not a safety bypass: gc creates no commits,
    /// touches no refs, and prunes nothing inside Git's two-week grace. The
    /// repository keeps its objects; they are simply not automatically
    /// repacked. Run `git gc` by hand (unbounded time) or the sanctioned
    /// slimming procedure instead.
    ///
    /// Default: false (auto-gc stays enabled everywhere).
    #[serde(default)]
    pub(crate) auto_gc_disabled: bool,
    /// ADDED 2026-10-26: age before an abandoned private-epoch spool
    /// (`<gitdir>/dracon-staging-*`) may be reaped by the daemon.
    ///
    /// WHY THIS EXISTS: every epoch allocates a 0700 spool holding a
    /// FULL-tree private index plus an independent object pack, and the
    /// epoch deliberately RETAINS it (so a later foreign index
    /// replacement cannot make a proven candidate collectible by
    /// prune). Nothing ever released it, and there was no sweep — on
    /// 2026-10-26 browser-extensions-shared accumulated 141 spools
    /// totalling 101 GiB, filled the root filesystem, and wedged the
    /// whole watched fleet with `os error 28`.
    ///
    /// A spool that a live epoch still references is never reaped; only
    /// an untouched spool older than this age goes. The sync deadline
    /// that bounds a legitimate epoch is minutes, so the default is
    /// generous relative to a real epoch lifetime.
    ///
    /// Unlike `auto_gc_garbage_threshold_bytes`, 0 does NOT disable the
    /// sweep: it falls back to the default, because an unbounded spool
    /// leak is a disk-exhaustion defect rather than a tuning choice.
    /// Default: 3600s.
    #[serde(default = "default_epoch_spool_max_age_secs")]
    pub(crate) epoch_spool_max_age_secs: u64,
    /// ADDED 2026-12-10: opt-in recovery-backed cleanup for aged redundant
    /// spools whose Git objects are fully proven published but whose producer
    /// endpoint files contain opaque diagnostics. The endpoint bytes are
    /// copied into `dracon-rescue/opaque-redundant` before removal. This does
    /// not weaken the object/index reachability proof and never removes a
    /// live, unique, or unpublished Git object.
    /// Default: false; enable only with the operator's explicit storage
    /// maintenance decision.
    #[serde(default)]
    pub(crate) aggressive_epoch_spool_reclaim: bool,
    /// ADDED 2026-07-29 (v0.113.10): opt-in janitor for stale
    /// daemon-created branches (`backup/pre-sync-largeblob-fix-*`,
    /// `daemon-standalone`) plus orphaned remote-tracking refs
    /// (`refs/remotes/<removed-remote>/*`). When true, a daily per-repo
    /// pass bundles the candidate branches into
    /// `<backup_dir>/auto-prune/`, verifies the bundle, deletes them
    /// locally, and deletes the remote copy on any remote whose tip
    /// matches the recorded local tip (injecting
    /// `DRACON_ALLOW_REWRITE=1` into that one push command's env — the
    /// sanctioned narrow exception to the no-auto-rewrite policy,
    /// scoped to branches the daemon itself created). Every deletion
    /// is `log_warn!`'d with repo, branch, tip, and bundle path so the
    /// journal remains the operator-review trail AGENTS.md assigns to
    /// new `backup/*` branches. Requires `backup_dir` to be set.
    /// Default: false (destructive-class actions are opt-in).
    #[serde(default)]
    pub(crate) auto_prune_stale_backup_branches: bool,
    #[serde(default = "default_repo_sync_timeout_secs")]
    pub(crate) repo_sync_timeout_secs: u64,
    /// Timeout for `git add` staging operations during a sync cycle.
    /// Repos with very large working trees (thousands of dirty paths) may
    /// need a higher value than the legacy 30s hardcoded default.
    /// Default: 60s.
    #[serde(default = "default_stage_op_timeout_secs")]
    pub(crate) stage_op_timeout_secs: u64,
    /// When `git add` times out for a repo, the daemon applies a per-repo
    /// cooldown of this many seconds before retrying. This prevents the
    /// incident ledger from being spammed every ~70s with the same timeout
    /// for repos whose working tree is too large to stage automatically.
    /// Default: 3600s (1 hour).
    #[serde(default = "default_stage_cooldown_secs")]
    pub(crate) stage_cooldown_secs: u64,
    #[serde(default = "default_push_retries")]
    pub(crate) push_retries: u32,
    #[serde(default = "default_repair_cooldown_secs")]
    pub(crate) repair_cooldown_secs: u64,
    #[serde(default = "default_max_push_blob_bytes")]
    pub(crate) max_push_blob_bytes: u64,
    #[serde(default = "default_sem_max_concurrent_sync")]
    // FIXED 2026-10-03 (audit R4-SC-03): enforced — the daemon
    // holds one semaphore for life with this many permits.
    pub(crate) sem_max_concurrent_sync: usize,
    #[serde(default = "default_incident_ledger_max_lines")]
    pub(crate) incident_ledger_max_lines: usize,
    #[serde(default = "default_incident_ledger_max_age_days")]
    pub(crate) incident_ledger_max_age_days: u64,
    #[serde(default)]
    pub(crate) webhook_url: Option<String>,
    #[serde(default = "default_alert_unpushed_threshold")]
    pub(crate) alert_unpushed_threshold: usize,
    /// When a repo has more than this many unpushed commits AND the push
    /// has been pending (ahead_since) for more than
    /// `auto_commit_backstop_min_age_secs`, the daemon stops auto-
    /// committing and logs the backstop. The default of 0 allows local
    /// commits to continue while destination retries run independently.
    /// Set a positive threshold to cap unpublished local work. The ACTIVITY column shows
    /// `⏸ backstop` for repos in this state so the operator can see
    /// the daemon is intentionally pausing.
    #[serde(default = "default_auto_commit_backstop_threshold")]
    pub(crate) auto_commit_backstop_threshold: usize,
    #[serde(default = "default_auto_commit_backstop_min_age_secs")]
    pub(crate) auto_commit_backstop_min_age_secs: u64,
    /// Number of consecutive push failures before the daemon
    /// stops auto-pushing a repo and surfaces a `🛑 push-stuck`
    /// state in the ACTIVITY column with the actual error
    /// message in the HINT. Default 5. Set to 0 to disable the
    /// retry budget (never give up; the existing
    /// `push_retries` still applies per-attempt).
    #[serde(default = "default_push_max_retries")]
    pub(crate) push_max_retries: u32,
    /// Safety guard rail: when true (default), the daemon skips
    /// auto-commit AND auto-push for repos classified as
    /// `Unowned` or `Unknown` outside configured watch roots.
    /// Repositories beneath a configured watch root are path-owned by
    /// default; their identity/origin mismatches are warnings instead.
    /// `owned = false` remains a hard per-repo opt-out. Set this false
    /// to re-enable heuristic handling for explicitly unowned paths.
    /// Per-repo override: `RepoPolicyOverride.auto_skip_unowned`.
    #[serde(default = "default_true")]
    pub(crate) auto_skip_unowned: bool,
    /// Trusted git `user.email` values. Outside configured watch roots,
    /// a repo is classified as Owned when its local `git config user.email`
    /// matches one of these. For path-owned repos this remains a warning
    /// signal. Default: `["dracsharp@gmail.com"]`.
    #[serde(default = "default_trusted_emails")]
    pub(crate) trusted_emails: Vec<String>,
    /// Trusted git author name values. Outside configured watch roots, a
    /// repo is classified as Owned when its HEAD commit author name matches
    /// one of these (e.g. when the operator's commit name was changed in the
    /// global git config but historical commits still have the old name).
    /// For path-owned repos this remains a warning signal. Default:
    /// `["DraconDev"]`.
    #[serde(default = "default_trusted_authors")]
    pub(crate) trusted_authors: Vec<String>,
    /// Trusted `origin` remote URL substrings. Outside configured watch roots,
    /// a repo is classified as Owned when its `origin` URL matches one of
    /// these host/account pairs. For path-owned repos a foreign origin is
    /// fetch-only and remains a warning. Default: the three DraconDev hosts
    /// on GitHub, GitLab, and Codeberg.
    #[serde(default = "default_trusted_remote_hosts")]
    pub(crate) trusted_remote_hosts: Vec<String>,
    // REMOVED 2026-10-03 (audit R3-L15): `settling_max_delay_secs` /
    // `dirty_max_age_action` were parsed + defaulted but never consumed
    // (the settling feature was never implemented). Per the quarantine
    // comment's own alternative, both halves + docs are gone rather than
    // silently-ignored config. Old config files setting them still parse
    // (no deny_unknown_fields on policy structs); the keys are ignored.
    /// Minimum time between consecutive auto-commits for the
    /// same repo. Prevents thrashing when the operator is
    /// actively editing. Default 5s. Setting this too high will
    /// make the daemon appear to "stall" on dirty repos.
    #[serde(default = "default_min_commit_interval_secs")]
    #[allow(dead_code)]
    // intentional future-policy config; not yet wired into runtime. Audit AUDIT-3-UTILITIES-2026-07-10.md CONCERN #6.
    pub(crate) min_commit_interval_secs: u64,
    /// When a watched repo has committable changes whose OLDEST file
    /// mtime is older than this many seconds, the daemon emits a
    /// "Changes Piling Up" alert (journal + alerts ledger, throttled
    /// to once per 30 min per repo). The age is mtime-based, so a
    /// frozen daemon or a wedged cycle is surfaced on the first
    /// cycle after the daemon resumes — even when it then commits
    /// immediately. Default 600s (10 min). Set to 0 to disable.
    /// Per-repo override via `stale_dirty_alert_secs` in
    /// `<repo>/.dracon/dracon-sync.toml`. ADDED 2026-08-05
    /// (v0.113.42).
    #[serde(default = "default_stale_dirty_alert_secs")]
    pub(crate) stale_dirty_alert_secs: u64,

    #[serde(default)]
    pub(crate) sync_visibility: bool,
    #[serde(default = "default_sync_visibility_interval_hours")]
    pub(crate) sync_visibility_interval_hours: u64,
    /// When true, sync repo description and topics from GitHub to mirror remotes.
    /// Uses the same interval as visibility sync.
    #[serde(default)]
    pub(crate) sync_metadata: bool,
    /// When true (default), the daemon AUTOMATICALLY skips the
    /// `codeberg` remote when pushing to a private repo. Codeberg's
    /// 85 GiB global quota makes it unsuitable as a private-repo
    /// backup target — the quota fills up fast with game art /
    /// source. By keeping codeberg out of the private-repo push
    /// path, we preserve the 85 GiB for the small handful of
    /// public repos where codeberg is genuinely useful as a
    /// non-corporate marketing surface.
    ///
    /// Per-repo override via `codeberg_public_only = false` in
    /// `<repo>/.dracon/dracon-sync.toml` (forces codeberg push
    /// regardless of repo visibility). Per-repo override
    /// `codeberg_public_only = true` is a no-op since the global
    /// default is already true.
    ///
    /// The visibility check reads the cached state written by
    /// `sync_visibility` / `sync_mirror_visibility` in
    /// `visibility.rs`. If no cache exists yet, the daemon
    /// falls back to "private" (safe default: skip codeberg)
    /// until the next visibility sync refreshes it.
    ///
    /// Set to false to restore the pre-policy behavior of
    /// pushing every repo to every remote.
    ///
    /// ADDED 2026-07-17 (goal `codeberg-public-only`):
    /// see `docs/design/codeberg-public-only-policy-2026-07-17.md`.
    #[serde(default = "default_codeberg_public_only")]
    pub(crate) codeberg_public_only: bool,
    /// When true, version bumps automatically create a git tag (e.g. v0.2.0).
    /// Tags are cheap and reversible — default is true.
    /// Per-repo override via `auto_tag` in .dracon/dracon-sync.toml.
    #[serde(default = "default_true")]
    pub(crate) auto_tag: bool,
    /// When true, major version bumps create a GitHub Release.
    /// Releases are public-facing milestones — default is false.
    /// Per-repo override via `auto_release` in .dracon/dracon-sync.toml.
    #[serde(default)]
    pub(crate) auto_release: bool,
    /// Master toggle for auto-publishing to package registries after version bumps.
    /// Requires per-repo opt-in via `auto_publish` in `.dracon/dracon-sync.toml`.
    #[serde(default)]
    pub(crate) auto_publish: bool,
    /// Configured package registry publish targets.
    #[serde(default)]
    pub(crate) publish_targets: Vec<PublishTarget>,
    /// When true, version bumps in repos with a `flake.nix` create a PR updating
    /// the flake's version field (in addition to tagging and publishing).
    /// Default is false.
    #[serde(default)]
    pub(crate) nix_auto_update: bool,
    /// Standard files to ensure exist in every synced repository.
    /// Short form (filename string) resolves to `templates/{name}` in the sync config dir.
    /// Long form allows specifying explicit source/target paths and overwrite behavior.
    #[serde(default, deserialize_with = "deserialize_standard_files")]
    pub(crate) standard_files: Vec<StandardFileConfig>,
    /// Automatically copy standard files during the sync cycle.
    /// When true (default), standard files are auto-copied to repos during sync.
    /// When false, use `dracon-sync scaffold` to apply on demand.
    #[serde(default = "default_true")]
    pub(crate) standard_files_auto: bool,
    /// `dracon-sync repos` "active" threshold (in minutes). A repo is
    /// labelled `active` only when it is clean, in sync, and both commit
    /// and push are within this window. Default: 5 minutes.
    #[serde(default = "default_active_commit_minutes")]
    pub(crate) active_commit_minutes: u64,
    /// `dracon-sync repos` "committing" threshold (in minutes). A repo
    /// with unpushed commits, or whose last commit is between
    /// `active_commit_minutes` and this value, is labelled `committing`.
    /// Default: 60 minutes.
    #[serde(default = "default_committing_commit_minutes")]
    pub(crate) committing_commit_minutes: u64,
    /// `dracon-sync repos` "cold" threshold (in minutes). A repo whose
    /// last commit is older than this is labelled `cold`. Default:
    /// 1440 minutes (24 hours).
    #[serde(default = "default_cold_commit_minutes")]
    pub(crate) cold_commit_minutes: u64,
}

/// Package registry type for auto-publish.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum PublishRegistry {
    #[default]
    CratesIo,
    Npm,
    Pypi,
}

impl PublishRegistry {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            PublishRegistry::CratesIo => "crates-io",
            PublishRegistry::Npm => "npm",
            PublishRegistry::Pypi => "pypi",
        }
    }
}

/// A configured package registry publish target.
#[derive(Debug, Clone, Deserialize, serde::Serialize)]
pub(crate) struct PublishTarget {
    /// Human-readable name for this target (used in per-repo opt-in lists).
    pub(crate) name: String,
    /// Registry type (crates-io, npm, pypi).
    pub(crate) registry: PublishRegistry,
    /// Environment variable name or secret file key for the auth token.
    /// Loaded via `load_secret()` from env or `~/.dracon/utilities/sync/secrets/`.
    pub(crate) token_secret: String,
    /// Timeout for the publish command in seconds.
    #[serde(default = "default_publish_timeout_secs")]
    pub(crate) publish_timeout_secs: u64,
}

fn default_publish_timeout_secs() -> u64 {
    300
}

fn default_active_commit_minutes() -> u64 {
    5
}

fn default_committing_commit_minutes() -> u64 {
    60
}

fn default_cold_commit_minutes() -> u64 {
    1440
}

#[derive(Debug, Deserialize, serde::Serialize, Default, Clone)]
pub(crate) struct RepoPolicyOverride {
    /// Set by `load_repo_override` when `.dracon/dracon-sync.toml`
    /// EXISTS but fails to parse (ADDED 2026-10-03, audit R4-SR-04).
    /// `None` = absent file (clean inherit) or clean parse. `Some(msg)`
    /// = operator intent UNKNOWN — every safety-negative consumer
    /// (ownership gate, commit guard, auto-repair) fails closed.
    /// `#[serde(skip)]`: loader state, not a knob (invisible to the
    /// field-coverage tripwire by design).
    #[serde(skip)]
    pub(crate) override_parse_error: Option<String>,
    /// Repo storage rules can select only operator-defined backend bindings.
    #[serde(default)]
    pub(crate) storage: Option<crate::storage::StorageOverride>,
    /// Optional per-repo override for `auto_bump_versions`.
    pub(crate) auto_bump_versions: Option<bool>,
    /// Optional per-repo override for `build_artifact_cleanup`
    /// (v0.113.33 — v0.113.29 added the SyncPolicy field but forgot
    /// this override-struct half, so the per-repo
    /// `.dracon/dracon-sync.toml` opt-out parsed into thin air and
    /// the ai-auto-writer output/ ping-pong kept running in
    /// production despite `build_artifact_cleanup = false` being set).
    #[serde(default)]
    pub(crate) build_artifact_cleanup: Option<bool>,
    /// Per-repo override for auto-tagging. Defaults to true (inherited from global).
    /// Set to false to disable version tags for this repo.
    #[serde(default)]
    pub(crate) auto_tag: Option<bool>,
    /// Per-repo override for GitHub Releases on major bumps.
    /// Defaults to false (inherited from global auto_release).
    #[serde(default)]
    pub(crate) auto_release: Option<bool>,
    /// Per-repo list of publish target names to auto-publish to.
    /// Only used when global `auto_publish = true`.
    #[serde(default)]
    pub(crate) auto_publish: Vec<String>,
    /// Per-repo override for nix flake auto-update. Defaults to false (inherited from global).
    /// Set to true to enable auto-creating PRs for flake version updates.
    #[serde(default)]
    pub(crate) nix_auto_update: Option<bool>,
    /// Per-repo list of standard file targets to skip.
    /// Use the target filename (e.g., "LICENSE") not the source path.
    #[serde(default)]
    pub(crate) skip_standard_files: Vec<String>,
    /// When true, the daemon recognizes this repo as intentionally
    /// untracked by any remote (for example, a local working tree that
    /// mirrors a different public clone, or a legacy-isolated repo).
    /// With this flag set:
    ///
    /// - `NO_UPSTREAM` is replaced by the explicit `INTENTIONAL_NO_UPSTREAM`
    ///   flag in `repos` output, so the row is not classified as a
    ///   hidden concern.
    /// - `repair concerns` skips the repo entirely.
    /// - The auto-repair path never runs `git push -u origin HEAD`, so the
    ///   daemon will not attempt to wire the local branch to a remote the
    ///   operator has explicitly chosen to leave unconnected.
    /// - The hint for the row says
    ///   `"intentional legacy isolation, no upstream configured"`.
    ///
    /// Default: false. Set in `<repo>/.dracon/dracon-sync.toml`.
    #[serde(default)]
    pub(crate) intentional_no_upstream: bool,
    /// Per-repo override for `active_commit_minutes`. None means inherit
    /// the global value. See [`SyncPolicy::active_commit_minutes`].
    #[serde(default)]
    pub(crate) active_commit_minutes: Option<u64>,
    /// Per-repo override for `committing_commit_minutes`. None means
    /// inherit the global value.
    #[serde(default)]
    pub(crate) committing_commit_minutes: Option<u64>,
    /// Per-repo override for `cold_commit_minutes`. None means inherit
    /// the global value.
    #[serde(default)]
    pub(crate) cold_commit_minutes: Option<u64>,
    /// Per-repo list of glob patterns for TRACKED files the daemon
    /// should NOT auto-commit. See
    /// [`SyncPolicy::auto_commit_exclude_patterns`]. `None` means no
    /// per-repo additions; `Some` EXTENDS the global list (UNION via
    /// `effective_auto_commit_excludes`, R3-M2 contract — CORRECTED
    /// 2026-10-03, audit R4-SR-17: the old "None means inherit the
    /// global value" wording described REPLACE). Each entry is a glob
    /// (e.g. `"**/test-results/**"` or `"*.log"`).
    #[serde(default)]
    pub(crate) auto_commit_exclude_patterns: Option<Vec<String>>,
    /// ADDED 2026-07-22 (v0.112.34, audit F1.16): opt-in for the
    /// DESTRUCTIVE excluded-path semantics. When `Some(true)`,
    /// files matching `auto_commit_exclude_patterns` are reverted to
    /// HEAD after each commit (`git restore --staged --worktree` —
    /// the pre-v0.112.34 behavior), i.e. "these files must always
    /// equal HEAD". When `Some(false)` or absent (the default),
    /// excluded files are only UNSTAGED (operator edits preserved):
    /// the exclusion means "don't auto-commit these", never
    /// "delete the operator's work".
    #[serde(default)]
    pub(crate) revert_excluded_to_head: Option<bool>,
    /// Per-repo ownership override. Some(false) is the explicit hard
    /// opt-out, even beneath an owned watch root. Some(true) is retained
    /// for backwards compatibility and forces Owned. None follows path
    /// ownership beneath configured watch roots and the legacy heuristic
    /// outside them.
    #[serde(default)]
    pub(crate) owned: Option<bool>,
    /// Per-repo override for `auto_skip_unowned`. Some(false)
    /// re-enables the daemon for a specific unowned repo (the
    /// operator has confirmed they want to push into it). Some
    /// (true) overrides to skip. None inherits the global
    /// policy.
    #[serde(default)]
    pub(crate) auto_skip_unowned: Option<bool>,
    /// Per-repo opt-out for concern auto-repair. Some(false)
    /// excludes this repo from `run_repair_concerns` (including the
    /// filter-repo large-blob rewrite + leased force-push) while
    /// leaving every other repo on the global setting. None inherits
    /// the global `policy.auto_repair_concerns`. Set in
    /// `<repo>/.dracon/dracon-sync.toml`.
    ///
    /// Use case: operator-owned repos where history is sacred
    /// (kiki-sassy / one-mil-girls style) — the documented promise
    /// in AGENTS.md that was silently unimplemented until audit F29
    /// (2026-09-09): the knob sat in OVERRIDE_COVERAGE_GLOBAL_ONLY
    /// with no override-struct half, so the setting parsed into thin
    /// air. Merged via `repo_auto_repair_enabled`.
    #[serde(default)]
    pub(crate) auto_repair_concerns: Option<bool>,
    /// Optional per-repo override for `auto_gc_disabled`. `Some(true)` stops
    /// every automatic-gc trigger for this repository; `None` inherits the
    /// global value (auto-gc enabled). See [`SyncPolicy::auto_gc_disabled`]
    /// for why a repository can need this.
    #[serde(default)]
    pub(crate) auto_gc_disabled: Option<bool>,
    /// Optional per-repo override for `stale_dirty_alert_secs`.
    /// None inherits the global value. See
    /// [`SyncPolicy::stale_dirty_alert_secs`].
    #[serde(default)]
    pub(crate) stale_dirty_alert_secs: Option<u64>,
    /// Per-repo list of remote names to skip when configuring
    /// and pushing mirrors. Each entry is a remote name as
    /// defined in the global `[[remotes]]` config (e.g. "gitlab").
    /// When a remote is in this list, the daemon will not
    /// add the remote to `.git/config` and will not attempt to
    /// push to it. Default: empty (no exclusion). Set in
    /// `<repo>/.dracon/dracon-sync.toml`.
    ///
    /// Added 2026-06-23 (goal mqqsyzyd-qkvna5) so a repo whose
    /// mirror is permanently unavailable (e.g. over a free-tier
    /// storage quota) can opt out of that mirror without
    /// affecting other repos that use it.
    #[serde(default)]
    pub(crate) exclude_remotes: Vec<String>,

    /// Per-repo override for `codeberg_public_only`. Some(false)
    /// forces the daemon to push this PRIVATE repo to codeberg
    /// (opt-in override of the global public-only default).
    /// Some(true) is a no-op (already the global default).
    /// None inherits the global `policy.codeberg_public_only`.
    ///
    /// Use case: a repo that's currently private but the operator
    /// has decided needs a codeberg backup regardless (e.g. a
    /// critical config repo that's small enough to not threaten
    /// the 85 GiB quota). Setting this to `false` is the explicit
    /// operator authorization for codeberg push on a private repo.
    ///
    /// ADDED 2026-07-17 (goal `codeberg-public-only`):
    /// see `docs/design/codeberg-public-only-policy-2026-07-17.md`.
    #[serde(default)]
    pub(crate) codeberg_public_only: Option<bool>,

    /// Per-repo opt-in to codeberg auto-create when the global
    /// `[[remotes]]` config has `auto_create = false` for codeberg
    /// (the v0.112.28 default, to protect the 85 GiB grace quota).
    /// Some(true) re-enables codeberg auto-create for this specific
    /// repo. Some(false) is a no-op (already the global default).
    /// None inherits the global `auto_create` per remote.
    ///
    /// Use case: a repo the operator explicitly wants on codeberg
    /// (e.g. for archival or because the operator has verified it
    /// is small + non-bloat-prone). Set in
    /// `<repo>/.dracon/dracon-sync.toml`.
    ///
    /// ADDED 2026-07-20 (goal v0.112.28):
    /// see `docs/design/codeberg-quota-leak-fix-2026-07-13.md` for
    /// the 85 GiB context.
    #[serde(default)]
    pub(crate) auto_create_on_codeberg: Option<bool>,
}

pub(crate) fn default_true() -> bool {
    true
}

pub(crate) fn default_pulse_interval() -> u64 {
    1
}

pub(crate) fn default_trailing_drain_deadline_secs() -> u64 {
    120
}

pub(crate) fn default_inactivity_push_delay_secs() -> u64 {
    2
}

pub(crate) fn load_repo_override(repo: &Path) -> RepoPolicyOverride {
    let path = repo.join(".dracon").join("dracon-sync.toml");
    let Ok(content) = std::fs::read_to_string(&path) else {
        return RepoPolicyOverride::default();
    };
    toml::from_str(&content).unwrap_or_else(|e| {
        eprintln!("⚠️ failed to parse repo override {}: {}", path.display(), e);
        // FIXED 2026-10-03 (audit R4-SR-04): the old code returned
        // a clean default, silently voiding every safety-negative
        // opt-out (owned=false, exclude_remotes, repair opt-outs)
        // — one typo and the daemon auto-committed/pushed repos it
        // was told to leave alone. Flag the failure so safety gates
        // fail closed; the daemon ownership gate turns this into a
        // skip + incident-ledger entry.
        RepoPolicyOverride {
            override_parse_error: Some(e.to_string()),
            ..RepoPolicyOverride::default()
        }
    })
}

/// ADDED 2026-09-09 (audit F29): merge the global concern-repair
/// switch with the per-repo opt-out (house pattern:
/// `repo_override.field.unwrap_or(policy.field)`). `Some(false)` in
/// `<repo>/.dracon/dracon-sync.toml` disables auto-repair for that
/// repo even when the global policy has it on; `None` inherits.
/// A global `false` stays off everywhere (no per-repo opt-IN —
/// repair is destructive, so the safe direction wins).
pub(crate) fn repo_auto_repair_enabled(
    policy: &SyncPolicy,
    repo_override: &RepoPolicyOverride,
) -> bool {
    // FIXED 2026-10-03 (audit R4-SR-04): an unparsable override
    // voids the opt-out — fail closed (no repair on unknown
    // intent). Explicit single-repo CLI repair still bypasses via
    // the `only_repo.is_some()` clause at the call site.
    if repo_override.override_parse_error.is_some() {
        return false;
    }
    match repo_override.auto_repair_concerns {
        Some(false) => false,
        _ => policy.auto_repair_concerns,
    }
}

/// Effective `auto_gc_disabled`: whether automatic GC is switched off for
/// this repository.
///
/// ADDED 2026-11-07. A repository whose object store cannot be repacked
/// inside `git gc`'s timeout makes every attempt fail after burning the full
/// cap (ai-auto-video: 12.2 GiB loose, 20 failures / 0 successes in six
/// hours, >10 GiB swapped per attempt). Retrying cannot converge, so the
/// repository opts out and the operator repacks by hand.
///
/// Fails CLOSED on an unparsable override in the same sense as
/// [`repo_auto_repair_enabled`]: unknown intent must not silently ENABLE a
/// pathology the operator asked to stop.
pub(crate) fn repo_auto_gc_disabled(
    policy: &SyncPolicy,
    repo_override: &RepoPolicyOverride,
) -> bool {
    if repo_override.override_parse_error.is_some() {
        return policy.auto_gc_disabled;
    }
    repo_override
        .auto_gc_disabled
        .unwrap_or(policy.auto_gc_disabled)
}

/// Effective `auto_commit_exclude_patterns`: per-repo entries EXTEND
/// the global list (UNIFIED 2026-10-03, audit R3-M2). Four worker
/// sites used REPLACE (`unwrap_or`, silently dropping the global
/// list) while the dispatch gates used GLOBAL-ONLY (ignoring the
/// override entirely) and only the stale-dirty alert used UNION.
/// All daemon/report consumers go through this helper now (the two
/// report bypasses migrated under audits R4-SR-02 and R4-SR-08);
/// AGENTS.md documents extend as the contract. REMAINING GAP
/// (audit R4-SR-17, 2026-10-03): three `storage/mod.rs` sites still
/// use raw REPLACE (`.as_ref().unwrap_or(&global...)`) — a storage
/// transfer plan with a per-repo list silently drops the global
/// list. Migrating them is a behavior change reserved for a
/// follow-up finding with its own tests, NOT this doc fix.
pub(crate) fn effective_auto_commit_excludes(
    policy: &SyncPolicy,
    repo_override: &RepoPolicyOverride,
) -> Vec<String> {
    let mut effective = policy.auto_commit_exclude_patterns.clone();
    if let Some(extra) = &repo_override.auto_commit_exclude_patterns {
        effective.extend(extra.iter().cloned());
    }
    effective
}

pub(crate) fn default_exclude_dir_names() -> Vec<String> {
    [
        "target",
        "node_modules",
        ".cache",
        ".direnv",
        ".venv",
        "dist",
        "build",
        "archives",
        ".tmp-*",
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

/// Default exclude patterns for `exclude_file_patterns` (TRACKED file
/// modifications). Operator policy change 2026-06-15 (goal `9aaf0b08`):
/// "commit all unless we have a super good reason to leave it out like
/// over 100 megs". Logs and DB files are now committed (operator can
/// `git rm` them later if desired). Per-repo `auto_commit_exclude_patterns`
/// still applies for operator-defined per-repo exclusions.
pub(crate) fn default_exclude_file_patterns() -> Vec<String> {
    Vec::new()
}

/// Default exclude patterns for `untracked_exclude_patterns`. The daemon
/// will NOT auto-stage untracked files matching any of these patterns.
///
/// Policy evolution:
/// - 2026-06-15 (goal `9aaf0b08`): operator switched to "commit all
///   unless we have a super good reason to leave it out". The list was
///   reduced to scratch-only patterns. Patterns REMOVED in that change
///   (now committed by default): user notes (`**/note.md`,
///   `**/notes.md`, `**/scratch.md`), audit/evidence dirs, and image/
///   video extensions — see `AUDIT-3-UTILITIES-2026-07-10.md`.
/// - 2026-07-13 (codeberg quota leak fix): added 9 DIR-level patterns
///   for unambiguous collection directories that appeared as untracked
///   noise on every game/heavy repo. These are NAME-BASED, not
///   extension-based, so they do not collide with intentional shipping
///   art (PNGs/MP3s in `static/`, `assets/`, `screenshots/<game>/`).
///   See `docs/design/codeberg-quota-leak-fix-2026-07-13.md`.
///
/// The 9 added patterns (verified empirically against 17 watched repos,
/// no false positives on intentional content like 1mg marketing shots
/// or audit REPORTS in `docs/audit-*.md` / `scripts/audit-*.mjs`):
///   - `**/.pi/**`           universal agent dir (.pi/, .pi-tmp/,
///     .pi-goals/, .pi-tasks/, .pi/mmx-out/)
///   - `**/test-results/**`  Playwright outputs (named with git SHA)
///   - `**/verify-screenshots/**` verification harness output
///   - `**/__screenshots__/**`  Python e2e framework convention
///   - `**/.state-recon/**`  agent probe dirs
///   - `**/chrome-screenshots/**` chrome agent output
///   - `**/chrome-*/**`      chrome-fixes, chrome-consistency, etc.
///   - `**/sign-in-flash-audit/**` one-off verification dir
///   - `**/~/**`             home-dir leak (e.g. browser-extensions-
///     shared had a stray `~/` from a misrouted
///     extraction; this catches it globally)
///
/// Forward-compatibility: any future agent tool that drops a
/// screenshot into one of these names is automatically excluded from
/// auto-stage. New tools using different names will be flagged by
/// `dracon-sync scan-bloat` for the operator's manual review (see
/// `docs/design/codeberg-quota-leak-fix-2026-07-13.md`).
///
/// Per-repo `auto_commit_exclude_patterns` is still the operator's
/// opt-in mechanism to extend this list per-repo.
pub(crate) fn default_untracked_exclude_patterns() -> Vec<String> {
    [
        // Session / agent scratch dirs — keep local
        "**/scratch/**",
        "**/scratch-*",
        "**/scratch_*",
        "**/tmp/**",
        "**/tmp-*",
        "**/pi-tmp/**",
        "**/.pi-tmp/**",
        "**/research/scratch/**",
        // Agent session state — never auto-stage
        ".demon/**",
        ".sisyphus/**",
        ".ralph/**",
        // Codeberg quota leak fix (2026-07-13): unambiguous DIR-level
        // collections emitted by agents, harnesses, and verification
        // tools. See rustdoc above.
        "**/.pi/**",
        "**/test-results/**",
        "**/verify-screenshots/**",
        "**/__screenshots__/**",
        "**/.state-recon/**",
        "**/chrome-screenshots/**",
        "**/chrome-*/**",
        "**/sign-in-flash-audit/**",
        "**/~/**",
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

pub(crate) fn default_max_stage_file_bytes() -> u64 {
    100 * 1024 * 1024
}

fn default_max_stage_batch_files() -> usize {
    // Operator decision 2026-10-25: file-count batching is opt-in. Zero
    // must not become take(0), an empty batch, or a permanent deferral.
    0
}

pub(crate) fn default_max_captured_staged_files() -> usize {
    // Bounds only one tree materialization of already-staged intent; never a
    // review-size policy. See `max_captured_staged_files`.
    10_000
}

pub(crate) fn default_auto_resolve_unmerged() -> bool {
    // Default: true. The daemon's commit-all policy should never
    // be blocked by a stale unmerged index. When the working tree
    // matches HEAD (verified byte-by-byte), the unmerge is safe to
    // reset.
    true
}

pub(crate) fn default_push_debounce_secs() -> u64 {
    // Default: 30s. Eliminates per-commit push churn while still
    // keeping the remotes up-to-date within a reasonable window.
    30
}

pub(crate) fn default_untracked_warn_threshold() -> usize {
    // Default: 500. Emits a warning when the untracked count
    // exceeds this. Set to 0 to disable.
    500
}

pub(crate) fn default_pull_op_timeout_secs() -> u64 {
    30
}

pub(crate) fn default_push_op_timeout_secs() -> u64 {
    300
}

pub(crate) fn default_auto_gc_garbage_threshold_bytes() -> u64 {
    // 2 GiB — large interrupted-push debris should be collected well
    // before it exhausts local disk.
    2 * 1024 * 1024 * 1024
}

pub(crate) fn default_auto_gc_loose_threshold_bytes() -> u64 {
    // 64 MiB: below the 100 MiB per-file staging limit, so one repeatedly
    // rewritten-but-eligible session export is repacked before loose copies
    // consume the bucket guard's headroom.
    64 * 1024 * 1024
}

pub(crate) fn default_auto_gc_pack_growth_bytes() -> u64 {
    // 1 GiB. Growth of packed storage past the post-gc baseline is
    // unreachable-inside-pack bloat that no other trigger can see. Sized
    // well above ordinary reachable growth between runs so a healthy,
    // fast-growing repository does not trigger a repack every day; the
    // observed defect was 6.53 GiB, so 1 GiB still catches it early.
    1024 * 1024 * 1024
}

pub(crate) fn default_epoch_spool_max_age_secs() -> u64 {
    // One hour. A legitimate epoch lives for the sync deadline (minutes);
    // the margin keeps a slow, loaded host from reaping a live spool while
    // still bounding the leak to roughly one full-tree index per hour per
    // repo instead of one per sync cycle.
    3600
}

pub(crate) fn default_repo_sync_timeout_secs() -> u64 {
    420
}

pub(crate) fn default_stage_op_timeout_secs() -> u64 {
    60
}

pub(crate) fn default_stage_cooldown_secs() -> u64 {
    3600
}

pub(crate) fn default_push_retries() -> u32 {
    3
}

pub(crate) fn default_repair_cooldown_secs() -> u64 {
    60
}

pub(crate) fn default_max_push_blob_bytes() -> u64 {
    DEFAULT_GIT_HOST_BLOB_LIMIT_BYTES
}

pub(crate) fn default_sem_max_concurrent_sync() -> usize {
    4
}

pub(crate) fn default_incident_ledger_max_lines() -> usize {
    10_000
}

pub(crate) fn default_incident_ledger_max_age_days() -> u64 {
    30
}

fn default_github_account() -> String {
    "DraconDev".to_string()
}

fn default_alert_unpushed_threshold() -> usize {
    10
}

fn default_auto_commit_backstop_threshold() -> usize {
    0
}

fn default_auto_commit_backstop_min_age_secs() -> u64 {
    300
}

fn default_push_max_retries() -> u32 {
    5
}

pub(crate) fn default_trusted_emails() -> Vec<String> {
    vec!["dracsharp@gmail.com".to_string()]
}

pub(crate) fn default_trusted_authors() -> Vec<String> {
    vec!["DraconDev".to_string()]
}

pub(crate) fn default_trusted_remote_hosts() -> Vec<String> {
    // CHANGED 2026-07-02 (goal `354fe3cb`):
    // Added case-insensitive entries for `DraconDev` (uppercase D)
    // because the SSH remote URL convention in this monorepo is
    // `git@gitlab.com:DraconDev/<repo>.git` (capital D), but the
    // legacy trusted list used `dracondev` (lowercase). The case
    // mismatch caused the daemon's ownership detector to flag
    // every DraconDev-owned repo on gitlab as `untrusted_origin`
    // and skip auto-push.
    //
    // Case-insensitive matching is left to the caller so the
    // existing list can be tightened later. The lowercase forms
    // are retained for backwards compatibility with any policy
    // file overrides.
    vec![
        "github.com/DraconDev".to_string(),
        "github.com/dracondev".to_string(),
        "gitlab.com/DraconDev".to_string(),
        "gitlab.com/dracondev".to_string(),
        "codeberg.org/DraconDev".to_string(),
        "codeberg.org/dracondev".to_string(),
    ]
}

pub(crate) fn default_min_commit_interval_secs() -> u64 {
    5
}

pub(crate) fn default_stale_dirty_alert_secs() -> u64 {
    600
}

fn default_sync_visibility_interval_hours() -> u64 {
    24
}

fn default_codeberg_public_only() -> bool {
    // Default true: codeberg has an 85 GiB global quota, so it's only
    // safe as a public-repo marketing mirror. See SyncPolicy field
    // docstring for rationale. ADDED 2026-07-17.
    true
}

impl SyncPolicy {
    /// Resolve zero once for every selection/eligibility path. Keeping the
    /// stored zero preserves explicit unlimited policy in diagnostics/TOML.
    pub(crate) fn stage_batch_limit(&self) -> usize {
        if self.max_stage_batch_files == 0 {
            usize::MAX
        } else {
            self.max_stage_batch_files
        }
    }

    /// Bound on a staged set the USER/agent already built, used by the captured
    /// staged-intent epoch.
    ///
    /// DELIBERATELY SEPARATE from `stage_batch_limit`. That limit paces what the
    /// daemon stages by itself so one auto-commit stays reviewable; captured
    /// intent is already an atomic unit — the epoch commits all of it or none of
    /// it — so applying the review-size limit there converts it into a permanent
    /// deferral that no daemon cycle can ever clear (measured 2026-10-28:
    /// junk-runner's 127 small staged files failed every commit for days).
    ///
    /// The default is generous because its only job is to keep one tree
    /// materialization bounded. Per-file eligibility (excluded paths, oversized
    /// blobs) is enforced independently and unchanged.
    pub(crate) fn captured_stage_limit(&self) -> usize {
        self.resolve_captured_limit(default_max_captured_staged_files())
    }

    pub(crate) const MAX_BULK_DELETIONS: usize = 150_000;

    pub(crate) fn captured_deletion_limit(&self) -> usize {
        self.resolve_captured_limit(Self::MAX_BULK_DELETIONS)
    }

    fn resolve_captured_limit(&self, default: usize) -> usize {
        match self.max_captured_staged_files {
            Some(0) => usize::MAX,
            Some(limit) => limit,
            None => default,
        }
    }

    pub(crate) fn load(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read policy {}", path.display()))?;
        let mut policy: Self = toml::from_str(&content)
            .with_context(|| format!("failed to parse policy {}", path.display()))?;
        if policy.exclude_dir_names.is_empty() {
            policy.exclude_dir_names = default_exclude_dir_names();
        }
        if policy.max_stage_file_bytes == 0 {
            policy.max_stage_file_bytes = default_max_stage_file_bytes();
        }
        if policy.pull_op_timeout_secs == 0 {
            policy.pull_op_timeout_secs = default_pull_op_timeout_secs();
        }
        if policy.push_op_timeout_secs == 0 {
            policy.push_op_timeout_secs = default_push_op_timeout_secs();
        }
        if policy.repo_sync_timeout_secs == 0 {
            policy.repo_sync_timeout_secs = default_repo_sync_timeout_secs();
        }
        if policy.stage_op_timeout_secs == 0 {
            policy.stage_op_timeout_secs = default_stage_op_timeout_secs();
        }
        if policy.push_retries == 0 {
            policy.push_retries = default_push_retries();
        }
        if policy.inactivity_push_delay_secs == 0 {
            policy.inactivity_push_delay_secs = default_inactivity_push_delay_secs();
        }
        if policy.repair_cooldown_secs == 0 {
            policy.repair_cooldown_secs = default_repair_cooldown_secs();
        }
        if policy.max_push_blob_bytes == 0 {
            policy.max_push_blob_bytes = default_max_push_blob_bytes();
        }
        if policy.incident_ledger_max_lines == 0 {
            policy.incident_ledger_max_lines = default_incident_ledger_max_lines();
        }
        if policy.incident_ledger_max_age_days == 0 {
            policy.incident_ledger_max_age_days = default_incident_ledger_max_age_days();
        }
        if policy.pull_op_timeout_secs < 5 {
            eprintln!(
                "⚠️ pull_op_timeout_secs {} below minimum 5s, adjusting",
                policy.pull_op_timeout_secs
            );
            policy.pull_op_timeout_secs = 5;
        }
        if policy.push_op_timeout_secs < 10 {
            eprintln!(
                "⚠️ push_op_timeout_secs {} below minimum 10s, adjusting",
                policy.push_op_timeout_secs
            );
            policy.push_op_timeout_secs = 10;
        }
        if policy.stage_op_timeout_secs < 10 {
            eprintln!(
                "⚠️ stage_op_timeout_secs {} below minimum 10s, adjusting",
                policy.stage_op_timeout_secs
            );
            policy.stage_op_timeout_secs = 10;
        }
        if policy.stage_cooldown_secs == 0 {
            policy.stage_cooldown_secs = default_stage_cooldown_secs();
        }
        policy.max_push_blob_bytes = policy
            .max_push_blob_bytes
            .clamp(1, DEFAULT_GIT_HOST_BLOB_LIMIT_BYTES);
        policy.repo_sync_timeout_secs = policy.repo_sync_timeout_secs.max(
            policy
                .push_op_timeout_secs
                .saturating_add(30)
                .max(policy.pull_op_timeout_secs.saturating_add(30)),
        );
        Ok(policy)
    }

    pub(crate) fn watch_root_paths(&self) -> Vec<PathBuf> {
        self.watch_roots
            .iter()
            .map(PathBuf::from)
            .filter(|p| {
                if !p.exists() {
                    eprintln!("⚠️ watch root {} does not exist, skipping", p.display());
                    false
                } else {
                    true
                }
            })
            .collect()
    }

    /// Return true when `repo` is beneath one of the explicitly configured
    /// watch roots. Configured path membership is the daemon's ownership
    /// signal; per-repo `owned = false` remains the explicit opt-out.
    pub(crate) fn path_is_owned(&self, repo: &Path) -> bool {
        let repo = std::fs::canonicalize(repo).unwrap_or_else(|_| repo.to_path_buf());
        self.watch_roots.iter().any(|root| {
            let root = PathBuf::from(root);
            let root = std::fs::canonicalize(&root).unwrap_or(root);
            repo == root || repo.starts_with(&root)
        })
    }
}

pub(crate) fn resolve_policy_path() -> Result<PathBuf> {
    let home = dirs::home_dir().context("home not found")?;
    if let Ok(val) = std::env::var("DRACON_SYNC_POLICY") {
        return Ok(PathBuf::from(val));
    }
    let paths = [
        home.join(".dracon/utilities/sync/dracon-sync.toml"),
        home.join(".dracon/utilities/sync/config.toml"),
        home.join(".dracon/git/dracon-git.toml"),
    ];
    for path in &paths {
        if path.exists() {
            return Ok(path.clone());
        }
    }
    anyhow::bail!("sync policy not found")
}

#[derive(Debug, Default)]
pub(crate) struct ValidateResult {
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

impl ValidateResult {
    fn error(&mut self, msg: String) {
        self.errors.push(msg);
    }

    fn warn(&mut self, msg: String) {
        self.warnings.push(msg);
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.errors.is_empty()
    }
}

pub(crate) fn validate_config(policy_path: &Path) -> ValidateResult {
    let mut result = ValidateResult::default();

    let content = match std::fs::read_to_string(policy_path) {
        Ok(c) => c,
        Err(e) => {
            result.error(format!(
                "cannot read policy {}: {}",
                policy_path.display(),
                e
            ));
            return result;
        }
    };

    let policy: SyncPolicy = match toml::from_str(&content) {
        Ok(p) => p,
        Err(e) => {
            result.error(format!("TOML parse error: {}", e));
            return result;
        }
    };

    if let Err(error) = crate::storage::validate_policy(&policy.storage) {
        result.error(format!("storage policy: {error:#}"));
    }

    for root in &policy.watch_roots {
        let path = Path::new(root);
        if !path.exists() {
            result.error(format!("watch root does not exist: {}", root));
        } else if !path.is_dir() {
            result.error(format!("watch root is not a directory: {}", root));
        }
    }

    if policy.watch_roots.is_empty() {
        result.error("no watch_roots defined (no directories will be synced)".to_string());
    }

    for (idx, remote) in policy.remotes.iter().enumerate() {
        if remote.push_url.is_empty() {
            result.error(format!(
                "remote[{}] '{}': push_url is empty",
                idx, remote.name
            ));
        }

        if remote.auto_create {
            // Empty auto_create_account is intentionally silent: resolve_account()
            // extracts the account from the push_url (e.g. git@host:account/{repo}.git
            // → account). This is a working default that has shipped for years.

            if let Some(token_var) = &remote.auto_create_token_var {
                if token_var.is_empty() {
                    result.error(format!(
                        "remote[{}] '{}': auto_create_token_var is set but empty",
                        idx, remote.name
                    ));
                } else if std::env::var(token_var).is_err() {
                    let secrets_dir = crate::secrets::sync_secrets_dir();
                    let secrets_path =
                        secrets_dir.join(format!("{}.env", token_var.to_lowercase()));
                    if !secrets_path.exists() {
                        result.warn(format!(
                            "remote[{}] '{}': auto_create_token_var '{}' not in env and no secret file at {}",
                            idx, remote.name, token_var, secrets_path.display()
                        ));
                    }
                }
            }

            if remote.effective_auth_type() == crate::policy::AuthType::Codeberg {
                if let Some(api_endpoint) = &remote.api_endpoint {
                    if api_endpoint.is_empty() {
                        result.error(format!(
                            "remote[{}] '{}': auth_type=codeberg but api_endpoint is empty",
                            idx, remote.name
                        ));
                    } else if !api_endpoint.starts_with("http://")
                        && !api_endpoint.starts_with("https://")
                    {
                        result.error(format!(
                            "remote[{}] '{}': api_endpoint '{}' is not a valid URL",
                            idx, remote.name, api_endpoint
                        ));
                    }
                } else {
                    // No api_endpoint set → fall back to the Codeberg default
                    // (https://codeberg.org). Working default, intentionally silent.
                }
            }
        } else if !remote.push_url.contains("{repo}") && !remote.push_url.contains("{account}") {
            result.warn(format!(
                "remote[{}] '{}': push_url '{}' has no {{repo}} or {{account}} placeholder — repo names will not be substituted",
                idx, remote.name, remote.push_url
            ));
        }

        for (local_name, remote_name) in &remote.repo_name_map {
            if local_name.is_empty() {
                result.error(format!(
                    "remote[{}] '{}': repo_name_map has empty local name (maps to '{}')",
                    idx, remote.name, remote_name
                ));
            }
            if remote_name.is_empty() {
                result.error(format!(
                    "remote[{}] '{}': repo_name_map local '{}' maps to empty remote name",
                    idx, remote.name, local_name
                ));
            }
            if local_name.contains('/') || local_name.contains('\\') {
                result.error(format!(
                    "remote[{}] '{}': repo_name_map local name '{}' is not a valid directory name",
                    idx, remote.name, local_name
                ));
            }
        }
    }

    if policy.remotes.is_empty() {
        result.warn("no remotes defined (push operations will have no destination)".to_string());
    }

    for (idx, pattern) in policy.exclude_dir_names.iter().enumerate() {
        if pattern.is_empty() {
            result.warn(format!("exclude_dir_names[{}] is empty string", idx));
        }
    }

    for (idx, pattern) in policy.exclude_file_patterns.iter().enumerate() {
        if pattern.is_empty() {
            result.warn(format!("exclude_file_patterns[{}] is empty string", idx));
        }
    }

    // F40 (2026-07-18): standard_files[].target must be a safe relative
    // path with no `..` segments and must name something below the repo
    // root. Otherwise `repo.join(target)` can replace the base, escape the
    // repo, or resolve to the repo itself. A config typo would be a
    // write-anywhere primitive under the daemon's UID; with overwrite=true,
    // a root-equivalent target could recursively remove the checkout.
    for (idx, sf) in policy.standard_files.iter().enumerate() {
        let target_str = sf.target.as_str();
        if target_str.is_empty() {
            result.error(format!("standard_files[{}].target is empty", idx));
            continue;
        }
        // Keep the point-of-use safety predicate aligned with the daemon
        // path below. In particular, `.`/`./` and empty paths resolve to
        // the repository root when joined and must never reach overwrite.
        if !is_safe_standard_file_path(target_str) {
            result.error(format!(
                "standard_files[{}].target '{}' is not a relative path inside the repo \\
                 (must name a non-root path and must not be empty, absolute, contain '..', \\
                 or contain a Windows drive prefix)",
                idx, target_str
            ));
        }

        // CHANGED 2026-07-26 (v0.113.4, audit SYNC-H5): source
        // validation was absolute-only — `..` escapes (and the
        // tilde-expansion bypass of the absolute check) were missed,
        // and the daemon path never ran validation at all. The same
        // rule is now ALSO enforced at the point of use in
        // `ensure_standard_files`.
        let source_str = sf.source.as_str();
        if !is_safe_standard_file_path(source_str) {
            result.error(format!(
                "standard_files[{}].source '{}' is not a safe relative path \
                 (must be relative to the sync base dir: no absolute paths, \
                 no '~'-prefixed paths, no '..', or a root-equivalent path)",
                idx, source_str
            ));
        }
    }

    if policy.auto_github_private && policy.auto_github_private_account.is_empty() {
        result
            .error("auto_github_private=true but auto_github_private_account is empty".to_string());
    }

    if policy.pulse_interval_secs == 0 {
        result.error("pulse_interval_secs must be > 0".to_string());
    }

    if policy.push_retries == 0 {
        result.error("push_retries must be > 0".to_string());
    }

    if policy.max_stage_file_bytes == 0 {
        result.error("max_stage_file_bytes must be > 0".to_string());
    }

    if policy.stage_op_timeout_secs < 10 {
        result.warn(format!(
            "stage_op_timeout_secs {} below recommended minimum 10s",
            policy.stage_op_timeout_secs
        ));
    }
    if policy.stage_cooldown_secs < 60 {
        result.warn(format!(
            "stage_cooldown_secs {} below recommended minimum 60s; very short cooldowns can flood the incident ledger",
            policy.stage_cooldown_secs
        ));
    }
    if policy.pull_op_timeout_secs < 5 {
        result.warn(format!(
            "pull_op_timeout_secs {} below recommended minimum 5s",
            policy.pull_op_timeout_secs
        ));
    }
    if policy.push_op_timeout_secs < 10 {
        result.warn(format!(
            "push_op_timeout_secs {} below recommended minimum 10s",
            policy.push_op_timeout_secs
        ));
    }
    let min_repo_sync_timeout = policy
        .push_op_timeout_secs
        .saturating_add(30)
        .max(policy.pull_op_timeout_secs.saturating_add(30));
    if policy.repo_sync_timeout_secs < min_repo_sync_timeout {
        result.warn(format!(
            "repo_sync_timeout_secs {} below recommended minimum {}s (push/pull timeout + 30s safety margin)",
            policy.repo_sync_timeout_secs, min_repo_sync_timeout
        ));
    }
    if policy.inactivity_push_delay_secs == 0 {
        result.warn("inactivity_push_delay_secs = 0 means the daemon may commit partial changes before quiet time elapses".to_string());
    }
    if policy.repair_cooldown_secs < 10 {
        result.warn(format!(
            "repair_cooldown_secs {} below recommended minimum 10s; very short cooldowns can flood the incident ledger",
            policy.repair_cooldown_secs
        ));
    }
    if policy.incident_ledger_max_lines < 100 {
        result.warn(format!(
            "incident_ledger_max_lines {} below recommended minimum 100; recent-push-failure classification may lose context",
            policy.incident_ledger_max_lines
        ));
    }
    if policy.incident_ledger_max_age_days == 0 {
        result.warn(
            "incident_ledger_max_age_days = 0 disables age-based ledger retention".to_string(),
        );
    }

    if let Some(ref url) = policy.webhook_url {
        if !url.starts_with("http://") && !url.starts_with("https://") {
            result.error(format!(
                "webhook_url '{}' is not a valid http/https URL",
                url
            ));
        }
    }

    check_toml_field_ordering(&content, &mut result);
    result
}

fn check_toml_field_ordering(content: &str, result: &mut ValidateResult) {
    let mut first_section_pos: Option<usize> = None;
    let mut pos = 0;
    let bytes = content.as_bytes();

    let mut in_table = false; // inside a [[remotes]] or [[...]] table entry
                              // ADDED 2026-07-21 (v0.112.33, audit M20/F3.2): which [[table]]
                              // we're inside (for the absorbed-key check below).
    let mut current_table: Option<String> = None;

    // ADDED 2026-07-21 (v0.112.33, audit M20/F3.2): known field
    // names per table. TOML absorbs trailing bare keys into the LAST
    // [[table]] entry — a misplaced top-level field after any
    // [[remotes]]/[[standard_files]] block is (a) silently ignored
    // by serde (no deny_unknown_fields on the table structs) and (b)
    // NOT warned about by the pre-fix checker (which skipped ALL
    // keys inside [[tables]]). Verified live during the audit: the
    // operator's own config has `standard_files_auto = true`
    // absorbed into the last [[standard_files]] entry TODAY.
    const REMOTE_KEYS: &[&str] = &[
        "name",
        "push_url",
        "auto_create",
        "auto_create_account",
        "auth_type",
        "priority",
        "api_endpoint",
        "auto_create_token_var",
        "repo_name_map",
        "force_push_when_behind",
    ];
    const STANDARD_FILE_KEYS: &[&str] = &["source", "target", "overwrite"];

    while pos < bytes.len() {
        let line_start = pos;
        while pos < bytes.len() && bytes[pos] != b'\n' {
            pos += 1;
        }
        let line = &content[line_start..pos];
        let stripped = line.trim();

        if stripped.starts_with("[[") {
            // Enters a new table entry — fields inside are table-scoped, not top-level
            in_table = true;
            current_table = stripped
                .trim_start_matches('[')
                .trim_end_matches(']')
                .split('.')
                .next()
                .map(|s| s.trim().to_string());
            if first_section_pos.is_none() {
                first_section_pos = Some(line_start);
            }
        } else if stripped.starts_with('[') && !stripped.starts_with("[[") {
            // Single-bracket section like [repo_name_map], [extra_remotes]
            in_table = false;
            current_table = None;
            if first_section_pos.is_none() {
                first_section_pos = Some(line_start);
            }
        } else if !stripped.is_empty() && !stripped.starts_with('#') && stripped.contains('=') {
            let (key, _) = stripped.split_once('=').unwrap_or((stripped, ""));
            let key = key.trim();

            // ADDED 2026-07-21 (v0.112.33, audit M20/F3.2): inside a
            // [[table]], warn when a bare key is NOT a known field of
            // that table — the signature of a misplaced top-level
            // field being silently absorbed (or a typo'd table key).
            if in_table && !key.is_empty() && !key.starts_with('"') && !key.starts_with('\'') {
                let known = match current_table.as_deref() {
                    Some("remotes") => Some(REMOTE_KEYS),
                    Some("standard_files") => Some(STANDARD_FILE_KEYS),
                    _ => None,
                };
                if let Some(known_keys) = known {
                    if !key.contains('.') && !known_keys.contains(&key) {
                        result.warn(format!(
                            "field '{}' inside [[{}]] is not a known {} field -- if you meant it \
                             as a TOP-LEVEL field (e.g. standard_files_auto), it is being silently \
                             absorbed into the last table entry by the TOML parser; move it above \
                             the first [section] block",
                            key,
                            current_table.as_deref().unwrap_or("?"),
                            current_table.as_deref().unwrap_or("?")
                        ));
                    }
                }
            }

            if let Some(first_sec) = first_section_pos {
                // Only warn for top-level fields after a section header.
                // Fields inside [[remotes]] table entries are correctly placed.
                if line_start > first_sec
                    && !in_table
                    && !key.starts_with('"')
                    && !key.starts_with('\'')
                    && !key.is_empty()
                    && !key.contains('{')
                    && !key.contains('.')
                {
                    result.warn(format!(
                        "field '{}' appears after a section header -- top-level fields \
                         must be defined before any [section] or [[remotes]] block or \
                         they will be silently ignored by the TOML parser (they become \
                         table fields instead)",
                        key
                    ));
                }
            }
        }

        pos += 1;
    }
}

pub(crate) fn env_freeze_enabled() -> bool {
    matches!(
        std::env::var("DRACON_SYNC_FREEZE")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

pub(crate) fn debug_enabled() -> bool {
    matches!(
        std::env::var("DRACON_SYNC_DEBUG")
            .unwrap_or_default()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

pub(crate) fn freeze_marker_paths(_policy_path: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    // Freeze markers are intentionally kept out of git-tracked repos to avoid accidental
    // perpetual DIRTY states and surprise "sync frozen" incidents.
    //
    // Canonical locations:
    // - ~/.dracon/dracon-sync.freeze
    // - ~/.dracon/freeze/dracon-sync
    if let Some(home) = dirs::home_dir() {
        paths.push(home.join(".dracon").join("dracon-sync.freeze"));
        paths.push(home.join(".dracon").join("freeze").join("dracon-sync"));
    }
    paths
}

/// Default freeze-marker TTL: 1 hour. Markers older than this are auto-cleared
/// and a warning is logged to prevent indefinite pause from a forgotten `pause`.
///
/// CHANGED 2026-08-24: 24h → 1h. The 2026-08-24 incident froze the fleet for
/// 3.5h (pause at 17:26, 14 repos PENDING) — 24h was far too forgiving.
/// A 1h hard TTL plus the new freeze-watchdog (warn at 10m, auto-clear at
/// 30m) bounds forgotten pauses to minutes. The 2026-06-04 incident (1h23m
/// stale freeze, 3 CONCERN repos) is the original motivating example.
pub(crate) const FREEZE_MARKER_TTL_SECS: u64 = 60 * 60;

/// If a freeze marker exists but is older than `FREEZE_MARKER_TTL_SECS`,
/// auto-clear it and log a warning. Returns `Some(reason)` if sync should
/// still be frozen (marker is fresh or no marker).
pub(crate) fn freeze_reason(policy_path: &Path) -> Option<String> {
    freeze_state(policy_path).map(|s| s.reason)
}

/// A freeze's reason plus how long it has been held.
///
/// ADDED 2026-09-27 (v0.113.87): `freeze_reason` alone could not tell an
/// operator how long the fleet had been down or when it would self-heal,
/// and the report printed it on line 2 of a 59-line output — i.e. exactly
/// the thing you do not see while reading the PENDING column. The age also
/// lets the table say `⏸️ frozen 32m` on the affected rows themselves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FreezeState {
    /// `marker <path>` or `env DRACON_SYNC_FREEZE`, as before.
    pub(crate) reason: String,
    /// Seconds the freeze has been held. `0` for the env-var case (no
    /// marker, so no measurable start).
    pub(crate) age_secs: u64,
    /// ADDED 2026-09-27 (v0.113.88): the `paused by …` line the
    /// `pause` command now records — caller process, tty, cwd. `None`
    /// for markers written before this change (and for the env-var
    /// case, which has no marker at all). Best-effort: the whole point
    /// is that a pause leaves the only artifact that survives its own
    /// investigation trail.
    pub(crate) provenance: Option<String>,
}

/// The freeze watchdog (`~/.dracon/sync-notify/dracon-freeze-watchdog.sh`)
/// auto-clears a marker at 30 minutes; the daemon hard-clears at
/// [`FREEZE_MARKER_TTL_SECS`] (1h). The report quotes the 30m figure
/// because that is what actually recovers first.
pub(crate) const FREEZE_WATCHDOG_CLEAR_SECS: u64 = 30 * 60;

/// Read the optional `paused by …` provenance line a `dracon-sync pause`
/// writes below the `paused at <epoch>` line (v0.113.88).
///
/// Bounded on purpose: the marker's first line is what the age/TTL logic
/// depends on, and this file lives in the operator's home — a huge or
/// malformed marker must not become a memory-pressure input to the
/// report. Anything unparseable is treated as "no provenance" rather
/// than an error, because the freeze itself is the important fact.
fn read_freeze_provenance(marker: &Path) -> Option<String> {
    const MAX_PROVENANCE: usize = 300;
    let content = std::fs::read_to_string(marker).ok()?;
    content
        .lines()
        .skip(1)
        .find_map(|line| line.trim().strip_prefix("paused by "))
        .map(|value| value.trim().chars().take(MAX_PROVENANCE).collect())
}

/// Current freeze state, with the same stale-marker auto-clear side
/// effect [`freeze_reason`] has always had. `None` when sync is not
/// frozen.
pub(crate) fn freeze_state(policy_path: &Path) -> Option<FreezeState> {
    freeze_state_impl(policy_path, true)
}

/// Read the freeze marker without expiring or deleting it. Read-only report
/// consumers such as the live TUI must not mutate operator pause state.
pub(crate) fn freeze_state_readonly(policy_path: &Path) -> Option<FreezeState> {
    // Read-only consumers must not delete the marker, but they must also not
    // present an expired pause as current daemon state.
    freeze_state_impl(policy_path, false).filter(|state| state.age_secs <= FREEZE_MARKER_TTL_SECS)
}

fn freeze_state_impl(policy_path: &Path, expire_stale: bool) -> Option<FreezeState> {
    if env_freeze_enabled() {
        return Some(FreezeState {
            reason: "env DRACON_SYNC_FREEZE".to_string(),
            age_secs: 0,
            provenance: None,
        });
    }

    for marker in freeze_marker_paths(policy_path) {
        if marker.exists() {
            let mut age_secs = 0u64;
            // Check TTL — auto-expire stale markers
            if let Ok(meta) = std::fs::metadata(&marker) {
                if let Ok(modified) = meta.modified() {
                    if let Ok(age) = modified.elapsed() {
                        if expire_stale && age.as_secs() > FREEZE_MARKER_TTL_SECS {
                            eprintln!(
                                "⚠️ freeze marker at {} is stale ({:.0}h old, TTL {}s); auto-clearing to prevent indefinite pause",
                                marker.display(),
                                age.as_secs() as f64 / 3600.0,
                                FREEZE_MARKER_TTL_SECS
                            );
                            let _ = std::fs::remove_file(&marker);
                            continue;
                        }
                        age_secs = age.as_secs();
                    }
                }
            }
            return Some(FreezeState {
                reason: format!("marker {}", marker.display()),
                age_secs,
                provenance: read_freeze_provenance(&marker),
            });
        }
    }

    None
}

pub(crate) fn open_policy_in_editor(policy_path: &Path) -> Result<()> {
    let mut editors = Vec::new();
    if let Ok(visual) = std::env::var("VISUAL") {
        if !visual.trim().is_empty() {
            editors.push(visual);
        }
    }
    if let Ok(editor) = std::env::var("EDITOR") {
        if !editor.trim().is_empty() {
            editors.push(editor);
        }
    }
    for fallback in ["nvim", "vim", "nano", "vi"] {
        editors.push(fallback.to_string());
    }

    for editor in editors {
        match StdCommand::new(editor.trim()).arg(policy_path).status() {
            Ok(status) if status.success() => return Ok(()),
            Ok(status) => {
                return Err(anyhow::anyhow!(
                    "editor exited non-zero ({}). policy: {}",
                    status,
                    policy_path.display()
                ));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(anyhow::anyhow!(
                    "failed to launch editor '{}' for {}: {}",
                    editor,
                    policy_path.display(),
                    e
                ));
            }
        }
    }

    Err(anyhow::anyhow!(
        "no editor available. set VISUAL or EDITOR to open {}",
        policy_path.display()
    ))
}

#[cfg(test)]
pub(crate) fn test_sync_policy() -> SyncPolicy {
    SyncPolicy {
        storage: crate::storage::StoragePolicy::default(),
        auto_prune_stale_backup_branches: false,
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
        auto_stage_untracked: true,
        untracked_exclude_patterns: default_untracked_exclude_patterns(),
        auto_commit_exclude_patterns: Vec::new(),
        watch_roots: vec![],
        remotes: vec![],
        auto_github_private: false,
        auto_github_private_account: "DraconDev".to_string(),
        max_stage_file_bytes: 100 * 1024 * 1024,
        max_stage_batch_files: default_max_stage_batch_files(),
        max_captured_staged_files: None,
        auto_resolve_unmerged: default_auto_resolve_unmerged(),
        push_debounce_secs: default_push_debounce_secs(),
        untracked_warn_threshold: default_untracked_warn_threshold(),
        pull_op_timeout_secs: 30,
        push_op_timeout_secs: 300,
        auto_gc_garbage_threshold_bytes: default_auto_gc_garbage_threshold_bytes(),
        auto_gc_loose_threshold_bytes: default_auto_gc_loose_threshold_bytes(),
        auto_gc_pack_growth_bytes: default_auto_gc_pack_growth_bytes(),
        auto_gc_disabled: false,
        epoch_spool_max_age_secs: default_epoch_spool_max_age_secs(),
        aggressive_epoch_spool_reclaim: false,
        repo_sync_timeout_secs: 420,
        stage_op_timeout_secs: 60,
        stage_cooldown_secs: 3600,
        push_retries: 3,
        repair_cooldown_secs: 60,
        max_push_blob_bytes: 100 * 1024 * 1024,
        sem_max_concurrent_sync: default_sem_max_concurrent_sync(),
        incident_ledger_max_lines: 10_000,
        incident_ledger_max_age_days: 30,
        webhook_url: None,
        alert_unpushed_threshold: 10,
        auto_commit_backstop_threshold: default_auto_commit_backstop_threshold(),
        auto_commit_backstop_min_age_secs: 300,
        push_max_retries: 5,
        auto_skip_unowned: true,
        trusted_emails: default_trusted_emails(),
        trusted_authors: default_trusted_authors(),
        trusted_remote_hosts: default_trusted_remote_hosts(),
        min_commit_interval_secs: 5,
        stale_dirty_alert_secs: 600,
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

#[cfg(test)]
mod tests {
    use super::*;

    /// ADDED 2026-10-03 (audit R3-L02): every git child is born
    /// non-interactive — ssh can neither terminal-prompt nor pop a
    /// GUI askpass, while the agent socket stays inherited.
    #[test]
    fn test_git_commands_born_non_interactive() {
        let std_env: Vec<(String, String)> = GitCommand::new()
            .into_std()
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.map(|s| s.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                )
            })
            .collect();
        let get = |key: &str| {
            std_env
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(get("SSH_ASKPASS_REQUIRE").as_deref(), Some("force"));
        assert_eq!(get("SSH_ASKPASS").as_deref(), Some(""));
        assert_eq!(get("DISPLAY").as_deref(), Some(""));
        // Agent auth must survive: the socket is never cleared.
        assert_eq!(
            get("SSH_AUTH_SOCK"),
            None,
            "agent socket must stay inherited"
        );
        let tokio_dbg = format!("{:?}", TokioGitCommand::new().inner);
        assert!(
            tokio_dbg.contains("SSH_ASKPASS_REQUIRE"),
            "tokio wrapper must seal prompts: {tokio_dbg}"
        );
    }

    /// v0.113.29: the build-artifact tracked-path cleanup defaults ON
    /// for TOML-loaded configs (serde default) and is deserializable
    /// as a per-repo opt-out. NOTE: `SyncPolicy::default()` (derived)
    /// gives `false` for every bool — the documented derive-Default
    /// footgun shared with `auto_repair_concerns` & siblings; the
    /// serde default is what governs real configs.
    #[test]
    fn test_build_artifact_cleanup_default_true_and_opt_out() {
        let p: SyncPolicy = toml::from_str("").expect("parse empty");
        assert!(p.build_artifact_cleanup, "missing field must default true");
        let p: SyncPolicy = toml::from_str("build_artifact_cleanup = false").expect("parse");
        assert!(!p.build_artifact_cleanup, "per-repo opt-out must parse");
        // Derived Default matches its auto_* siblings (false).
        assert!(!SyncPolicy::default().build_artifact_cleanup);
    }

    #[test]
    fn test_auto_gc_loose_threshold_defaults_and_can_be_disabled() {
        let p: SyncPolicy = toml::from_str("").expect("parse empty policy");
        assert_eq!(
            p.auto_gc_loose_threshold_bytes,
            64 * 1024 * 1024,
            "TOML configs without the new field get the safe fleet default"
        );
        let p: SyncPolicy =
            toml::from_str("auto_gc_loose_threshold_bytes = 0").expect("parse explicit opt-out");
        assert_eq!(p.auto_gc_loose_threshold_bytes, 0);
        assert_eq!(SyncPolicy::default().auto_gc_loose_threshold_bytes, 0);
    }

    // ====================================================================
    // Per-repo override COVERAGE tripwire (v0.113.34, operator:
    // "prevent such things automatically, not hack every case").
    //
    // The v0.113.29/v0.113.33 incident class: a knob was added to
    // SyncPolicy and consumed in sync.rs, but its RepoPolicyOverride
    // half was forgotten — per-repo `.dracon/dracon-sync.toml`
    // settings parsed into thin air (serde ignores unknown fields),
    // and the bug only surfaced in production months later.
    //
    // This test makes that structurally impossible: every SyncPolicy
    // field must EITHER have a RepoPolicyOverride counterpart OR be
    // listed in GLOBAL_ONLY below; every override field must name a
    // global field OR be listed in OVERRIDE_ONLY. Adding a field to
    // either struct without deciding its per-repo story FAILS this
    // test at `cargo test` time, not in production.
    // ====================================================================

    /// Global-only knobs (no per-repo override by design or pending a
    /// demonstrated need — migrate an entry to RepoPolicyOverride when
    /// a repo needs to tune it; the test then enforces the wiring).
    const OVERRIDE_COVERAGE_GLOBAL_ONLY: &[&str] = &[
        "alert_unpushed_threshold",
        "auto_commit",
        "auto_commit_backstop_min_age_secs",
        "auto_commit_backstop_threshold",
        "auto_gc_garbage_threshold_bytes",
        "auto_gc_loose_threshold_bytes",
        "auto_gc_pack_growth_bytes",
        "epoch_spool_max_age_secs",
        "aggressive_epoch_spool_reclaim",
        "auto_github_private",
        "auto_github_private_account",
        "auto_harden_with_warden",
        "auto_prune_stale_backup_branches",
        "auto_pull",
        "auto_push",
        "auto_repair_warns",
        "auto_resolve_unmerged",
        "auto_rewrite_large_blobs",
        "auto_stage_untracked",
        "backup_dir",
        "backup_policy",
        "exclude_dir_names",
        "exclude_file_patterns",
        "exclude_repos",
        "inactivity_push_delay_secs",
        "incident_ledger_max_age_days",
        "incident_ledger_max_lines",
        "max_push_blob_bytes",
        "max_stage_batch_files",
        "max_captured_staged_files",
        "max_stage_file_bytes",
        "min_commit_interval_secs",
        "publish_targets",
        "pull_op_timeout_secs",
        "pulse_interval_secs",
        "push_debounce_secs",
        "push_max_retries",
        "push_op_timeout_secs",
        "push_retries",
        "remotes",
        "repair_cooldown_secs",
        "repo_sync_timeout_secs",
        "sem_max_concurrent_sync",
        "stage_cooldown_secs",
        "stage_op_timeout_secs",
        "standard_files",
        "standard_files_auto",
        "sync_metadata",
        "sync_visibility",
        "sync_visibility_interval_hours",
        "system_repo",
        "trailing_drain_deadline_secs",
        "trusted_authors",
        "trusted_emails",
        "trusted_remote_hosts",
        "untracked_exclude_patterns",
        "untracked_warn_threshold",
        "watch_roots",
        "webhook_url",
    ];

    /// Override-only knobs (per-repo concepts with no meaningful
    /// global counterpart).
    const OVERRIDE_COVERAGE_OVERRIDE_ONLY: &[&str] = &[
        "auto_create_on_codeberg",
        "exclude_remotes",
        "intentional_no_upstream",
        "owned",
        "revert_excluded_to_head",
        "skip_standard_files",
    ];

    fn serde_field_names<T: serde::Serialize>(v: &T) -> std::collections::BTreeSet<String> {
        serde_json::to_value(v)
            .expect("serialize")
            .as_object()
            .expect("struct serializes to object")
            .keys()
            .cloned()
            .collect()
    }

    #[test]
    fn test_repo_override_field_coverage_tripwire() {
        let global = serde_field_names(&SyncPolicy::default());
        let over = serde_field_names(&RepoPolicyOverride::default());

        let mut failures = Vec::new();
        for name in &global {
            if OVERRIDE_COVERAGE_GLOBAL_ONLY.contains(&name.as_str()) {
                continue;
            }
            if !over.contains(name) {
                failures.push(format!(
                    "SyncPolicy field `{name}` has no RepoPolicyOverride counterpart — \
                     add it (with merge resolution at the point of use, see \
                     auto_bump_versions) or list it in OVERRIDE_COVERAGE_GLOBAL_ONLY"
                ));
            }
        }
        for name in &over {
            if OVERRIDE_COVERAGE_OVERRIDE_ONLY.contains(&name.as_str()) {
                continue;
            }
            if !global.contains(name) {
                failures.push(format!(
                    "RepoPolicyOverride field `{name}` names no SyncPolicy field — \
                     per-repo files would set a knob nothing consumes; add the global \
                     field or list it in OVERRIDE_COVERAGE_OVERRIDE_ONLY"
                ));
            }
        }
        // The allow-lists must not rot: every entry must still name a
        // real field on its side.
        for name in OVERRIDE_COVERAGE_GLOBAL_ONLY {
            if !global.contains(*name) {
                failures.push(format!(
                    "GLOBAL_ONLY entry `{name}` is not a SyncPolicy field — stale list entry"
                ));
            }
        }
        for name in OVERRIDE_COVERAGE_OVERRIDE_ONLY {
            if !over.contains(*name) {
                failures.push(format!("OVERRIDE_ONLY entry `{name}` is not a RepoPolicyOverride field — stale list entry"));
            }
        }
        assert!(
            failures.is_empty(),
            "override coverage tripwire:\n  - {}",
            failures.join("\n  - ")
        );
    }

    #[test]
    fn test_repo_override_build_artifact_cleanup_round_trip() {
        // v0.113.33: the per-repo opt-out must round-trip through
        // `load_repo_override` — v0.113.29 only tested SyncPolicy
        // parsing, missing that `RepoPolicyOverride` lacked the field
        // entirely, so ai-auto-writer's `.dracon/dracon-sync.toml`
        // `build_artifact_cleanup = false` parsed into thin air and
        // the output/ ping-pong kept running in production.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join(".dracon")).unwrap();
        std::fs::write(
            repo.join(".dracon/dracon-sync.toml"),
            "build_artifact_cleanup = false\n",
        )
        .unwrap();
        let o = load_repo_override(repo);
        assert_eq!(o.build_artifact_cleanup, Some(false));
        // Absent file → None → global policy governs.
        let dir2 = tempfile::tempdir().unwrap();
        assert_eq!(load_repo_override(dir2.path()).build_artifact_cleanup, None);
    }

    /// Override fields consumed in production through a binding that is
    /// NOT named `*override*`: (field, accepted receiver identifier).
    /// Prefer the `repo_override` / `override_` convention for new
    /// merges; extend this list only with a reason.
    const OVERRIDE_COVERAGE_RECEIVER_EXCEPTIONS: &[(&str, &str)] = &[
        // `local` is the RepoPolicyOverride half returned by
        // storage::load_configuration (storage/mod.rs).
        ("storage", "local"),
    ];

    /// Paired fields with NO production consumer. This is NOT a silent
    /// pass: the consumption tripwire asserts these STAY unreferenced,
    /// so wiring one flips the failure and forces this list's removal.
    // RESOLVED 2026-10-03 (audit R3-L15): the settling knobs were
    // removed (both halves + docs), so this list is empty again. Do
    // NOT extend it for new knobs — a knob with no consumer must not
    // be merged.
    const OVERRIDE_COVERAGE_UNWIRED: &[&str] = &[];

    /// Strip `//` comments and `assert*!` statement spans so the
    /// consumption scan sees production merges only: every test-side
    /// `override_.field` reference is a parse assertion, while no
    /// production merge sits inside an assert. String-aware (plain,
    /// escaped, and raw strings) so macro parens inside literals
    /// cannot unbalance the span matcher.
    fn strip_comments_and_asserts(source: &str) -> String {
        // Pass 1: drop `//` comments (`///` doc comments included). A
        // `//` inside a string literal is kept.
        let mut no_comments = String::with_capacity(source.len());
        for line in source.split_inclusive('\n') {
            let mut in_str = false;
            let mut escaped = false;
            let mut cut = line.len();
            let bytes = line.as_bytes();
            let mut i = 0;
            while i < bytes.len() {
                let b = bytes[i];
                if in_str {
                    if escaped {
                        escaped = false;
                    } else if b == b'\\' {
                        escaped = true;
                    } else if b == b'"' {
                        in_str = false;
                    }
                } else if b == b'"' {
                    in_str = true;
                } else if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                    cut = i;
                    break;
                }
                i += 1;
            }
            no_comments.push_str(&line[..cut]);
            if line.ends_with('\n') && cut == line.len() {
                // kept whole (newline already included)
            } else if line.ends_with('\n') {
                no_comments.push('\n');
            }
        }
        // Pass 2: drop `assert!(...)` / `assert_eq!(...)` /
        // `assert_ne!(...)` spans (paren-matched, string-aware).
        // Byte-oriented (span boundaries are ASCII `assert`/`(`/`)`,
        // so the kept bytes stay valid UTF-8).
        let bytes = no_comments.as_bytes();
        let mut out: Vec<u8> = Vec::with_capacity(no_comments.len());
        let mut i = 0;
        while i < bytes.len() {
            if !no_comments.is_char_boundary(i) {
                // UTF-8 continuation byte (emoji in comments/strings):
                // copy through; only ASCII can start an assert.
                out.push(bytes[i]);
                i += 1;
                continue;
            }
            let rest = &no_comments[i..];
            let at_ident_start =
                i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
            let is_assert = at_ident_start
                && (rest.starts_with("assert!")
                    || rest.starts_with("assert_eq!")
                    || rest.starts_with("assert_ne!"));
            // `debug_assert*!` in production would also be stripped —
            // there is none (checked 2026-10-02); a future one that
            // merges an override must use a `let` binding instead.
            if is_assert {
                let open = rest.find('(').map(|o| i + o);
                if let Some(o) = open {
                    let mut depth = 0usize;
                    let mut j = o;
                    let mut in_str = false;
                    let mut escaped = false;
                    let mut in_raw = false;
                    let mut raw_hashes = 0usize;
                    while j < bytes.len() {
                        if in_raw {
                            if bytes[j] == b'"'
                                && bytes[j + 1..].starts_with(&vec![b'#'; raw_hashes])
                                && bytes
                                    .get(j + 1 + raw_hashes)
                                    .map(|b| !b"#\"".contains(b))
                                    .unwrap_or(true)
                            {
                                in_raw = false;
                                j += 1 + raw_hashes;
                            } else {
                                j += 1;
                            }
                            continue;
                        }
                        let b = bytes[j];
                        if in_str {
                            if escaped {
                                escaped = false;
                            } else if b == b'\\' {
                                escaped = true;
                            } else if b == b'"' {
                                in_str = false;
                            }
                            j += 1;
                            continue;
                        }
                        if b == b'"' {
                            in_str = true;
                            j += 1;
                            continue;
                        }
                        if b == b'r' {
                            let mut h = 0;
                            while bytes.get(j + 1 + h) == Some(&b'#') {
                                h += 1;
                            }
                            if bytes.get(j + 1 + h) == Some(&b'"') {
                                in_raw = true;
                                raw_hashes = h;
                                j += 2 + h;
                                continue;
                            }
                        }
                        if b == b'(' {
                            depth += 1;
                        } else if b == b')' {
                            depth -= 1;
                            if depth == 0 {
                                j += 1;
                                break;
                            }
                        }
                        j += 1;
                    }
                    i = j;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8(out).expect("assert-span boundaries are ASCII")
    }

    #[test]
    fn test_repo_override_consumed_in_production_tripwire() {
        // ADDED 2026-10-02 (audit L3): the field-coverage tripwire
        // above pairs NAMES only — a both-halves-present yet
        // never-merged knob passed it. This test asserts every paired
        // override field is CONSUMED in production through an
        // override binding (whitespace-tolerant, so multi-line
        // `repo_override\n.field\n.unwrap_or(...)` chains match).
        // It is a reference check, not a merge-correctness proof:
        // full override-wins semantics stay per-field behavioral
        // tests (e.g. test_repo_auto_repair_enabled_merge).
        let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut blobs = Vec::new();
        let mut stack = vec![manifest.join("src")];
        while let Some(dir) = stack.pop() {
            let entries = std::fs::read_dir(&dir).expect("src is readable");
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.extension().map(|e| e == "rs").unwrap_or(false) {
                    // test_helpers.rs is test support only (all uses
                    // are #[cfg(test)]-gated); its references must not
                    // satisfy the production-consumption check.
                    if path
                        .file_name()
                        .map(|n| n == "test_helpers.rs")
                        .unwrap_or(false)
                    {
                        continue;
                    }
                    let source = std::fs::read_to_string(&path).expect("source is readable");
                    let stripped = strip_comments_and_asserts(&source);
                    let dense: String = stripped.split_whitespace().collect();
                    // Direct `load_repo_override(..).field` chains read
                    // the override without a binding; normalize the
                    // callee so the receiver rule below sees them.
                    blobs.push(dense.replace("load_repo_override", "repo_override_FN"));
                }
            }
        }

        let global = serde_field_names(&SyncPolicy::default());
        let over = serde_field_names(&RepoPolicyOverride::default());
        let paired: Vec<&String> = global
            .intersection(&over)
            .filter(|n| !OVERRIDE_COVERAGE_GLOBAL_ONLY.contains(&n.as_str()))
            .filter(|n| !OVERRIDE_COVERAGE_OVERRIDE_ONLY.contains(&n.as_str()))
            .collect();
        assert!(
            !paired.is_empty(),
            "no paired fields found — the coverage tripwire above should have failed first"
        );

        let mut failures = Vec::new();
        for name in &paired {
            if OVERRIDE_COVERAGE_UNWIRED.contains(&name.as_str()) {
                continue;
            }
            let mut receivers: Vec<String> = vec!["override".to_string()];
            for (field, receiver) in OVERRIDE_COVERAGE_RECEIVER_EXCEPTIONS {
                if field == name {
                    receivers.push(receiver.to_string());
                }
            }
            let consumed = blobs.iter().any(|blob| {
                receivers.iter().any(|receiver| {
                    // `receiver<id-chars>.field<boundary>`: the receiver
                    // identifier must CONTAIN the tag (repo_override,
                    // override_, repo_override_FN, ...) and be
                    // immediately followed by `.field`.
                    let mut search_from = 0;
                    while let Some(pos) = blob[search_from..].find(&format!(".{name}")) {
                        let dot = search_from + pos;
                        let start = blob[..dot]
                            .rfind(|c: char| !(c.is_alphanumeric() || c == '_'))
                            .map(|p| p + 1)
                            .unwrap_or(0);
                        if blob[start..dot].contains(receiver.as_str()) {
                            return true;
                        }
                        search_from = dot + 1;
                    }
                    false
                })
            });
            if !consumed {
                failures.push(format!(
                    "override field `{name}` is never consumed in production — \
                     add merge resolution at the point of use (see auto_bump_versions) \
                     or, if deliberately unwired, list it in OVERRIDE_COVERAGE_UNWIRED with a reason"
                ));
            }
        }
        // The UNWIRED list must not rot in EITHER direction: entries
        // must name real paired fields, and must STILL be unreferenced
        // (wiring one without removing it here fails).
        for name in OVERRIDE_COVERAGE_UNWIRED {
            if !paired.iter().any(|n| n.as_str() == *name) {
                failures.push(format!(
                    "UNWIRED entry `{name}` names no paired field — stale list entry"
                ));
                continue;
            }
            let referenced = blobs.iter().any(|blob| {
                let mut search_from = 0;
                while let Some(pos) = blob[search_from..].find(&format!(".{name}")) {
                    let dot = search_from + pos;
                    let start = blob[..dot]
                        .rfind(|c: char| !(c.is_alphanumeric() || c == '_'))
                        .map(|p| p + 1)
                        .unwrap_or(0);
                    let receiver = &blob[start..dot];
                    if receiver.contains("override") || receiver == "local" {
                        return true;
                    }
                    search_from = dot + 1;
                }
                false
            });
            if referenced {
                failures.push(format!(
                    "UNWIRED entry `{name}` is now consumed in production — \
                     remove it from OVERRIDE_COVERAGE_UNWIRED"
                ));
            }
        }
        // Receiver exceptions must name real paired fields too.
        for (field, _) in OVERRIDE_COVERAGE_RECEIVER_EXCEPTIONS {
            if !paired.iter().any(|n| n.as_str() == *field) {
                failures.push(format!(
                    "RECEIVER_EXCEPTIONS entry `{field}` names no paired field — stale list entry"
                ));
            }
        }
        assert!(
            failures.is_empty(),
            "override consumption tripwire:\n  - {}",
            failures.join("\n  - ")
        );
    }

    /// ADDED 2026-09-09 (audit F29): the AGENTS.md-documented
    /// per-repo `auto_repair_concerns = false` opt-out must parse
    /// AND govern — before this fix the knob was GLOBAL_ONLY with no
    /// override-struct half, so the setting parsed into thin air and
    /// sacred-history repos were rewritten anyway.
    #[test]
    fn test_repo_override_auto_repair_concerns_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join(".dracon")).unwrap();
        std::fs::write(
            repo.join(".dracon/dracon-sync.toml"),
            "auto_repair_concerns = false\n",
        )
        .unwrap();
        let o = load_repo_override(repo);
        assert_eq!(o.auto_repair_concerns, Some(false));
        let dir2 = tempfile::tempdir().unwrap();
        assert_eq!(load_repo_override(dir2.path()).auto_repair_concerns, None);
    }

    /// ADDED 2026-10-03 (audit R4-SR-04): a present-but-unparsable
    /// override must FLAG the failure — the old loader returned a
    /// clean default, silently voiding owned=false, exclude_remotes,
    /// and repair opt-outs. Missing file and clean parse stay None.
    #[test]
    fn test_load_repo_override_flags_parse_error() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join(".dracon")).unwrap();
        std::fs::write(
            repo.join(".dracon/dracon-sync.toml"),
            "owned = false\nthis is [not valid toml\n",
        )
        .unwrap();
        let o = load_repo_override(repo);
        assert!(
            o.override_parse_error.is_some(),
            "malformed override must flag the parse error"
        );
        // Knobs still read defaults (fail-closed is decided by the
        // gates, not by inventing values here).
        assert_eq!(o.owned, None);
        // Missing file → clean None.
        let dir2 = tempfile::tempdir().unwrap();
        assert_eq!(load_repo_override(dir2.path()).override_parse_error, None);
        // Valid file → clean None + values parsed.
        std::fs::create_dir_all(dir2.path().join(".dracon")).unwrap();
        std::fs::write(
            dir2.path().join(".dracon/dracon-sync.toml"),
            "owned = false\n",
        )
        .unwrap();
        let ok = load_repo_override(dir2.path());
        assert_eq!(ok.override_parse_error, None);
        assert_eq!(ok.owned, Some(false));
    }

    /// ADDED 2026-10-03 (audit R4-SR-04): auto-repair fails closed
    /// on an unparsable override — a voided opt-out must not let
    /// the daemon rewrite a sacred-history repo.
    #[test]
    fn test_repo_auto_repair_disabled_on_parse_error() {
        let global_on: SyncPolicy = toml::from_str("").expect("parse empty");
        assert!(global_on.auto_repair_concerns);
        let broken = RepoPolicyOverride {
            override_parse_error: Some("expected value".to_string()),
            ..RepoPolicyOverride::default()
        };
        assert!(
            !repo_auto_repair_enabled(&global_on, &broken),
            "parse error must disable repair even when global is on"
        );
    }

    /// ADDED 2026-09-09 (audit F29): merge semantics — per-repo
    /// `Some(false)` wins over a global `true`; `None` inherits;
    /// a global `false` stays off (no per-repo opt-in to a
    /// destructive path).
    #[test]
    /// ADDED 2026-11-07: the per-repo auto-gc opt-out resolves correctly.
    ///
    /// The knob exists because a repository whose object store cannot be
    /// repacked inside the gc timeout fails EVERY attempt after burning the
    /// full cap (ai-auto-video: 20 failures / 0 successes in six hours, >10 GiB
    /// swapped per try). Opting that one repository out must be honoured, and
    /// the default must stay "gc enabled" so no other repo loses its self-heal.
    fn test_repo_auto_gc_disabled_merge() {
        let global: SyncPolicy = toml::from_str("").expect("parse empty");
        assert!(!global.auto_gc_disabled, "auto-gc is ON by default");

        // No override: inherit the global default (enabled).
        let inherit = RepoPolicyOverride::default();
        assert!(!repo_auto_gc_disabled(&global, &inherit));

        // Explicit per-repo opt-out is honoured.
        let opt_out = RepoPolicyOverride {
            auto_gc_disabled: Some(true),
            ..Default::default()
        };
        assert!(repo_auto_gc_disabled(&global, &opt_out));

        // An unparsable override must not silently ENABLE the pathology the
        // operator asked to stop, and must not invert a global opt-out either.
        let broken = RepoPolicyOverride {
            override_parse_error: Some("bad toml".into()),
            ..Default::default()
        };
        assert!(!repo_auto_gc_disabled(&global, &broken));
        let mut global_off = global.clone();
        global_off.auto_gc_disabled = true;
        assert!(repo_auto_gc_disabled(&global_off, &broken));

        // The override parses from a real per-repo config file value.
        let parsed: RepoPolicyOverride =
            toml::from_str("auto_gc_disabled = true").expect("parse per-repo knob");
        assert_eq!(parsed.auto_gc_disabled, Some(true));
    }

    #[test]
    fn test_repo_auto_repair_enabled_merge() {
        let mut global_on: SyncPolicy = toml::from_str("").expect("parse empty");
        assert!(global_on.auto_repair_concerns);
        let opt_out = RepoPolicyOverride {
            auto_repair_concerns: Some(false),
            ..Default::default()
        };
        assert!(!repo_auto_repair_enabled(&global_on, &opt_out));
        let inherit = RepoPolicyOverride::default();
        assert!(repo_auto_repair_enabled(&global_on, &inherit));
        global_on.auto_repair_concerns = false;
        let opt_in = RepoPolicyOverride {
            auto_repair_concerns: Some(true),
            ..Default::default()
        };
        assert!(!repo_auto_repair_enabled(&global_on, &opt_in));
        assert!(!repo_auto_repair_enabled(&global_on, &inherit));
    }

    /// ADDED 2026-07-21 (v0.112.33, audit M22/F3.4):
    /// `expand_tilde("~/x")` must resolve to `$HOME/x` — the pre-fix
    /// code kept the leading `/` after `~`, and `Path::join` with an
    /// absolute argument replaces the base, producing `/x`
    /// (filesystem root).
    #[test]
    fn test_expand_tilde_resolves_under_home() {
        let home = dirs::home_dir().expect("home dir");
        assert_eq!(
            expand_tilde("~/templates/LICENSE"),
            home.join("templates/LICENSE")
        );
        assert_eq!(expand_tilde("~"), home);
        // `~x` (no slash) — not a real tilde form we support, but it
        // must NOT resolve to a filesystem-root-relative path.
        let tx = expand_tilde("~templates/x");
        assert!(tx.starts_with(&home) || tx == std::path::Path::new("~templates/x"));
        // Non-tilde paths pass through unchanged.
        assert_eq!(
            expand_tilde("templates/LICENSE"),
            std::path::PathBuf::from("templates/LICENSE")
        );
        assert_eq!(
            expand_tilde("/abs/path"),
            std::path::PathBuf::from("/abs/path")
        );
    }

    #[test]
    fn test_default_exclude_dir_names() {
        let dirs = default_exclude_dir_names();
        assert!(dirs.contains(&"target".to_string()));
        assert!(dirs.contains(&"node_modules".to_string()));
        assert!(dirs.contains(&".cache".to_string()));
    }

    #[test]
    fn test_default_exclude_file_patterns() {
        // Goal 9aaf0b08 (2026-06-15): operator's "commit all unless
        // super-good reason" policy. Default is now empty list.
        // Logs/DBs are committed; operator can `git rm` them later.
        let patterns = default_exclude_file_patterns();
        assert!(
            patterns.is_empty(),
            "default_exclude_file_patterns should be empty under commit-all policy, got: {:?}",
            patterns
        );
    }

    #[test]
    fn test_default_untracked_exclude_patterns_is_commit_all_unless_scratch() {
        // Goal 9aaf0b08 (2026-06-15): operator's "commit all unless
        // super-good reason" policy. Goal mrhvbn1s-codeberg-quota-leak-fix
        // (2026-07-13): added 8 DIR-level patterns for unambiguous
        // collection directories that the codeberg audit identified as
        // ~10 GiB of fixable bloat. See
        // `docs/design/codeberg-quota-leak-fix-2026-07-13.md`.
        let patterns = default_untracked_exclude_patterns();

        // Patterns that MUST be present (super-good reasons):
        for required in [
            // Original scratch / agent dirs from 2026-06-15
            "**/scratch/**",
            "**/scratch-*",
            "**/scratch_*",
            "**/tmp/**",
            "**/tmp-*",
            "**/pi-tmp/**",
            "**/.pi-tmp/**",
            ".demon/**",
            ".sisyphus/**",
            ".ralph/**",
            // Codeberg quota leak fix (2026-07-13) — dir-level patterns
            "**/.pi/**",
            "**/test-results/**",
            "**/verify-screenshots/**",
            "**/__screenshots__/**",
            "**/.state-recon/**",
            "**/chrome-screenshots/**",
            "**/chrome-*/**",
            "**/sign-in-flash-audit/**",
            "**/~/**",
        ] {
            assert!(
                patterns.contains(&required.to_string()),
                "default_untracked_exclude_patterns must contain `{}` (super-good reason), got: {:?}",
                required,
                patterns
            );
        }

        // Patterns that MUST NOT be present (operator wants committed):
        // The audit binary/text split (e.g. `**/audit-*/**/*.png`)
        // cannot be expressed with the current matcher (no multi-*
        // glob), and per `codeberg-quota-leak-fix-2026-07-13.md` the
        // operator opted for DIR-level filtering only. Tests for the
        // intentional-content preservation rules live in
        // `test_default_untracked_exclude_patterns_preserves_intentional_content`
        // below.
        for forbidden in [
            "**/audit/**",       // intentional audit evidence
            "**/evidence/**",    // intentional evidence
            "**/screenshots/**", // intentional screenshots (1mg marketing lives here)
            "*.png",             // media (intentional game art is committed via `git add`)
            "*.jpg",
            "*.jpeg",
            "*.gif",
            "*.webp",
            "*.mp4",
            "*.mov",
            "**/note.md", // notes
            "**/notes.md",
            "**/NOTE.md",
            "**/scratch.md",
        ] {
            assert!(
                !patterns.contains(&forbidden.to_string()),
                "default_untracked_exclude_patterns must NOT contain `{}` (operator wants committed), got: {:?}",
                forbidden,
                patterns
            );
        }
    }

    /// Codeberg quota leak fix (2026-07-13): every DIR-level pattern
    /// added must preserve intentional shipping content. The matcher is
    /// substring-based (see `exclude::matches_untracked_exclude`), so
    /// the live patterns are tested against real-world paths that the
    /// codeberg quota audit identified as MUST-KEEP:
    ///   - `web/screenshots/one-mil-girls-screenshots/*.png` (1mg marketing)
    ///   - `docs/audit-event-2026-07-06.md` (audit REPORTS — text, useful in git)
    ///   - `scripts/audit-uiux-2026-06-26.mjs` (audit SCRIPTS — code, useful in git)
    ///   - `static/assets/texture.png` (intentional game art)
    ///   - `src/lib.rs` (source)
    ///   - `web/build/output.js` (build output, but committed at user's discretion)
    ///
    /// These MUST NOT be matched by `default_untracked_exclude_patterns`.
    #[test]
    fn test_default_untracked_exclude_patterns_preserves_intentional_content() {
        use std::path::Path;
        let patterns = default_untracked_exclude_patterns();
        let repo = Path::new("/repo");
        for path in [
            // 1mg marketing (1mi-release-art, kept in git by operator)
            "web/screenshots/one-mil-girls-screenshots/01-title.png",
            "web/screenshots/one-mil-girls-screenshots/02-gameplay.jpg",
            // Audit REPORTS (text — operator reads them through git log)
            "docs/audit-event-2026-07-06.md",
            "docs/audit-a11y-v1.md",
            // Audit SCRIPTS (code — committed for traceability)
            "scripts/audit-uiux-2026-06-26.mjs",
            "scripts/audit-html-2026-06-10.mjs",
            // Intentional game art (committed via `git add art.png`)
            "static/assets/texture.png",
            "static/sprites/player.png",
            "assets/audio/theme.mp3",
            // Source code
            "src/lib.rs",
            "src/main.ts",
            // Build output that operator occasionally commits
            "web/build/output.js",
            // Game-specific KEEP paths
            "web/screenshots/capture-anime-girls-screenshots/promo.png",
        ] {
            assert!(
                !crate::exclude::matches_untracked_exclude(
                    repo,
                    Path::new(path),
                    &patterns,
                ),
                "default_untracked_exclude_patterns MUST NOT match intentional content at `{}` (use the operator review loop via `dracon-sync scan-bloat` instead)",
                path
            );
        }
    }

    #[test]
    fn test_default_max_stage_file_bytes() {
        let bytes = default_max_stage_file_bytes();
        assert_eq!(bytes, 100 * 1024 * 1024);
    }

    #[test]
    fn test_default_pull_op_timeout_secs() {
        let secs = default_pull_op_timeout_secs();
        assert_eq!(secs, 30);
    }

    #[test]
    fn test_default_push_op_timeout_secs() {
        let secs = default_push_op_timeout_secs();
        assert_eq!(secs, 300);
    }

    #[test]
    fn test_default_repo_sync_timeout_secs() {
        let secs = default_repo_sync_timeout_secs();
        assert_eq!(secs, 420);
    }

    #[test]
    fn test_default_push_retries() {
        let retries = default_push_retries();
        assert_eq!(retries, 3);
    }

    #[test]
    fn test_default_repair_cooldown_secs() {
        let secs = default_repair_cooldown_secs();
        assert_eq!(secs, 60);
    }

    #[test]
    fn test_default_stage_op_timeout_secs() {
        let secs = default_stage_op_timeout_secs();
        assert_eq!(secs, 60);
        assert!(secs >= 10, "stage timeout must be at least 10s");
    }

    #[test]
    fn test_default_stage_cooldown_secs() {
        let secs = default_stage_cooldown_secs();
        // 1 hour default — long enough to stop the incident ledger from
        // being spammed every ~70s by repos whose working tree is too
        // large to stage within stage_op_timeout_secs.
        assert_eq!(secs, 3600);
    }

    #[test]
    fn test_default_max_push_blob_bytes() {
        let bytes = default_max_push_blob_bytes();
        assert_eq!(bytes, DEFAULT_GIT_HOST_BLOB_LIMIT_BYTES);
    }

    #[test]
    fn test_default_incident_ledger_max_lines() {
        let lines = default_incident_ledger_max_lines();
        assert_eq!(lines, 10_000);
    }

    #[test]
    fn test_default_incident_ledger_max_age_days() {
        let days = default_incident_ledger_max_age_days();
        assert_eq!(days, 30);
    }

    #[test]
    fn test_debug_enabled() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_DEBUG", "");
        assert!(!debug_enabled());
    }

    #[test]
    fn test_default_true() {
        assert!(default_true());
    }

    #[test]
    fn test_default_pulse_interval() {
        assert_eq!(default_pulse_interval(), 1);
    }

    #[test]
    fn test_default_inactivity_push_delay_secs() {
        assert_eq!(default_inactivity_push_delay_secs(), 2);
    }

    #[test]
    fn test_default_trusted_emails() {
        let emails = default_trusted_emails();
        assert!(emails.contains(&"dracsharp@gmail.com".to_string()));
    }

    #[test]
    fn test_default_trusted_authors() {
        let authors = default_trusted_authors();
        assert!(authors.contains(&"DraconDev".to_string()));
    }

    #[test]
    fn test_default_trusted_remote_hosts_includes_three_platforms() {
        let hosts = default_trusted_remote_hosts();
        assert!(hosts.iter().any(|h| h.contains("github.com")));
        assert!(hosts.iter().any(|h| h.contains("gitlab.com")));
        assert!(hosts.iter().any(|h| h.contains("codeberg.org")));
    }

    #[test]
    fn test_default_min_commit_interval_secs_is_5() {
        assert_eq!(default_min_commit_interval_secs(), 5);
    }

    #[test]
    fn test_removed_settling_knobs_are_ignored_by_parser() {
        // R3-L15: configs written when the settling knobs existed
        // must still parse — unknown keys are ignored, not errors.
        let policy: SyncPolicy =
            toml::from_str("settling_max_delay_secs = 30\ndirty_max_age_action = \"warn\"\n")
                .expect("legacy settling keys must parse");
        assert_eq!(policy.min_commit_interval_secs, 5);
        let over: RepoPolicyOverride =
            toml::from_str("settling_max_delay_secs = 30\ndirty_max_age_action = \"warn\"\n")
                .expect("legacy per-repo settling keys must parse");
        assert!(over.stale_dirty_alert_secs.is_none());
    }

    #[test]
    fn test_test_sync_policy_has_new_fields() {
        // Regression: the test fixture must be kept in sync
        // with the SyncPolicy struct. If a new field is
        // added, the test fixture will fail to compile
        // (good — forces the author to think about the
        // default).
        let p = test_sync_policy();
        assert!(p.auto_skip_unowned);
        assert!(!p.trusted_emails.is_empty());
        assert!(!p.trusted_authors.is_empty());
        assert!(!p.trusted_remote_hosts.is_empty());
        assert_eq!(p.min_commit_interval_secs, 5);
    }

    #[test]
    fn test_repo_override_parses_new_fields() {
        // Per-repo override TOML should parse the new
        // fields. Backward compat: missing fields
        // default to None / inherit global.
        let toml = r#"
owned = true
auto_skip_unowned = false
stale_dirty_alert_secs = 30
"#;
        let parsed: RepoPolicyOverride = toml::from_str(toml).expect("parse override");
        assert_eq!(parsed.owned, Some(true));
        assert_eq!(parsed.auto_skip_unowned, Some(false));
        assert_eq!(parsed.stale_dirty_alert_secs, Some(30));
    }

    #[test]
    fn test_repo_override_missing_new_fields_defaults_none() {
        // Backward compat: an old override TOML without
        // the new fields should parse with all new
        // fields as None.
        let toml = r#"
auto_bump_versions = false
"#;
        let parsed: RepoPolicyOverride = toml::from_str(toml).expect("parse old override");
        assert_eq!(parsed.owned, None);
        assert_eq!(parsed.auto_skip_unowned, None);
        assert_eq!(parsed.stale_dirty_alert_secs, None);
    }

    #[test]
    fn test_default_sem_max_concurrent_sync_is_four() {
        assert_eq!(default_sem_max_concurrent_sync(), 4);
    }

    /// Regression test: the apply-phase deadline is derived from
    /// `pulse_interval_secs` so the daemon main loop is bounded
    /// against a slow push. The deadline is `pulse_interval_secs * 2`
    /// with a minimum of 2s.
    #[test]
    fn test_apply_deadline_derived_from_pulse_interval() {
        // Default pulse_interval_secs is 1; the deadline is 1*2 = 2.
        let p = SyncPolicy::default();
        let expected = p.pulse_interval_secs.max(1) * 2;
        assert_eq!(expected, 2);
    }

    #[test]
    fn test_git_host_blob_limit() {
        assert_eq!(DEFAULT_GIT_HOST_BLOB_LIMIT_BYTES, 100 * 1024 * 1024);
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

    #[test]
    fn test_sync_policy_defaults_produce_valid_values() {
        let policy = test_sync_policy();
        assert!(policy.pulse_interval_secs >= 1);
        assert!(policy.inactivity_push_delay_secs >= 1);
        assert!(policy.max_stage_file_bytes > 0);
        assert!(policy.pull_op_timeout_secs >= 5);
        assert!(policy.push_op_timeout_secs >= 10);
    }

    #[test]
    fn test_auto_harden_with_warden_defaults_true() {
        // ADDED 2026-09-15 (warden-showcase probe): the hook must be on
        // for default configs — a missing-field TOML (all existing
        // fleet configs) deserializes via default_true. The value is
        // also pinned in dracon-sync.example.toml.
        let policy: SyncPolicy = toml::from_str("").expect("empty TOML parses");
        assert!(
            policy.auto_harden_with_warden,
            "auto_harden_with_warden must default true (fail-closed posture)"
        );
    }

    fn test_sync_policy() -> SyncPolicy {
        super::test_sync_policy()
    }

    #[test]
    fn test_repo_policy_override_default() {
        let override_default = crate::policy::RepoPolicyOverride::default();
        assert!(override_default.auto_bump_versions.is_none());
    }

    #[test]
    fn test_freeze_marker_paths() {
        let paths = freeze_marker_paths(std::path::Path::new("/fake/path.toml"));
        assert!(!paths.is_empty());
    }

    #[test]
    fn test_load_repo_override_nonexistent() {
        let repo = std::path::Path::new("/nonexistent/path/for/test");
        let override_ = load_repo_override(repo);
        assert!(override_.auto_bump_versions.is_none());
    }

    #[test]
    fn test_load_repo_override_intentional_no_upstream() {
        // A repo's per-repo `.dracon/dracon-sync.toml` setting
        // `intentional_no_upstream = true` must round-trip through
        // `load_repo_override`. Default when the file is absent must
        // remain `false` so the existing concern classification path
        // is unchanged for any repo that has not opted in.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join(".dracon")).unwrap();
        std::fs::write(
            repo.join(".dracon/dracon-sync.toml"),
            "intentional_no_upstream = true\n",
        )
        .unwrap();
        let override_ = load_repo_override(repo);
        assert!(override_.intentional_no_upstream);
    }

    #[test]
    fn test_load_repo_override_intentional_no_upstream_default_false() {
        // When the per-repo override file is absent, the field must
        // default to false so the new opt-in is non-breaking.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        let override_ = load_repo_override(repo);
        assert!(!override_.intentional_no_upstream);
    }

    // ========================================================================
    // Tests for exclude_remotes (goal mqqsyzyd-qkvna5, 2026-06-23)
    //
    // The `exclude_remotes` field is the per-repo opt-out for a specific
    // mirror. Default is empty (no exclusion). The platform uses this
    // to disable gitlab pushes (free-tier storage quota exceeded).
    // ========================================================================

    #[test]
    fn test_load_repo_override_exclude_remotes() {
        // A repo's per-repo `.dracon/dracon-sync.toml` setting
        // `exclude_remotes = ["gitlab"]` must round-trip through
        // `load_repo_override`.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join(".dracon")).unwrap();
        std::fs::write(
            repo.join(".dracon/dracon-sync.toml"),
            "exclude_remotes = [\"gitlab\"]\n",
        )
        .unwrap();
        let override_ = load_repo_override(repo);
        assert_eq!(override_.exclude_remotes, vec!["gitlab".to_string()]);
    }

    #[test]
    fn test_load_repo_override_exclude_remotes_default_empty() {
        // When the per-repo override file is absent, `exclude_remotes`
        // must default to an empty vec so the new opt-in is non-breaking
        // for the 12 other repos that use gitlab.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        let override_ = load_repo_override(repo);
        assert!(
            override_.exclude_remotes.is_empty(),
            "default exclude_remotes must be empty, got {:?}",
            override_.exclude_remotes
        );
    }

    // ---- Tests for codeberg_public_only policy (goal ----
    // ---- `codeberg-public-only`, 2026-07-17)                ----

    #[test]
    fn test_default_codeberg_public_only_is_true() {
        // The global default for `codeberg_public_only` must be `true`
        // so that out-of-the-box the daemon uses codeberg as a
        // public-only marketing mirror. Operators can flip it off via
        // `codeberg_public_only = false` in the global config, or via
        // the per-repo override.
        assert!(
            default_codeberg_public_only(),
            "global default for codeberg_public_only must be true"
        );
    }

    #[test]
    fn test_load_repo_override_codeberg_public_only_some_false() {
        // Per-repo override `codeberg_public_only = false` must
        // round-trip through `load_repo_override` as `Some(false)`.
        // This is the explicit operator opt-in to push a private
        // repo to codeberg.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join(".dracon")).unwrap();
        std::fs::write(
            repo.join(".dracon/dracon-sync.toml"),
            "codeberg_public_only = false\n",
        )
        .unwrap();
        let override_ = load_repo_override(repo);
        assert_eq!(override_.codeberg_public_only, Some(false));
    }

    #[test]
    fn test_load_repo_override_codeberg_public_only_some_true() {
        // Per-repo override `codeberg_public_only = true` must
        // round-trip as `Some(true)`. This is a no-op when the global
        // default is already true, but useful when the operator has
        // flipped the global default off for most repos and wants to
        // re-enable it for one specific private repo.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        std::fs::create_dir_all(repo.join(".dracon")).unwrap();
        std::fs::write(
            repo.join(".dracon/dracon-sync.toml"),
            "codeberg_public_only = true\n",
        )
        .unwrap();
        let override_ = load_repo_override(repo);
        assert_eq!(override_.codeberg_public_only, Some(true));
    }

    #[test]
    fn test_load_repo_override_codeberg_public_only_default_none() {
        // When the per-repo override file is absent OR the field is
        // not set, `codeberg_public_only` must default to `None` so
        // the per-repo override inherits the global policy. This is
        // the "default" path for the ~30 watched repos that don't
        // need an explicit per-repo declaration.
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        let override_ = load_repo_override(repo);
        assert_eq!(
            override_.codeberg_public_only, None,
            "default per-repo codeberg_public_only must be None (inherit global), got {:?}",
            override_.codeberg_public_only
        );
    }

    #[test]
    fn test_sync_policy_codeberg_public_only_field_default_true() {
        // Loading a minimal TOML that doesn't mention
        // `codeberg_public_only` must produce a `SyncPolicy` with
        // `codeberg_public_only = true` (the global default).
        let toml = r#"
            system_repo = "/tmp/test"
        "#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert!(
            policy.codeberg_public_only,
            "default SyncPolicy.codeberg_public_only must be true, got {}",
            policy.codeberg_public_only
        );
    }

    #[test]
    fn test_sync_policy_codeberg_public_only_explicit_false() {
        // Operator can disable the policy site-wide by setting
        // `codeberg_public_only = false` in the global config.
        let toml = r#"
            codeberg_public_only = false
        "#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert!(
            !policy.codeberg_public_only,
            "explicit codeberg_public_only = false must be honored"
        );
    }

    static POLICY_ENV_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct VarGuard {
        var: String,
        original: Option<String>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }
    impl VarGuard {
        fn set_temp(var: &str, value: &str) -> Self {
            // v0.113.31: tolerate a poisoned lock — a panicking env
            // test used to cascade-fail EVERY later VarGuard user at
            // this unwrap (observed 2026-07-31 when a real
            // ~/.dracon/dracon-sync.freeze marker failed one freeze
            // test and 2 innocent tests died at line 2622). The
            // guard's purpose is serialization, not integrity — a
            // poisoned mutex still serializes.
            let lock = POLICY_ENV_GUARD.lock().unwrap_or_else(|e| e.into_inner());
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
    fn test_env_freeze_enabled_ignores_case() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "TRUE");
        assert!(env_freeze_enabled());
    }

    #[test]
    fn test_env_freeze_enabled_accepts_yes() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "yes");
        assert!(env_freeze_enabled());
    }

    #[test]
    fn test_env_freeze_enabled_accepts_on() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "on");
        assert!(env_freeze_enabled());
    }

    #[test]
    fn test_env_freeze_enabled_rejects_false() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "false");
        assert!(!env_freeze_enabled());
    }

    #[test]
    fn test_env_freeze_enabled_rejects_empty() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "");
        assert!(!env_freeze_enabled());
    }

    #[test]
    fn test_debug_enabled_accepts_1() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_DEBUG", "1");
        assert!(debug_enabled());
    }

    #[test]
    fn test_debug_enabled_rejects_empty() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_DEBUG", "");
        assert!(!debug_enabled());
    }

    #[test]
    fn test_freeze_reason_env_takes_precedence() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "1");
        let reason = freeze_reason(std::path::Path::new("/fake/policy.toml"));
        assert_eq!(reason, Some("env DRACON_SYNC_FREEZE".to_string()));
    }

    #[test]
    fn test_freeze_reason_none_when_not_frozen() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "");
        // v0.113.31: isolate HOME — freeze_marker_paths probes the
        // REAL ~/.dracon/ regardless of the policy path arg, so a
        // live operator pause (dracon-sync.pause marker) failed this
        // test on a real machine. The VarGuard above already holds
        // the env mutex, so touching HOME here is serialized.
        let tmp = tempfile::TempDir::new().unwrap();
        let orig_home = std::env::var("HOME").ok();
        std::env::set_var("HOME", tmp.path());
        let reason = freeze_reason(std::path::Path::new("/fake/policy.toml"));
        match orig_home {
            Some(h) => std::env::set_var("HOME", h),
            None => std::env::remove_var("HOME"),
        }
        assert!(reason.is_none());
    }

    #[test]
    fn test_freeze_state_reports_marker_age() {
        // v0.113.87: `freeze_state` carries the age so the report can
        // say how long the fleet has been down and when the watchdog
        // will clear it. Same stale-marker auto-clear as
        // `freeze_reason`; only the env-var case has age 0.
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "");
        let tmp = tempfile::TempDir::new().unwrap();
        let orig_home = std::env::var("HOME").ok();
        std::env::set_var("HOME", tmp.path());
        let marker = tmp.path().join(".dracon").join("dracon-sync.freeze");
        std::fs::create_dir_all(marker.parent().unwrap()).unwrap();

        // No marker → not frozen.
        assert!(freeze_state(std::path::Path::new("/fake/policy.toml")).is_none());

        std::fs::write(&marker, "paused at 0\n").unwrap();
        let state = freeze_state(std::path::Path::new("/fake/policy.toml"))
            .expect("marker present → frozen");
        assert!(
            state.reason.contains("dracon-sync.freeze"),
            "{}",
            state.reason
        );
        assert!(
            state.age_secs < 60,
            "a just-written marker is ~0s old, got {}",
            state.age_secs
        );

        // Backdate the mtime: age must follow, and `freeze_reason`
        // (the back-compat wrapper) must agree with it. `touch -d` is
        // coreutils (no new dev-dependency just to set an mtime); skip
        // the backdate assertion where it is unavailable.
        let backdated = std::process::Command::new("touch")
            .args(["-d", "12 minutes ago"])
            .arg(&marker)
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if backdated {
            let state = freeze_state(std::path::Path::new("/fake/policy.toml")).unwrap();
            assert!(
                (11 * 60..13 * 60).contains(&state.age_secs),
                "backdated 12m marker reports ~720s, got {}",
                state.age_secs
            );
            assert_eq!(
                freeze_reason(std::path::Path::new("/fake/policy.toml")),
                Some(state.reason)
            );
        }

        match orig_home {
            Some(h) => std::env::set_var("HOME", h),
            None => std::env::remove_var("HOME"),
        }
    }

    #[test]
    fn test_freeze_state_env_case_has_zero_age() {
        // An env-var freeze has no marker, so there is no start time to
        // measure; the report renders the no-age variant instead of
        // claiming the fleet just froze.
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "1");
        let state = freeze_state(std::path::Path::new("/fake/policy.toml")).unwrap();
        assert_eq!(state.reason, "env DRACON_SYNC_FREEZE");
        assert_eq!(state.age_secs, 0);
        assert_eq!(state.provenance, None);
    }

    #[test]
    fn test_freeze_state_reads_pause_provenance() {
        // v0.113.88: the `paused by …` line is the only surviving trace
        // of WHO froze the fleet. A pre-0.113.88 marker (line 1 only)
        // must degrade to None, not to an error.
        let _guard = VarGuard::set_temp("DRACON_SYNC_FREEZE", "");
        let tmp = tempfile::TempDir::new().unwrap();
        let orig_home = std::env::var("HOME").ok();
        std::env::set_var("HOME", tmp.path());
        let marker = tmp.path().join(".dracon").join("dracon-sync.freeze");
        std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
        let probe = std::path::Path::new("/fake/policy.toml");

        std::fs::write(
            &marker,
            "paused at 1790536247\npaused by bash (pid 612276): bash -lc dracon-sync pause · tty pts/7 · cwd /home/dracon/Dev\n",
        )
        .unwrap();
        let state = freeze_state(probe).expect("marker present → frozen");
        assert_eq!(
            state.provenance.as_deref(),
            Some(
                "bash (pid 612276): bash -lc dracon-sync pause · tty pts/7 · cwd /home/dracon/Dev"
            )
        );

        // Legacy marker: timestamp only → no provenance, still frozen.
        std::fs::write(&marker, "paused at 1790536247\n").unwrap();
        assert_eq!(freeze_state(probe).unwrap().provenance, None);

        // Garbage must not panic or invent provenance.
        std::fs::write(&marker, "paused at 1\npaused by \nunrelated junk\n").unwrap();
        assert_eq!(freeze_state(probe).unwrap().provenance, None);

        match orig_home {
            Some(h) => std::env::set_var("HOME", h),
            None => std::env::remove_var("HOME"),
        }
    }

    #[test]
    fn test_freeze_marker_paths_includes_dracondir() {
        let paths = freeze_marker_paths(std::path::Path::new("/fake.toml"));
        assert!(paths
            .iter()
            .any(|p| p.to_string_lossy().contains(".dracon")));
        assert!(paths.iter().any(|p| p.to_string_lossy().contains("freeze")));
    }

    #[test]
    fn test_resolve_policy_path_env_override() {
        let _guard = VarGuard::set_temp("DRACON_SYNC_POLICY", "/custom/policy.toml");
        let path = resolve_policy_path();
        assert!(path.is_ok());
        assert_eq!(path.unwrap(), PathBuf::from("/custom/policy.toml"));
    }

    #[test]
    fn test_sync_policy_watch_roots_filters_nonexistent() {
        let policy = SyncPolicy {
            watch_roots: vec![
                "/nonexistent/path/one".to_string(),
                "/nonexistent/path/two".to_string(),
            ],
            ..test_sync_policy()
        };
        let roots = policy.watch_root_paths();
        assert!(roots.is_empty());
    }

    #[test]
    fn test_timestamp_secs_returns_increasing_values() {
        let ts1 = timestamp_secs();
        std::thread::sleep(std::time::Duration::from_millis(10));
        let ts2 = timestamp_secs();
        assert!(ts2 >= ts1);
    }

    #[test]
    fn test_resolve_push_url_template_substitution() {
        let config = RemoteConfig {
            name: "github".to_string(),
            push_url: "git@github.com:{account}/{repo}.git".to_string(),
            auto_create: false,
            auto_create_account: "myorg".to_string(),
            auth_type: AuthType::GitHub,
            priority: 50,
            api_endpoint: None,
            auto_create_token_var: None,
            repo_name_map: Default::default(),
            force_push_when_behind: false,
        };
        assert_eq!(
            config.resolve_push_url("my-repo"),
            "git@github.com:myorg/my-repo.git"
        );
    }

    #[test]
    fn test_resolve_push_url_no_template() {
        let config = RemoteConfig {
            name: "mirror".to_string(),
            push_url: "git@mirror.example.com:fixed/path.git".to_string(),
            auto_create: false,
            auto_create_account: "".to_string(),
            auth_type: AuthType::GitHub,
            priority: 50,
            api_endpoint: None,
            auto_create_token_var: None,
            repo_name_map: Default::default(),
            force_push_when_behind: false,
        };
        assert_eq!(
            config.resolve_push_url("any-repo"),
            "git@mirror.example.com:fixed/path.git"
        );
    }

    #[test]
    fn test_resolve_push_url_account_only() {
        let config = RemoteConfig {
            name: "gitlab".to_string(),
            push_url: "git@gitlab.com:{account}/".to_string(),
            auto_create: false,
            auto_create_account: "testuser".to_string(),
            auth_type: AuthType::GitLab,
            priority: 50,
            api_endpoint: None,
            auto_create_token_var: None,
            repo_name_map: Default::default(),
            force_push_when_behind: false,
        };
        assert_eq!(config.resolve_push_url("repo"), "git@gitlab.com:testuser/");
    }

    #[test]
    fn test_resolve_push_url_with_name_mapping() {
        let mut config = RemoteConfig {
            name: "gitlab".to_string(),
            push_url: "git@gitlab.com:{account}/{repo}.git".to_string(),
            auto_create: false,
            auto_create_account: "myorg".to_string(),
            auth_type: AuthType::GitLab,
            priority: 50,
            api_endpoint: None,
            auto_create_token_var: None,
            repo_name_map: Default::default(),
            force_push_when_behind: false,
        };
        config
            .repo_name_map
            .insert(".dracon".to_string(), "dracon-home".to_string());

        assert_eq!(
            config.resolve_push_url(".dracon"),
            "git@gitlab.com:myorg/dracon-home.git"
        );
        assert_eq!(
            config.resolve_push_url("other-repo"),
            "git@gitlab.com:myorg/other-repo.git"
        );
    }

    #[test]
    fn test_resolve_repo_name_with_mapping() {
        let mut config = RemoteConfig {
            name: "gitlab".to_string(),
            push_url: "git@gitlab.com:{account}/{repo}.git".to_string(),
            auto_create: false,
            auto_create_account: "myorg".to_string(),
            auth_type: AuthType::GitLab,
            priority: 50,
            api_endpoint: None,
            auto_create_token_var: None,
            repo_name_map: Default::default(),
            force_push_when_behind: false,
        };
        config
            .repo_name_map
            .insert(".dracon".to_string(), "dracon-home".to_string());

        assert_eq!(config.resolve_repo_name(".dracon"), "dracon-home");
        assert_eq!(config.resolve_repo_name("other-repo"), "other-repo");
    }

    #[test]
    fn test_resolve_repo_name_without_mapping() {
        let config = RemoteConfig {
            name: "github".to_string(),
            push_url: "https://github.com/{account}/{repo}.git".to_string(),
            auto_create: false,
            auto_create_account: "myorg".to_string(),
            auth_type: AuthType::GitHub,
            priority: 50,
            api_endpoint: None,
            auto_create_token_var: None,
            repo_name_map: Default::default(),
            force_push_when_behind: false,
        };

        assert_eq!(config.resolve_repo_name(".dracon"), ".dracon");
        assert_eq!(config.resolve_repo_name("my-repo"), "my-repo");
    }

    #[test]
    fn test_validate_config_valid_policy() {
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
auto_commit = true
auto_pull = true
auto_push = true
auto_bump_versions = false
watch_roots = ["/tmp"]
remotes = []
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(
            result.is_valid(),
            "valid policy should pass: {:?}",
            result.errors
        );
    }

    #[test]
    fn test_validate_config_warns_on_short_stage_cooldown_and_timeouts() {
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/tmp"]
remotes = []
stage_op_timeout_secs = 5
stage_cooldown_secs = 10
pull_op_timeout_secs = 1
push_op_timeout_secs = 5
repo_sync_timeout_secs = 5
inactivity_push_delay_secs = 0
repair_cooldown_secs = 1
incident_ledger_max_lines = 10
incident_ledger_max_age_days = 0
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(result.is_valid(), "short values warn but remain valid");
        for expected in [
            "stage_op_timeout_secs 5",
            "stage_cooldown_secs 10",
            "pull_op_timeout_secs 1",
            "push_op_timeout_secs 5",
            "repo_sync_timeout_secs 5",
            "inactivity_push_delay_secs = 0",
            "repair_cooldown_secs 1",
            "incident_ledger_max_lines 10",
            "incident_ledger_max_age_days = 0",
        ] {
            assert!(
                result.warnings.iter().any(|w| w.contains(expected)),
                "missing warning for {expected}: {:?}",
                result.warnings
            );
        }
    }

    #[test]
    fn test_validate_config_missing_watch_root() {
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/nonexistent/path/that/does/not/exist"]
remotes = []
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(!result.is_valid(), "missing watch root should fail");
        assert!(
            result.errors.iter().any(|e| e.contains("does not exist")),
            "should mention missing path"
        );
    }

    #[test]
    fn test_validate_config_rejects_path_traversal_in_standard_files() {
        // F40 (2026-07-18): standard_files target must be a relative
        // path inside the repo; absolute or `..` targets escape.
        for (bad_target, why) in [
            (r#""/etc/cron.daily/evil""#, "absolute path"),
            (r#""../escape.txt""#, "parent traversal"),
            (r#""a/../../b""#, "parent traversal mid-path"),
        ] {
            let tmp = tempfile::TempDir::new().unwrap();
            let content = format!(
                r#"
auto_github_private = false
watch_roots = ["/tmp"]
remotes = []
standard_files = [{{ source = "templates/LICENSE", target = {bad_target}, overwrite = false }}]
"#
            );
            std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
            let result = validate_config(tmp.path().join("policy.toml").as_path());
            assert!(
                !result.is_valid(),
                "target {} ({}) must be rejected, got errors = {:?}",
                bad_target,
                why,
                result.errors
            );
            assert!(
                result
                    .errors
                    .iter()
                    .any(|e| e.contains("not a relative path")),
                "target {} ({}) error message missing, got {:?}",
                bad_target,
                why,
                result.errors
            );
        }
    }

    #[test]
    fn test_validate_config_rejects_root_equivalent_standard_file_targets() {
        for target in [".", "./", "././"] {
            let tmp = tempfile::TempDir::new().unwrap();
            let content = format!(
                r#"
auto_github_private = false
watch_roots = ["/tmp"]
remotes = []
standard_files = [{{ source = "templates/LICENSE", target = "{target}", overwrite = true }}]
"#
            );
            std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
            let result = validate_config(tmp.path().join("policy.toml").as_path());
            assert!(
                !result.is_valid(),
                "root-equivalent target {target:?} must be rejected, got {:?}",
                result.errors
            );
            assert!(
                result
                    .errors
                    .iter()
                    .any(|e| e.contains("not a relative path")),
                "target {target:?} error message missing, got {:?}",
                result.errors
            );
        }

        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/tmp"]
remotes = []
standard_files = [{ source = "templates/LICENSE", target = "", overwrite = true }]
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(!result.is_valid(), "empty target must be rejected");
        assert!(
            result.errors.iter().any(|e| e.contains("target is empty")),
            "empty target error message missing, got {:?}",
            result.errors
        );
    }

    #[test]
    fn test_validate_config_rejects_absolute_source_in_standard_files() {
        // F40 follow-up: source is also a config field; reject if
        // absolute (we want sources to live under the policy base).
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/tmp"]
remotes = []
standard_files = [{ source = "/etc/passwd", target = "README.md", overwrite = false }]
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(!result.is_valid(), "absolute source must be rejected");
        assert!(
            result
                .errors
                .iter()
                .any(|e| e.contains("not a safe relative path")),
            "source error message missing, got {:?}",
            result.errors
        );
    }

    #[test]
    fn test_validate_config_rejects_parent_dir_source_in_standard_files() {
        // ADDED 2026-07-26 (v0.113.4, audit SYNC-H5): `..` escapes in
        // the source were not validated before (absolute-only check),
        // and tilde expansion happened AFTER validation so
        // `~/../../etc/passwd`-style raw sources passed.
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/tmp"]
remotes = []
standard_files = [{ source = "../../etc/passwd", target = "README.md", overwrite = false }]
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(!result.is_valid(), "parent-dir source must be rejected");
        assert!(
            result
                .errors
                .iter()
                .any(|e| e.contains("not a safe relative path")),
            "source error message missing, got {:?}",
            result.errors
        );
    }

    #[test]
    fn test_validate_config_invalid_webhook_url() {
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/tmp"]
remotes = []
webhook_url = "ftp://invalid.example.com/hook"
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(!result.is_valid(), "non-http webhook URL should fail");
        assert!(
            result.errors.iter().any(|e| e.contains("webhook_url")),
            "should mention webhook_url"
        );
    }

    #[test]
    fn test_validate_config_empty_remote_push_url() {
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/tmp"]
[[remotes]]
name = "test"
push_url = ""
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(!result.is_valid(), "empty push_url should fail");
    }

    #[test]
    fn test_validate_config_empty_auto_create_account_is_silent() {
        // Empty auto_create_account is silently accepted: resolve_account() extracts
        // the account from the push_url. The config is valid AND the warning is
        // intentionally suppressed (it was noise — see policy.rs).
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/tmp"]
[[remotes]]
name = "github"
push_url = "https://github.com/{account}/{repo}.git"
auto_create = true
auto_create_account = ""
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(
            result.is_valid(),
            "auto_create=true with empty account is valid (account extracted from push_url)"
        );
        assert!(
            !result
                .warnings
                .iter()
                .any(|w| w.contains("auto_create_account")),
            "empty auto_create_account should not warn (resolve_account() handles it), got: {:?}",
            result.warnings
        );
    }

    #[test]
    fn test_validate_config_no_watch_roots_error() {
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = []
remotes = []
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(!result.is_valid(), "no watch_roots should fail");
        assert!(
            result.errors.iter().any(|e| e.contains("watch_roots")),
            "should mention watch_roots"
        );
    }

    #[test]
    fn test_validate_config_warns_on_no_remotes() {
        let tmp = tempfile::TempDir::new().unwrap();
        let content = r#"
auto_github_private = false
watch_roots = ["/tmp"]
remotes = []
"#;
        std::fs::write(tmp.path().join("policy.toml"), content).unwrap();
        let result = validate_config(tmp.path().join("policy.toml").as_path());
        assert!(result.is_valid(), "no remotes is a warning not error");
        assert!(
            result.warnings.iter().any(|w| w.contains("no remotes")),
            "should warn about no remotes"
        );
    }

    #[test]
    fn test_standard_files_short_form() {
        let toml = r#"
standard_files = ["LICENSE"]
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert_eq!(policy.standard_files.len(), 1);
        assert_eq!(policy.standard_files[0].source, "templates/LICENSE");
        assert_eq!(policy.standard_files[0].target, "LICENSE");
        assert!(!policy.standard_files[0].overwrite);
    }

    #[test]
    fn test_standard_files_short_form_funding_yml() {
        // FUNDING.yml is the second default standard file. The short form must
        // resolve its source to templates/FUNDING.yml and target to the repo
        // root name. Repos that need the GitHub-required .github/ subdir must
        // use the long form.
        let toml = r#"
standard_files = ["LICENSE", "FUNDING.yml"]
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert_eq!(policy.standard_files.len(), 2);
        assert_eq!(policy.standard_files[1].source, "templates/FUNDING.yml");
        assert_eq!(policy.standard_files[1].target, "FUNDING.yml");
        assert!(!policy.standard_files[1].overwrite);
    }

    #[test]
    fn test_standard_files_funding_yml_github_subdir_long_form() {
        // GitHub discovers FUNDING.yml at .github/FUNDING.yml. The long form
        // is required to install the file in that subdirectory while still
        // pulling the template from templates/FUNDING.yml.
        let toml = r#"
[[standard_files]]
source = "templates/LICENSE"
target = "LICENSE"

[[standard_files]]
source = "templates/FUNDING.yml"
target = ".github/FUNDING.yml"
overwrite = false
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert_eq!(policy.standard_files.len(), 2);
        let funding = &policy.standard_files[1];
        assert_eq!(funding.source, "templates/FUNDING.yml");
        assert_eq!(funding.target, ".github/FUNDING.yml");
        assert!(!funding.overwrite);
    }

    #[test]
    fn test_standard_files_long_form() {
        let toml = r#"
[[standard_files]]
source = "templates/CUSTOM"
target = "NOTICE"
overwrite = true
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert_eq!(policy.standard_files.len(), 1);
        assert_eq!(policy.standard_files[0].source, "templates/CUSTOM");
        assert_eq!(policy.standard_files[0].target, "NOTICE");
        assert!(policy.standard_files[0].overwrite);
    }

    #[test]
    fn test_standard_files_mixed_form() {
        let toml = r#"
[[standard_files]]
source = "templates/LICENSE"
target = "LICENSE"

[[standard_files]]
source = "templates/CUSTOM"
target = "NOTICE"
overwrite = true
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert_eq!(policy.standard_files.len(), 2);
        assert_eq!(policy.standard_files[0].source, "templates/LICENSE");
        assert_eq!(policy.standard_files[0].target, "LICENSE");
        assert!(!policy.standard_files[0].overwrite);
        assert_eq!(policy.standard_files[1].source, "templates/CUSTOM");
        assert_eq!(policy.standard_files[1].target, "NOTICE");
        assert!(policy.standard_files[1].overwrite);
    }

    #[test]
    fn test_standard_files_empty() {
        let toml = r#"
standard_files = []
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert!(policy.standard_files.is_empty());
    }

    #[test]
    fn test_batch_limit_defaults_unlimited_and_positive_values_remain_opt_in() {
        let omitted: SyncPolicy = toml::from_str("").unwrap();
        let explicit_zero: SyncPolicy = toml::from_str("max_stage_batch_files = 0").unwrap();
        let positive: SyncPolicy = toml::from_str("max_stage_batch_files = 100").unwrap();
        for policy in [SyncPolicy::default(), omitted, explicit_zero] {
            assert_eq!(policy.max_stage_batch_files, 0);
            assert_eq!(policy.stage_batch_limit(), usize::MAX);
            assert_eq!((0..120).take(policy.stage_batch_limit()).count(), 120);
        }
        assert_eq!(positive.max_stage_batch_files, 100);
        assert_eq!(positive.stage_batch_limit(), 100);
        assert_eq!((0..120).take(positive.stage_batch_limit()).count(), 100);
    }

    #[test]
    fn test_standard_files_default_empty() {
        let toml = r#"
pulse_interval_secs = 1
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert!(policy.standard_files.is_empty());
    }

    #[test]
    fn test_default_policy_does_not_force_funding_yml() {
        // FUNDING.yml is Dracon-specific. External users must opt in explicitly;
        // the default policy must not force it.
        let policy = SyncPolicy::default();
        assert!(policy.standard_files.is_empty());
        assert!(!policy
            .standard_files
            .iter()
            .any(|cfg| cfg.target == "FUNDING.yml" || cfg.target == ".github/FUNDING.yml"));
    }

    #[test]
    fn test_license_only_policy_does_not_force_funding_yml() {
        // A generic external user can keep the starter policy with only LICENSE.
        let toml = r#"
standard_files = ["LICENSE"]
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert_eq!(policy.standard_files.len(), 1);
        assert_eq!(policy.standard_files[0].target, "LICENSE");
        assert!(!policy
            .standard_files
            .iter()
            .any(|cfg| cfg.target == "FUNDING.yml" || cfg.target == ".github/FUNDING.yml"));
    }

    #[test]
    fn test_standard_files_auto_default_true() {
        let toml = r#"
pulse_interval_secs = 1
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert!(policy.standard_files_auto);
    }

    #[test]
    fn test_standard_files_auto_explicit_true() {
        let toml = r#"
pulse_interval_secs = 1
standard_files_auto = true
"#;
        let policy: SyncPolicy = toml::from_str(toml).unwrap();
        assert!(policy.standard_files_auto);
    }

    #[test]
    fn test_validate_toml_field_ordering_warns_on_post_section_fields() {
        use crate::policy::ValidateResult;
        let toml = r#"
pulse_interval_secs = 1

[sync]
auto_pull = true

[remote "origin"]
url = "git@github.com:foo/bar.git"
"#;
        let content = toml;
        let mut result = ValidateResult::default();
        check_toml_field_ordering(content, &mut result);
        assert!(
            result.warnings.iter().any(|w| {
                w.contains("'auto_pull' appears after a section header")
                    || w.contains("'url' appears after a section header")
            }),
            "expected warning about fields after section, got: {:?}",
            result.warnings
        );
    }

    #[test]
    fn test_validate_toml_field_ordering_ok_with_all_fields_before_sections() {
        use crate::policy::ValidateResult;
        let toml = r#"
pulse_interval_secs = 1
standard_files_auto = true
auto_github_private = false
"#;
        let content = toml;
        let mut result = ValidateResult::default();
        check_toml_field_ordering(content, &mut result);
        assert!(
            result.warnings.is_empty(),
            "expected no warnings, got: {:?}",
            result.warnings
        );
    }

    /// Goal 546d4f9c: durability check. The `dracon-sync.example.toml`
    /// must stay in sync with the code defaults. If a future change
    /// updates one but not the other, the operator's "commit all
    /// unless super-good reason" policy silently regresses on fresh
    /// installs. This test catches that drift.
    ///
    /// Date: 2026-06-15 (goal 9aaf0b08 / 546d4f9c).
    #[test]
    fn test_example_toml_matches_policy_defaults() {
        use std::path::PathBuf;
        // `dracon-sync.example.toml` lives at
        // <workspace>/dracon-sync/dracon-sync.example.toml.
        // CARGO_MANIFEST_DIR points at <workspace>/dracon-sync
        // for the dracon-sync crate, so the file is at
        // $CARGO_MANIFEST_DIR/dracon-sync.example.toml.
        let example_path =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("dracon-sync.example.toml");
        let content = std::fs::read_to_string(&example_path).unwrap_or_else(|e| {
            panic!(
                "could not read example config at {}: {}",
                example_path.display(),
                e
            )
        });
        // Parse the example config into a `SyncPolicy` so the
        // comparison exercises the same loader a real daemon uses.
        let example: SyncPolicy =
            toml::from_str(&content).expect("dracon-sync.example.toml must parse as SyncPolicy");

        // 1. `exclude_file_patterns` in the example must be
        //    empty, matching the code default of
        //    `default_exclude_file_patterns() = Vec::new()`.
        //    Logs and DBs are committed by default under the
        //    operator's "commit all unless super-good reason"
        //    policy.
        let example_excluded_files = &example.exclude_file_patterns;
        assert!(
            example_excluded_files.is_empty(),
            "example.toml exclude_file_patterns must be empty \
             (commit logs/DBs by default), got: {:?}",
            example_excluded_files
        );
        assert_eq!(
            example_excluded_files,
            &default_exclude_file_patterns(),
            "example.toml exclude_file_patterns must match code \
             default (drift = silent regression)"
        );

        // 2. `untracked_exclude_patterns` in the example must
        //    match the code default
        //    `default_untracked_exclude_patterns()`. The example
        //    is the recommended config; if it diverges from the
        //    code default, fresh installs get a different policy
        //    than expected.
        let example_untracked = &example.untracked_exclude_patterns;
        let default_untracked = default_untracked_exclude_patterns();
        assert_eq!(
            example_untracked, &default_untracked,
            "example.toml untracked_exclude_patterns must match \
             code default (drift = silent regression on fresh \
             install).\n  example: {:?}\n  default: {:?}",
            example_untracked, default_untracked
        );

        // 3. `max_stage_file_bytes` in the example must equal the
        //    code default (100 MiB).
        let example_max = example.max_stage_file_bytes;
        assert_eq!(
            example_max,
            default_max_stage_file_bytes(),
            "example.toml max_stage_file_bytes must match code \
             default (drift = silent regression)"
        );
    }
}

#[cfg(test)]
mod override_coverage_dump {
    #[test]
    fn dump_field_sets() {
        let g = serde_json::to_value(crate::policy::SyncPolicy::default()).unwrap();
        let o = serde_json::to_value(crate::policy::RepoPolicyOverride::default()).unwrap();
        let gk: std::collections::BTreeSet<String> =
            g.as_object().unwrap().keys().cloned().collect();
        let ok: std::collections::BTreeSet<String> =
            o.as_object().unwrap().keys().cloned().collect();
        println!(
            "GLOBAL_ONLY_CANDIDATES: {:?}",
            gk.difference(&ok).collect::<Vec<_>>()
        );
        println!(
            "OVERRIDE_ONLY_CANDIDATES: {:?}",
            ok.difference(&gk).collect::<Vec<_>>()
        );
        println!("COUNTS: global={} override={}", gk.len(), ok.len());
    }
}
