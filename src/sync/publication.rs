//! Prepare the route and initial tip under local mutation ownership.
//! Daemon destinations can advance that tip at admission. Each upload then
//! uses one immutable object through all of its transport attempts.
use super::*;
#[path = "publication/queue.rs"]
mod queue;

/// Prepared destinations and the initial source of one publication round.
pub(crate) struct PublicationPlan {
    /// Exact source object + destination branch. `None` means there is no
    /// publishable tip (unborn HEAD); it must never silently degrade to
    /// "publish whatever HEAD is when the upload finally starts".
    pub(crate) target: Option<crate::git::PublicationTarget>,
    pub(crate) timeout_secs: u64,
    pub(crate) has_origin: bool,
    pub(crate) origin_url: Option<String>,
    pub(crate) remotes: Vec<crate::policy::RemoteConfig>,
    attached_branch: Option<String>,
    pub(super) queue: Option<queue::Queue>,
    /// Per-remote failure/pause memory as observed when the round was planned.
    /// The owner replaces its map with this after the round, so counters are
    /// only ever written by the publication authority.
    pub(crate) remote_failures: HashMap<String, crate::daemon::RemoteFailInfo>,
    /// Exact targets whose transport legs failed in this round. A single
    /// target can be attributed to the repo-level ledger; mixed targets are
    /// intentionally left unqualified there and remain per-destination.
    pub(crate) failed_targets: BTreeSet<String>,
}

/// Plan a round: pin the tip, measure the pushable pack, exclude destinations
/// that must not receive it, and prepare mirror configuration. Preparation
/// touches `.git/config`, so callers must hold local mutation ownership.
pub(super) async fn plan_publication(
    repo: &Path,
    policy: &SyncPolicy,
    has_origin: bool,
    remote_failures: Option<&HashMap<String, crate::daemon::RemoteFailInfo>>,
    ahead_count: u64,
) -> Result<PublicationPlan> {
    let scaled_timeout = scale_push_timeout(policy.push_op_timeout_secs, ahead_count);
    if scaled_timeout != policy.push_op_timeout_secs {
        eprintln!(
            "⏫ {} scaling push timeout {}s → {}s ({} commits ahead)",
            repo.display(),
            policy.push_op_timeout_secs,
            scaled_timeout,
            ahead_count
        );
    }
    // ── Proactive oversized-pack guard (github 2 GiB limit) ──────────────
    // The relevant size is the pack we would actually send for the pushed
    // branch, NOT the whole `.git` (dracon-platform's 332 tags make `.git`
    // far larger than its pushable `main`). Retrying cannot fix a rejected
    // pack, so github is excluded for this round; self-healing resumes once
    // the branch shrinks below the limit.
    let (too_big_for_github, pushable_size) =
        crate::git::github_pack_too_large_async(repo, None).await;
    let github_already_flagged = remote_failures
        .as_ref()
        .and_then(|rf| rf.get("github"))
        .is_some_and(|f| f.consecutive > 0);
    let origin_url = if has_origin {
        crate::git::multi_remote::get_remote_url(repo, "origin")
    } else {
        None
    };

    // REMOVED 2026-11-09: the old name-based `github_mirror_is_origin`
    // pre-exclusion that lived here. Two reasons it cannot stay:
    //
    // 1. It guessed by NAME. `exclude_remotes` meant "do not push this
    //    named mirror", so it could only ever catch the one remote named
    //    `github` — a duplicate under any other name (`github-backup`,
    //    `mirror`, `gh`) still double-pushed, and a DISTINCT github mirror
    //    was dropped for simply sharing the name.
    // 2. Its exclusion reached `prepare_mirror_remotes`, whose
    //    `remove_stale_remotes` DELETED the daemon-managed remote from
    //    `.git/config`. That is a destructive answer to a display/push
    //    question: the goal's boundary is "change which remotes RECEIVE
    //    pushes and what the report SHOWS, not what exists on disk".
    //
    // The forge-identity pass below replaces it: it runs AFTER remote
    // preparation, so nothing on disk changes, and it compares resolved
    // URLs through the ONE shared helper instead of a remote name.
    let repo_override = load_repo_override(repo);
    let mut exclude: Vec<String> = repo_override.exclude_remotes.clone();
    // Codeberg's 85 GiB quota is reserved for public marketing mirrors.
    // Private or unknown-visibility repos skip it (unknown is the safe default).
    let codeberg_public_only = repo_override
        .codeberg_public_only
        .unwrap_or(policy.codeberg_public_only);
    if codeberg_public_only {
        let skip_codeberg = !matches!(
            cached_repo_visibility(repo, policy.sync_visibility_interval_hours),
            Some(false)
        );
        if skip_codeberg && !exclude.iter().any(|e| e == "codeberg") {
            exclude.push("codeberg".to_string());
        }
    }
    let mut planned_failures = remote_failures.cloned().unwrap_or_default();
    if too_big_for_github {
        if !exclude.iter().any(|e| e == "github") {
            exclude.push("github".to_string());
        }
        // Synthetic guard entry, not a real attempt: leave `last_attempt_unix`
        // at its previous value so the pause gate keeps treating it as due.
        // The 2 GiB exclusion above governs it, not the pause gate.
        let fail = planned_failures.entry("github".to_string()).or_default();
        fail.consecutive += 1;
        if fail.last_error.is_empty() {
            fail.last_error =
                "skipped: pushable branch exceeds github's 2 GiB pack limit".to_string();
        }
        if !github_already_flagged {
            log_warn!(
                "🚫 skipping github push for {}: pushable branch is {:.2} GiB (exceeds github's 2 GiB pack limit). Needs history rewrite / OVH migration; will resume once shrunk below 2 GiB.",
                repo.display(),
                pushable_size as f64 / (1024.0 * 1024.0 * 1024.0)
            );
            if let Some(url) = &policy.webhook_url {
                notify_webhook_failure(
                    url,
                    repo,
                    "github",
                    "PACK_TOO_LARGE: pushable branch exceeds github's 2 GiB pack limit; skipping push. Rewrite history (git filter-repo) or move assets to OVH bucket.",
                );
            }
        }
    }

    // Mirror preparation (auto-create + remote configuration) is local
    // mutation. It runs here, never inside the upload, and the result is
    // re-filtered because a failed codeberg creation must not fall through to
    // a guaranteed-rejected push.
    let prepared = crate::git::multi_remote::prepare_mirror_remotes(
        repo,
        &policy.remotes,
        true,
        &exclude,
        repo_override.auto_create_on_codeberg,
        policy.sync_visibility_interval_hours,
    )
    .await;
    // Name-based behaviour above is unchanged (that is `.git/config` hygiene
    // and the operator's explicit opt-outs). What is NEW is the forge-identity
    // pass: a mirror that publishes the SAME project as `origin` — under any
    // spelling, and not only the hardcoded `github` name — must not receive the
    // same pinned object a second time. Pushes still go to every distinct
    // project; only the duplicate LEG is dropped, and nothing here touches the
    // remote list on disk.
    let named = crate::git::multi_remote::filter_remotes_by_exclude(&prepared, &exclude);
    let targets = crate::git::multi_remote::effective_push_targets(
        origin_url.as_deref(),
        &named,
        repo.file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default()
            .as_str(),
    );
    let remotes = targets.kept;
    for name in &targets.duplicate_mirrors {
        if crate::policy::debug_enabled() {
            eprintln!(
                "🛰️ {} mirror {} publishes the same forge project as another leg of this round — not pushed twice",
                repo.display(),
                name
            );
        }
    }
    // PIN LAST. Everything above reads the checkout or mutates Git
    // configuration (auto-create can take seconds). Pinning before that work
    // would publish a tip that predates the configuration the round is about
    // to use. The daemon may later select a fast-forward descendant once a
    // destination gains admission. The one-shot path uses this original pin.
    let attached_branch = crate::git::current_branch(repo);
    let target = pin_current_tip(repo, attached_branch.as_deref().unwrap_or("main")).await?;
    let queue = target.as_ref().and_then(|target| {
        crate::git::push_resources::daemon_publication()
            .then(|| queue::Queue::load(repo, has_origin, &remotes, target))
            .flatten()
    });
    Ok(PublicationPlan {
        target,
        timeout_secs: scaled_timeout,
        has_origin,
        origin_url,
        remotes,
        attached_branch,
        queue,
        remote_failures: planned_failures,
        failed_targets: BTreeSet::new(),
    })
}

/// Read the exact tip to publish. Deliberately narrow: an unborn HEAD yields
/// `None`, while any other resolution/deadline failure surfaces so a round is
/// never planned against an unknown or moving source.
async fn pin_current_tip(
    repo: &Path,
    branch: &str,
) -> Result<Option<crate::git::PublicationTarget>> {
    let child = crate::git::spawn_git_command_cancellable(
        repo,
        &["rev-parse", "--verify", "HEAD^{commit}"],
        "publication-pin",
    )?;
    let (status, stdout, stderr) = tokio::time::timeout(
        Duration::from_secs(20),
        crate::git::run_git_captured_output(child, repo, "publication-pin"),
    )
    .await
    .context("publication tip resolution deadline exceeded")??;
    if !status.success() {
        let text = String::from_utf8_lossy(&stderr);
        if text.contains("Needed a single revision") || text.contains("unknown revision") {
            return Ok(None);
        }
        anyhow::bail!(
            "cannot pin publication tip in {}: {}",
            repo.display(),
            text.trim()
        );
    }
    let object_id = String::from_utf8_lossy(&stdout).trim().to_owned();
    Ok(Some(crate::git::PublicationTarget::new(
        &object_id, branch,
    )?))
}

pub(super) use queue::upload;
pub(crate) use queue::{clear_retry, pending};
