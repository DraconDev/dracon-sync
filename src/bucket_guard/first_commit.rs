//! Worktree-local evidence of a hard staged bucket-guard refusal. This is
//! diagnostic only: neither Git's commit decision nor push state reads it.

use super::{GuardDemotion, StagedRefusal};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

const RECORD: &str = "dracon-first-commit-guard.json";
const REPORT_WINDOW_SECS: u64 = 24 * 60 * 60;
const MAX_RECORD_BYTES: u64 = 8192;
const MISSING_INVENTORY: &str = "no inventory record applies";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Refusal {
    observed_at: u64,
    symbolic_ref: String,
    tree_oid: String,
    code: String,
    detail: String,
}

impl Refusal {
    fn next_step(&self) -> &'static str {
        match self.code.as_str() {
            "BUCKET_STRATEGY_GUARD_UNMEASURABLE" if self.detail.starts_with(MISSING_INVENTORY) => {
                "add and validate the bucket inventory record for this Git worktree, then let sync retry"
            }
            "BUCKET_STRATEGY_GUARD_FORWARD_ONLY" => {
                "review the reported staged paths against the forward-only bucket policy, then let sync retry"
            }
            _ => "inspect the staged bucket guard verdict and correct its reported cause, then let sync retry",
        }
    }

    pub(crate) fn hint(&self) -> String {
        format!(
            "first commit blocked by bucket guard ({}): {} — {}",
            self.code,
            self.detail,
            self.next_step()
        )
    }
}

fn record_path(repo: &Path) -> Option<PathBuf> {
    crate::git::path_gitdir(repo).map(|gitdir| gitdir.join(RECORD))
}

fn safe_code(code: &str) -> String {
    if !code.is_empty()
        && code.len() <= 96
        && code
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
    {
        code.to_owned()
    } else {
        "BUCKET_STRATEGY_GUARD_UNKNOWN".to_owned()
    }
}

fn safe_detail(detail: &str) -> String {
    let flat: String = detail
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let detail = crate::git::clip_error_detail(&crate::ownership::redact_url_credentials(&flat));
    if detail.is_empty() {
        "guard declined the staged tree without a reason".to_owned()
    } else {
        detail
    }
}

fn store(path: &Path, record: &Refusal) -> anyhow::Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    let bytes = serde_json::to_vec(record)?;
    anyhow::ensure!(
        bytes.len() as u64 <= MAX_RECORD_BYTES,
        "refusal record too large"
    );
    let mut file = tempfile::Builder::new()
        .prefix(".dracon-first-commit-")
        .tempfile_in(parent)?;
    file.write_all(&bytes)?;
    file.persist(path)?;
    Ok(())
}

/// Called under the sealed epoch's lock, and only for a captured unborn ref.
/// A successful guard observation supersedes a previous refusal, even if a
/// different pre-commit check subsequently prevents the commit.
pub(crate) fn observe_unborn(
    repo: &Path,
    symbolic_ref: &[u8],
    tree_oid: &str,
    verdict: &anyhow::Result<Option<GuardDemotion>>,
) {
    let (Some(path), Ok(symbolic_ref)) = (record_path(repo), std::str::from_utf8(symbolic_ref))
    else {
        return;
    };
    let result = match verdict {
        Ok(_) => match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        },
        Err(error) => {
            let Some(refusal) = error.downcast_ref::<StagedRefusal>() else {
                return;
            };
            store(
                &path,
                &Refusal {
                    observed_at: crate::policy::timestamp_secs(),
                    symbolic_ref: symbolic_ref.to_owned(),
                    tree_oid: tree_oid.to_owned(),
                    code: safe_code(&refusal.code),
                    detail: safe_detail(&refusal.detail),
                },
            )
        }
    };
    if let Err(error) = result {
        eprintln!(
            "⚠️ {}: cannot update diagnostic first-commit guard record: {error}",
            repo.display()
        );
    }
}

/// The caller must have observed an unborn HEAD, using the branch from that
/// same status observation. Missing, stale or malformed data isn't a refusal.
pub(crate) fn pending(repo: &Path, branch: &str, now: u64) -> Option<Refusal> {
    if branch.is_empty() || branch == "HEAD" {
        return None;
    }
    let path = record_path(repo)?;
    let mut open = OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    let file = open.open(path).ok()?;
    if !file.metadata().ok()?.is_file() {
        return None;
    }
    let mut raw = Vec::new();
    file.take(MAX_RECORD_BYTES + 1).read_to_end(&mut raw).ok()?;
    if raw.len() as u64 > MAX_RECORD_BYTES {
        return None;
    }
    let mut record: Refusal = serde_json::from_slice(&raw).ok()?;
    if record.symbolic_ref.strip_prefix("refs/heads/") != Some(branch)
        || !crate::git::is_valid_object_id(&record.tree_oid)
        || now.checked_sub(record.observed_at)? > REPORT_WINDOW_SECS
    {
        return None;
    }
    record.code = safe_code(&record.code);
    record.detail = safe_detail(&record.detail);
    Some(record)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_commit_record_is_worktree_branch_bound_bounded_and_fresh() {
        let parent = tempfile::tempdir().unwrap();
        let gitdir = parent.path().join("gitdir");
        let other = parent.path().join("other-gitdir");
        let a = parent.path().join("a");
        let b = parent.path().join("b");
        for path in [&gitdir, &other, &a, &b] {
            fs::create_dir(path).unwrap();
        }
        fs::write(a.join(".git"), "gitdir: ../gitdir\n").unwrap();
        fs::write(b.join(".git"), "gitdir: ../other-gitdir\n").unwrap();
        let before = crate::policy::timestamp_secs();
        observe_unborn(
            &a,
            b"refs/heads/main",
            &"a".repeat(40),
            &Err(StagedRefusal {
                code: "BUCKET_STRATEGY_GUARD_FORWARD_ONLY".into(),
                detail: format!(
                    "staged:\nhttps://user:secret@example.invalid/path\u{1b} {}",
                    "é".repeat(5000)
                ),
            }
            .into()),
        );
        let now = crate::policy::timestamp_secs();
        let record = pending(&a, "main", now).unwrap();
        assert!(!record.detail.contains("secret"));
        assert!(!record.detail.chars().any(char::is_control));
        assert!(record.detail.contains("https://example.invalid/path"));
        assert!(record.detail.len() < 600);
        assert!(pending(&a, "other", now).is_none());
        assert!(pending(&b, "main", now).is_none());
        assert!(pending(&a, "main", now + REPORT_WINDOW_SECS + 1).is_none());
        assert!(pending(&a, "main", before.saturating_sub(1)).is_none());
        fs::write(
            gitdir.join(RECORD),
            vec![b'x'; MAX_RECORD_BYTES as usize + 1],
        )
        .unwrap();
        assert!(pending(&a, "main", now).is_none());
    }
}
