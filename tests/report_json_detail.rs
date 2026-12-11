//! Named repository diagnostics agree across human and JSON output.
use std::{path::Path, process::Command, time::Duration};

fn git(repo: &Path, args: &[&str]) -> Vec<u8> {
    let mut command = Command::new("git");
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    let result = command
        .arg("-C")
        .arg(repo)
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    result.stdout
}

#[tokio::test]
async fn named_repository_json_is_a_real_envelope_not_vertical_text() {
    let fixture = tempfile::tempdir().unwrap();
    let repo = fixture.path().join("fixture-repo");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "--template=", "-q", "-b", "main"]);
    git(&repo, &["config", "user.name", "DraconDev"]);
    git(&repo, &["config", "user.email", "dracsharp@gmail.com"]);
    git(&repo, &["config", "commit.gpgsign", "false"]);
    std::fs::write(repo.join("file.txt"), "baseline\n").unwrap();
    git(&repo, &["add", "--", "file.txt"]);
    git(&repo, &["commit", "-q", "-m", "fixture baseline"]);
    std::fs::write(repo.join("file.txt"), "visible local work\n").unwrap();

    let policy = fixture.path().join("policy.toml");
    let mut settings = toml::map::Map::new();
    settings.insert(
        "watch_roots".into(),
        toml::Value::Array(vec![toml::Value::String(repo.to_str().unwrap().into())]),
    );
    settings.insert("auto_github_private".into(), toml::Value::Boolean(false));
    std::fs::write(&policy, toml::to_string(&settings).unwrap()).unwrap();

    let output = cli(
        fixture.path(),
        &policy,
        &["repos", "fixture-repo", "--json"],
    )
    .await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let payload: serde_json::Value =
        serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
            panic!(
                "JSON detail must not emit human text: {error}: {}",
                String::from_utf8_lossy(&output.stdout)
            )
        });
    assert_eq!(payload["repos"], 1);
    assert_eq!(payload["failures"], 0);
    let rows = payload["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["repo"], repo.to_str().unwrap());
    assert_eq!(rows[0]["branch"], "main");
    assert!(
        rows[0]["modified"].as_u64().unwrap() >= 1,
        "real local work must remain visible"
    );
    assert_eq!(
        std::fs::read(repo.join("file.txt")).unwrap(),
        b"visible local work\n"
    );
}

async fn cli(home: &Path, policy: &Path, args: &[&str]) -> std::process::Output {
    let mut command = tokio::process::Command::new(env!("CARGO_BIN_EXE_dracon-sync"));
    for (key, _) in std::env::vars_os() {
        if key.to_string_lossy().starts_with("GIT_") {
            command.env_remove(key);
        }
    }
    command
        .args(args)
        .current_dir(home)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env("XDG_STATE_HOME", home.join("state"))
        .env("DRACON_SYNC_POLICY", policy)
        .env("DRACON_SYNC_STATE_DIR", home.join("sync-state"))
        // This unwatched fixture owns its subprocesses; the live daemon's
        // orphan sweep must not cancel any of its normal commit hooks.
        .env("DRACON_SYNC_PUSH_ISOLATION", "0")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env_remove("DRACON_SYNC_GIT_BIN")
        .env_remove("DRACON_BUCKET_GUARD")
        .kill_on_drop(true);
    let output = tokio::time::timeout(Duration::from_secs(30), command.output())
        .await
        .unwrap_or_else(|_| panic!("{args:?} must be bounded"))
        .unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

#[cfg(unix)]
#[tokio::test]
async fn first_commit_guard_refusal_and_successful_retry_are_local_not_push_failures() {
    use std::os::unix::fs::PermissionsExt;

    let fixture = tempfile::tempdir().unwrap();
    let home = fixture.path();
    let repo = home.join("unborn-fixture");
    std::fs::create_dir(&repo).unwrap();
    git(&repo, &["init", "--template=", "-q", "-b", "main"]);
    git(&repo, &["config", "user.name", "DraconDev"]);
    git(&repo, &["config", "user.email", "dracsharp@gmail.com"]);
    git(&repo, &["config", "commit.gpgsign", "false"]);
    let hooks_path = repo.join(".git/hooks");
    std::fs::create_dir_all(&hooks_path).unwrap();
    git(
        &repo,
        &["config", "core.hooksPath", hooks_path.to_str().unwrap()],
    );
    let hook = hooks_path.join("pre-commit");
    std::fs::write(
        &hook,
        "#!/bin/sh\nset -eu\ntest -f .git/fixture-inventory\n: > .git/fixture-hook-ran\n",
    )
    .unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o700)).unwrap();
    std::fs::write(repo.join("first.txt"), "staged intent\n").unwrap();
    git(&repo, &["add", "--", "first.txt"]);
    std::fs::write(repo.join("first.txt"), "later worktree edit\n").unwrap();

    let guard_dir = home.join("web/scripts");
    std::fs::create_dir_all(&guard_dir).unwrap();
    let guard = guard_dir.join("bucket-strategy-guard.sh");
    std::fs::write(&guard, r#"#!/bin/sh
set -eu
[ "$1" = --staged ]
if [ ! -f .git/fixture-inventory ]; then
  printf '%s\n' '{"ok":false,"code":"BUCKET_STRATEGY_GUARD_UNMEASURABLE","message":"no inventory record applies to the current Git worktree"}' >&2
  exit 1
fi
printf '%s\n' '{"ok":true,"code":"OK"}'
"#).unwrap();
    std::fs::set_permissions(&guard, std::fs::Permissions::from_mode(0o700)).unwrap();
    let policy = home.join("policy.toml");
    std::fs::write(&policy, format!(
        "watch_roots = [{}]\nauto_commit = true\nauto_pull = false\nauto_push = false\nauto_github_private = false\nremotes = []\n",
        toml::Value::String(repo.to_str().unwrap().to_owned())
    )).unwrap();

    let json = || async {
        let out = cli(home, &policy, &["repos", "unborn-fixture", "--json"]).await;
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()["rows"][0].clone()
    };
    let initial = json().await;
    assert_eq!(
        initial["health"]["current"], "awaiting_first_commit",
        "{initial}"
    );
    assert!(initial["health"].get("first_commit_guard").is_none());
    assert!(initial["hint"]
        .as_str()
        .unwrap()
        .contains("awaiting first commit"));

    let index = std::fs::read(repo.join(".git/index")).unwrap();
    let attempt_args = ["sync-now", repo.to_str().unwrap()];
    let attempt = || cli(home, &policy, &attempt_args);
    let refused = attempt().await;
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("no inventory record applies"),
        "{refused:?}"
    );
    assert_eq!(std::fs::read(repo.join(".git/index")).unwrap(), index);
    assert!(!repo.join(".git/fixture-hook-ran").exists());

    let blocked = json().await;
    assert_eq!(blocked["health"]["current"], "blocked", "{blocked}");
    assert_eq!(blocked["state_cause_label"], "first_commit_blocked");
    assert_eq!(blocked["last_hash"], "-");
    assert_eq!(
        blocked["health"]["first_commit_guard"]["code"],
        "BUCKET_STRATEGY_GUARD_UNMEASURABLE"
    );
    assert_eq!(blocked["push_status"], "EMPTY");
    assert_eq!(blocked["push_error"], "");
    assert!(blocked["health"].get("last_push").is_none());
    let human = cli(
        home,
        &policy,
        &["repos", "unborn-fixture", "--layout", "vertical"],
    )
    .await;
    for detail in [
        "BLOCKED",
        "no inventory record applies",
        "add and validate",
        "no commit",
    ] {
        assert!(
            String::from_utf8_lossy(&human.stdout).contains(detail),
            "{human:?}"
        );
    }

    std::fs::write(repo.join(".git/fixture-inventory"), "binding validated\n").unwrap();
    let retry = attempt().await;
    let landed = json().await;
    assert_ne!(
        landed["last_hash"], "-",
        "retry did not create a root: {retry:?}; {landed}"
    );
    assert_ne!(
        landed["health"]["current"], "awaiting_first_commit",
        "{landed}"
    );
    assert!(landed["health"].get("first_commit_guard").is_none());
    assert!(!landed["hint"]
        .as_str()
        .unwrap()
        .contains("first commit blocked"));
    assert!(landed["health"].get("last_push").is_none());
    assert!(!home.join("sync-state/push-history").exists());
    assert!(!repo.join(".git/dracon-first-commit-guard.json").exists());
    assert!(repo.join(".git/fixture-hook-ran").exists());
    assert_eq!(
        std::fs::read(repo.join("first.txt")).unwrap(),
        b"later worktree edit\n"
    );
    assert_eq!(git(&repo, &["show", "HEAD:first.txt"]), b"staged intent\n");
}
