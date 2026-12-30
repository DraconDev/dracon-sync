# dracon-sync v0.115.1 (2026-12-30)

Invisible git sync daemon for deterministic AI-assisted development.

## What's Changed

- A repository no longer stops committing when a tracked file or symlink is
  replaced by a directory while more than 100 deletions are pending. The stale
  entry is removed from the index; the directory on disk is untouched.
- A repository refused for 30 minutes stays "blocked" while a retry runs,
  instead of flipping back to "working".
- The "Sync Blocked" alert states the last refusal, and a bulk deletion refusal
  names the path that caused it.
- Updated `libgit2-sys` and `zbus` for RUSTSEC-2026-0731 and RUSTSEC-2026-0724.

See CHANGELOG.md for details.

## Install

```bash
cargo install dracon-sync --version 0.115.1
```

**Full Changelog**: https://github.com/DraconDev/dracon-sync/compare/dracon-sync-v0.115.0...dracon-sync-v0.115.1
