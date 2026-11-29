# dracon-sync v0.114.0

- Short pushes can proceed alongside long-running publication hooks when memory headroom permits. The fleet dashboard shows which repository is publishing, which ones are waiting for admission, and the configured GitHub owners.
- The stale-lock sweeper preserves an index lock owned by a live epoch even if its process scan misses the owner. It also preserves locks replaced during inspection.
- Background spool cleanup checks that redundant data is already published through a configured remote. A separate verification command can reconstruct recovery data while retaining the source spool.
- Configured ownership policy can transfer eligible private GitHub repositories above the local Git storage threshold.

## Install

```sh
cargo install dracon-sync --version 0.114.0 --locked
```

[Changes since v0.113.99](https://github.com/DraconDev/dracon-sync-background-auto-commit-multi-remote/compare/dracon-sync-v0.113.99...dracon-sync-v0.114.0)
