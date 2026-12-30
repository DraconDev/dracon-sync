# Changelog

All notable changes to `dracon-sync` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Note**: prior to 0.112.12, `dracon-sync` was developed inside the
> [`DraconDev/dracon-utilities`](https://github.com/DraconDev/dracon-utilities)
> monorepo. Releases 0.0.0–0.112.11 are recorded in
> [`dracon-utilities/CHANGELOG.md`](https://github.com/DraconDev/dracon-utilities/blob/main/CHANGELOG.md)
> under the `dracon-sync` heading. From 0.112.12 onward, this CHANGELOG
> is the canonical record.

## [Unreleased]
## [0.115.1] - 2026-12-30

### Fixed
- A repository with more than 100 pending deletions no longer stops committing when one tracked file or symlink has been replaced by a directory. Git reports that path as deleted, but the bulk deletion's absence check refused the whole batch on every cycle, which also held back all other changes. Such paths are now left out of the bulk batch and removed from the index by the ordinary batch; the directory on disk is untouched.
- A repository that has been refused for 30 minutes now stays "blocked" in `repos` and the web console while a retry is running, instead of flipping back to "working".
- The "Sync Blocked" alert now states the last refusal, and a bulk deletion refusal names the path that caused it. Previously the alert always suggested a merge or ownership problem.

### Security
- Updated `libgit2-sys` to 0.18.9 and `zbus` to 5.19.2 (RUSTSEC-2026-0731, RUSTSEC-2026-0724).

## [0.115.0] - 2026-12-25

### Changed
- A bare `dracon-sync repos` on a terminal now opens the read-only web console (`http://127.0.0.1:7717/`) instead of the interactive terminal monitor. If the console is not running, it prints the start command and the one-shot summary. The monitor is deprecated but still available with `--tui`; `--table`, `--json`, `--summary` and piped output are unchanged.
- The short publication lane is now chosen from measured push time instead of hook ownership. Three consecutive destination pushes under 60 s qualify a repository (up to 25 commits ahead); one slow push returns it to the heavyweight lane. Repositories without enough history keep the previous hook heuristic. Previously any repository with a custom pre-push hook shared the single heavyweight lane, so quick pushes waited behind multi-minute ones.

### Fixed
- A commit that finished normally is no longer occasionally reported as a failed sync with "No such device (os error 19)". The kernel returns that error when a finished worker's cgroup disappears while its state is being read; it now counts as removed, like "not found".
- Two remote names that push to the same repository (typically `origin` and `github`) now count as one destination, judged by the freshest tracking ref. A push through one name left the other looking behind, which dispatched an empty push on every cycle.
- A refused merge conflict now names up to 8 of the unmerged paths, their recorded stages, whether HEAD has the path, and the commands that resolve it. Previously the log repeated a message without any path while auto-commit stayed held.
- Aggressive redundant epoch-spool reclaim no longer vetoes a spool whose producer endpoint names an unpublished object (in practice the epoch's `write-tree` result). The endpoint bytes are rescued to `.git/dracon-rescue/opaque-redundant` before removal, and removal still requires every object in the universe and every index entry to be proven published; non-aggressive mode keeps the fail-closed veto. Unpublished trees in retained packs are proven by their leaves (every leaf blob published) instead of by reachability of the staged tree objects themselves; blobs, commits and tags remain fail-closed, and index-less aborted spools are redundant when quiescent with no unpublished pack content. First operator drain after deploy: 884 spools removed from dracon-platform and 311 across five other repos; spools whose content was never published remain preserved for the qualified recovery route.

### Added
- `dracon-sync repos --no-open` prints the console URL without launching a browser.

## [0.114.8] - 2026-12-12

### Fixed
- Large tracked-deletion waves no longer use the small content batch limit. The daemon commits missing tracked paths separately, then gives pending additions and modifications a turn even if more removals remain. Ordinary capped batches reserve room for both new and tracked work. Existing staging, exclusions, ownership, and hooks still apply.
- The repository monitor now ignores timestamp-only filtered-index churn, keeps aligned repositories clean during scheduler admission holds, and distinguishes current queued work from active publishing and retry states.
- Monitor owner labels use distinct deterministic colors, and historical successful pushes are shown as past results when newer work is outstanding.

## [0.114.7] - 2026-12-10

### Fixed

- Publication admission now reserves a dedicated heavyweight lane, so a second long push cannot monopolize all publication capacity or block short/aging repositories; memory pressure still blocks new work fail-closed.
- Stuck-ahead and dispatch-starvation notifications no longer page as push failures while memory admission is held without a recorded failed attempt; health exposes the memory-admission dimension separately.

## [0.114.6] - 2026-12-10

### Fixed

- Manual spool repair now performs a bounded repeat drain using in-process refusal proofs, so an emergency operator pass can move past permanently refused old spools and reach later published candidates; daemon cooldown and safety boundaries are unchanged.

## [0.114.5] - 2026-12-10

### Fixed

- Health now reports publication convergence separately from spool/storage pressure, so a storage backlog does not masquerade as a stuck publication outage.

## [0.114.4] - 2026-12-10

### Fixed

- Added opt-in recovery-backed aggressive redundant-spool cleanup. When all retained Git objects and index entries are proven published, opaque producer endpoint bytes are rescued and checksummed before removal; unique, unpublished, live, and non-producer unknown payload remains protected.

## [0.114.3] - 2026-12-10

### Fixed

- Post-commit freshness-hook failures are now advisory after the commit ref is published. A stale build no longer creates false pending publication work or retains a full-tree epoch spool; the warning remains visible for the repository's freshness dimension.

## [0.114.2] - 2026-12-10

### Changed

- License changed from AGPL-3.0-only to MIT (operator strategy change, 2026-12-09): the daemon's automatic `standard_files` LICENSE template and this crate now ship MIT. Previously released versions remain under their original AGPL-3.0-only terms.

## [0.114.1] - 2026-12-09
## [0.114.0] - 2026-11-29

### Added

- Report publication admission waits, active pushes, and configured GitHub owners in the fleet dashboard.
- Support configured automatic transfers of eligible private GitHub repositories when local Git storage exceeds 2 GiB. The 2 GiB GitHub limit on each push is measured separately.
- Add a verification command that reconstructs a recovery record for an owned epoch spool and preserves the source.

### Fixed

- Let short publications proceed alongside a long-running push hook when memory headroom permits. Distinguish admission waits from hook execution, guard refusals, and inspection failures.
- Protect daemon-owned index locks with a kernel advisory lock. The stale-lock sweeper rechecks file identity after inspecting holders, so a live epoch or a replacement lock survives the sweep.
- Keep redundant-spool cleanup off the commit path and require publication evidence from a configured remote. The legacy object-presence diagnostic is read-only. Live reclaim of spools that require recovery remains disabled.


- **A deliberate asset retirement no longer wedges a watched repository.** The
  bucket forward-only guard is a hard stop on the daemon's commit path: one
  staged protected-asset deletion blocks that commit AND every change queued
  behind it, on every retry, so the repository has no path to convergence.
  Observed live on `dracon-platform` (2026-11-21, pinned 20:27 -> 21:31 by one
  superseded cover JPEG while 20+ unrelated files waited, reported as a
  transient `⏳ RETRYING`). The guard wrapper now accepts an explicit
  `DRACON_BUCKET_GUARD_MODE=warn` opt-in that demotes ONLY
  `BUCKET_STRATEGY_GUARD_FORWARD_ONLY` to a recorded warning; every other
  refusal still fails closed and the wrapper's default (no mode set, i.e. every
  interactive `git commit`) is unchanged. The daemon sets that mode on both of
  its guard invocations and on the sealed-commit hook chain it runs, and turns
  the emitted warning into one journal line, a persisted
  `<gitdir>/dracon-bucket-guard-demotion.json` record, and a CONCERN row whose
  hint names the retired path and the `git revert` route — so an admitted
  retirement is evidence, never a silent deletion, and a demoted pass is not
  reported as healthy. See
  `dracon-platform/docs/design/bucket-forward-only-demotion-2026-11-21.md`.
- Reject future outage evidence when pruning forge incidents. Serialize the
  daemon's concurrent forge-health updates and publish JSON atomically, so
  stale timestamps cannot extend outages and readers cannot see partial files.
  See `docs/design/audit-followup-2026-11-16.md`.
- Bound daemon stderr reads and progress frames before allocating a whole line.
  Hooks that emit a large line without a newline can no longer bypass the
  diagnostic limit; progress notifications are coalesced instead of queued.
- Coordinate pushes and maintenance by the common Git directory so linked
  worktrees sharing an object store cannot repack underneath each other's push.
- Failed or incomplete sandbox lookups now retain execution inside the daemon's
  sandbox and retry later. Only successful sandbox policies are cached.
- History probes check their deadline before spawning or accepting a child
  result, including an already-expired budget.
- Ship the memory-pressure guard and a verified, pidfd-based graceful recovery
  helper. Owned pressure pauses request recovery after two minutes (30-minute
  restart cooldown) and release after sync's footprint falls, even if other
  processes keep host PSI high. If memory throttling prevents shutdown, the
  helper cancels only verified read-only Git probes in that daemon's cgroup
  with SIGTERM to release headroom. Manual pauses and memory limits remain
  intact. See `docs/design/audit-remediation-2026-11-16.md`.

- **`dracon-freeze-watchdog` backstops the dracon-system guard's watchdog.** On 2026-11-14 the guard and `dracon-system-guard-watchdog.timer` were stopped together and nothing could restart a stopped timer (15 min unguarded). The freeze watchdog (a different unit, from this repo) now re-arms that timer when it is ENABLED but inactive. It does nothing when `~/.dracon/dracon-system.maintenance-hold` exists or when the timer was deliberately disabled.
- **A repack no longer turns a one-commit push into a full-history upload.**
  `git push` reads the pack list once, early, and after the pre-push hook
  checks the remote's tips with a lookup that does not re-read it. An
  auto-gc `repack -d` during the hook packed the freshly committed loose
  objects (including the remote's tip) and deleted the loose files, so the
  push treated the tip as unknown and sent the whole history.
  browser-extensions-shared (7.6 GiB of packs, ~3-minute pre-push gates) had
  three such pushes rejected by GitHub as "pack exceeds maximum allowed size
  (2.00 GiB)" on 2026-11-14, each overlapping an incremental repack, while
  the same deltas pack to ~20 MiB. Auto-gc now defers while a push to the
  same repository is in flight (no failure or backoff recorded; it retries on
  a later probe), and a push that arrives during a repack waits for it. A
  test reproduces the inflation against a local bare remote.

## [0.113.99] - 2026-11-14

### Fixed

- **Auto-gc no longer loops a full repack it can never finish.** The
  loose-object trigger now runs an incremental `git repack -d -l` (pack the
  loose objects into one new pack) instead of a full `git gc`, which also
  rewrote every existing pack. On browser-extensions-shared (7.6 GiB of
  packs, 600 MiB loose) the full gc held 860 MiB, timed out at 600s and was
  retried every 15 minutes all night, reading ~120 GB. Full `gc` remains
  for the garbage and pack-growth triggers.
- **Auto-gc runs outside the daemon's cgroup.** `git gc` and `git repack`
  now run in a transient unit under `dracon-sync-push.slice`, like pushes
  and commit hooks, so repository-sized maintenance cannot pin the daemon at
  its `MemoryHigh` (falls back to a direct `Nice=19` spawn without a user
  manager).
- **Git's built-in auto-gc is off for daemon-spawned Git.** The daemon
  now runs its Git children with `gc.auto=0` and `maintenance.auto=false`
  (via `GIT_CONFIG_PARAMETERS`, set before the runtime starts, `daemon`
  subcommand only). A commit or fetch otherwise starts Git's own
  `gc --auto` as a daemon child, inside the daemon's cgroup and without a
  timeout: one on `~/.dracon` ran `pack-objects` for 2.6 hours at 1.1 GiB.
  The daemon's own auto-gc replaces it. Interactive Git is unaffected.
- **Failed auto-gc backs off.** Each consecutive failure doubles the retry
  wait (15 min → 30 → 60 … for the loose trigger, 1h → 2h … for garbage),
  capped at one day; a success resets it. The failure log now reports the
  failure count and the next retry time.

- **Operator NixOS module: systemd-oomd no longer kills the daemon for
  its own throttling.** `ManagedOOMMemoryPressure` is now `auto` (was
  `kill`). oomd judged the daemon cgroup's *own* memory pressure, which
  the unit's `MemoryHigh=1024M` cap produces by itself, and SIGKILLed
  the unit 5 times on 2026-11-13. `MemoryMax=1400M` still bounds real
  overruns, `ManagedOOMSwap=kill` stays, and pushes and hooks keep their
  own slice policy. Needs `nixos-rebuild switch`.
## [0.113.98] - 2026-11-13

### Fixed

- **Crash-abandoned spools and `git rm` reports leaked forever.** A producer killed before settlement can never write its settled marker, and 415 endpoints held only the daemon's own `rm '<path>'` stdout; together they kept almost every aged spool unprovable (live preview: 34 provable of ~880 after the 2026-11-13 OOM loop). Inactivity is now also proven by abandonment (owner lock held by the reclaimer, no live scope, nothing changed for 24 h, no process referencing the spool via `/proc`), and exact `rm '<path>'` lines are accepted; every content proof is unchanged. Live preview 34 → 324; an independent re-proof of all 325 found 0 disagreements. Design doc `docs/design/spool-abandonment-2026-11-13.md`.
- **Journal noise.** Spool refusals are counted by reason in each pass summary instead of one line per spool per pass (~55,000 lines/day; `DRACON_SYNC_DEBUG=1` restores them), and the expected `reset-failed … not loaded` for an already-collected producer unit is no longer logged.
- **Malformed commit identities were committed silently.** freeport committed as `--global <--global>` and hellhunter as `- <->` (530 commits) with only an `untrusted_email` hint. The daemon now refuses to auto-commit when the effective author or committer (`git var`) has an empty or option-like name, or an email without `local@domain` shape, and names the `git config --local --unset` fix. Well-formed but untrusted identities remain warnings.
- **Commit hooks still ran in the daemon's cgroup, and systemd-oomd killed the daemon for it.** After push isolation shipped and the stale `/run` drop-in was removed (so `MemoryHigh=1024M` finally engaged), dracon-platform's pre-commit bucket guard (`node bucket-strategy.mjs`, ~360 MB) plus the daemon (~250 MB) and its git children pinned the unit at its soft limit; memory pressure stayed above 60% for 30 s and systemd-oomd killed the whole unit 7 times between 14:46 and 15:01 on 2026-11-13. `git hook run …` — how the daemon runs every commit hook around a sealed commit — now uses the same transient-unit path as pushes (`dracon-sync-push.slice`, mirrored sandbox, explicit stop on timeout/cancel). New test `commit_hooks_run_outside_the_daemon_cgroup` (fails with `DRACON_SYNC_PUSH_ISOLATION=0`).
- **A refusing commit hook hid its reason and leaked a directory per pass.** freeport's bucket high-water pre-commit guard (`BUCKET_STRATEGY_HIGH_WATER`: projected 1.267 GB ≥ limit 1.243 GB) refused every sealed commit for two days, but the journal only said `refused epoch message retained at …/dracon-epoch-message-XXXX` — sync failures logged the outermost `anyhow` context only — and each refusal kept a fresh private directory the spool reclaim cannot prove it owns (1378 in freeport). Failures now log the full error chain (`{:#}`), so the hook's stderr is in the journal, and a refusal saves the message to one fixed `<gitdir>/dracon-refused-commit-message` (overwritten) instead of keeping a directory.
- **A repository's pre-push hook could OOM-kill the whole daemon, in a loop.** On 2026-11-13 the daemon was killed by the kernel 43 times in 3 hours (systemd restart counter 26+, one kill every ~4 minutes) while `health` stayed green. The 2026-11-11 host hardening capped the daemon unit at `MemoryMax=1400M`, and daemon pushes ran their hooks inside that cgroup: browser-extensions-shared's gate (up to 8 parallel workspace typechecks; measured peak 4G) crossed the cap, the kernel killed the daemon, systemd restarted it 30 s later, and the same push began again. 186 commits stayed unpublished and every other repository's in-flight work was aborted with each kill. Daemon pushes now run **in their own transient user service** (`dracon-push-*.service` under `dracon-sync-push.slice`, via `systemd-run --user --wait --pipe`), so a hook's memory is not the daemon's. Design doc `docs/design/push-unit-isolation-2026-11-13.md`. The daemon sets no limit itself; the slice's budget is host configuration (the operator NixOS module now defines it). The unit mirrors the daemon's own filesystem sandbox (`ProtectSystem`, `ProtectHome`, `ReadWritePaths`, `PrivateTmp`, …, read back from the daemon's unit), keeps `Nice=19`, and is stopped explicitly on timeout and cancellation (killing the `systemd-run` client does not stop its unit); `RuntimeMaxSec` backstops a daemon that dies mid-push, and daemon start-up stops orphaned push units. A unit killed by its budget is classified as a local resource failure ("exhausted its isolated memory budget") and fails fast instead of re-running the hook through the retry, pull and HTTPS-fallback arms. The HTTPS-fallback askpass script moved from the daemon's private `/tmp` to `~/.local/state/dracon/sync/askpass/` (0700) so the unit can read it. Without a reachable user manager, or with `DRACON_SYNC_PUSH_ISOLATION=0`, pushes run directly as before.
- `health` could not see a restart loop or incoherent unit memory limits. A new **Containment** row (and JSON fields) reports daemon starts in the last hour (unhealthy at ≥4; the daemon also logs 🚨 at start-up), flags an effective `MemoryHigh` at or above `MemoryMax` — on 2026-11-13 a stale runtime drop-in (`/run/systemd/system/dracon-sync-operator.service.d/10-resource-headroom.conf`, `MemoryHigh=1536M`) overrode the module's 1024M and sat above `MemoryMax=1400M`, so soft reclaim could never engage — and names the runtime drop-ins responsible; it warns when push isolation is unavailable.

- Epoch spools leaked faster than the redundant reclaimer could remove them (2026-11-12: 13.4k aged spools / 13 GiB fleet-wide, dracon-platform alone creating ~200/hour). Three causes, all fixed; design doc `docs/design/spool-reclaim-throughput-2026-11-12.md`. (1) **Throughput ceiling**: a pass ran at most once an hour and examined at most 64 spools, i.e. ≤1,536 spools/repo/day against ~4,800/day created. The cooldown is now 10 minutes and a pass is bounded by a 120 s wall-clock budget (checked between spools) instead of a 64-spool cap; the reachability walk the cooldown was protecting costs ~2 s on the largest repo since the single-walk change. (2) **Head-of-line starvation**: candidates are visited oldest-first and the oldest are the permanently unprovable ones (legacy spools without a fence), so every pass re-proved the same ~440 refusals and never reached the provable backlog behind them. A process-local refusal memo now skips a spool whose last refusal is still the answer: refusals that depend on published state (`NotYetPublished`: an unreachable object, an index entry no published tree has, a producer name that is neither published nor an owned pack) are retried as soon as the published ref tips move; spool-intrinsic refusals are retried daily; any change to the spool directory invalidates its memo. The memo can only make the reclaimer skip a spool, never remove one — the proof itself is unchanged. Each pass now logs one `🧹 … spool reclaim pass:` summary (removed / newly refused / known-refused skipped / deferred), and each refusal is logged once instead of once per pass. (3) **Self-inflicted unprovable spools**: the epoch path ran `git rm --cached` without `-q`, so Git's `rm '<path>'` lines landed in a `producer-io-*` endpoint and the reclaimer treated them as unknown payload (225 spools). It now passes `-q`, as the hygiene de-index already did.
- The redundant reclaimer could not finish a pass on a real repository, and could prove nothing at all in a repository with submodules. Found by running the new read-only preview against live spools (`repair spools` without `--apply`) before release: (1) **History proof cost.** An index entry that matched no published tip was proved by spawning, per unmatched entry (≤512) and per published ref (9 on browser-extensions-shared, five sharing one tip), a `rev-list -- <path>` plus up to 64 `rev-parse`/`ls-tree` calls, restarting on the next ref whenever one entry failed — >300 s for one ref on a 247-entry spool, so the first ordinary spool consumed the whole pass and the pass was cancelled without a summary. It is now ONE `git log --raw -z` over the published refs per pass, shared by all spools (full history: dracon-platform 3.1 s / 32 MB; ~/.dracon, the largest at 130k commits, 3.5 s / 44 MB). The window is 250k commits, i.e. full history fleet-wide: a 20k window left 704 of 956 dracon-platform spools unprovable on files last edited months earlier. Sound by construction — a raw post-image is an entry of that published commit's tree; local branches are still never consulted. (2) **Gitlinks.** Submodule pointers (mode 160000) name commits in the SUBMODULE's object database, so the parent's reachability walk never lists them and every dracon-platform spool was refused as "holds an object that no published ref reaches". Gitlinks are excluded from the object universe (the spool holds no bytes for them) but are still proved as entries: the published tip or history must record exactly (path, 160000, commit). Measured effect on live spools, one pass each: dracon-platform 0 → 742 provable, ~/.dracon 2,022, browser-extensions-shared 232.
- The published-history walk is streamed instead of captured: full raw history of browser-extensions-shared is ~84 MB, beyond the 64 MiB output-capture limit, so the walk failed and — because the failure was not remembered — was re-run (≈13 s) for every spool, leaving a pass able to examine only 145 spools and prove none. It is now parsed incrementally (only the deduplicated entry set is kept) and loaded at most once per pass, failure included; a pass-level failure is never memoized as a spool refusal. Preview on browser-extensions-shared: 0 → 465 provable.
- `dracon-sync repair spools` without `--apply` now runs the full redundancy proof read-only and reports how many spools an apply would remove, instead of only the inventory. Spool identity is bound to device+inode, so a copied repository cannot answer that question; the preview takes only the same transient flock on the existing owner file that a real pass takes, bypasses the cooldown and records no memo.
- A single failed `systemctl --user show` aborted the whole sync epoch (9 failed syncs in 12 h, clustered under host load, each leaving a retained spool) and the error dropped systemd's stderr. The query is read-only and every caller re-validates unit identity on the result, so it is now retried up to 3 times (250 ms / 500 ms backoff) and the final error carries stderr.
- `dracon-sync health` reports the aged epoch-spool backlog (new `Spools` row; `spool_backlog_*` in `--json`) and is unhealthy above 5 GiB. Both spool leaks (2026-11-07, 2026-11-12) grew for days with health green; the disk filling was the first visible symptom.
- A frozen daemon logged `⏸️ sync daemon paused` on every ~1 s wake (~3,600 identical lines/hour). It now logs on entry, on a changed reason, and every 5 minutes.

- The stale-mirror repair only refreshed the ONE remote named by `branch.<branch>.remote`. The daemon pushes each mirror by name, so `git push github …` updates `refs/remotes/github/main` while the branch's single upstream value (here `origin`, which shares github's URL) left the other names untouched. `count_ahead_commits()` takes the MAXIMUM across every existing tracking ref, so one unrepaired name permanently poisons every consumer of that number: `browser-extensions-shared` was reported as 1784 commits ahead when the real distance was 31, every push for it scaled 900 s → 5400 s, the "Stuck Ahead (Unpushed)" alert stood permanently, and the auto-commit backstop stopped committing fresh edits because 30 unpushed commits looked stuck for hours. `refresh_stale_upstream_ref()` now walks every configured remote name, skips any whose tracking ref already equals HEAD (zero network cost in the normal case), and fetches the rest. Guarded by `test_refresh_stale_upstream_ref_repairs_every_mirror_name`, which asserts the pre-fix inflated count and then proves both names converge.

- The REM column rendered its forge icons in leg-discovery order, so the same two active forges produced two different pictures: a repo whose `origin` was GitLab (`capture-anime-girls`, `polis`, `one-mil-girls`, `neonbreak`, `hellhunter`) rendered `🦊🐙` while GitHub-origin repos rendered `🐙🦊`. A column that is scanned by icon shape cannot depend on which remote happens to be named `origin`. The cell is now ordered canonically by forge — 🐙 GitHub, 🦊 GitLab, 🗻 Codeberg, matching the header legend — with unfamiliar remote labels kept as a deterministic alphabetical tail instead of being dropped. The sort is stable, so two DISTINCT projects on one forge still show two icons (the topology that keeps both push legs visible), and it is a rendering concern only: the JSON row keeps `push_to_forges` index-aligned with `push_to_remotes`, because leg *i*'s forge is a fact about that leg, not about the column.

- A repository pushed the same object to the same forge project twice, and the repository table hid the fact that GitHub was receiving every commit. `filter_remotes_by_exclude` compared remote **names**, so a mirror whose resolved URL named the same project as `origin` (eight repos in the live fleet: db-gateway, dracon-platform, dracon-utilities, empire, eve, mcode-plugins, opencode-plugins, terhub) was pushed a second time every round — measured on `browser-extensions-shared`, rev `d5864cdb0a` was gated by attempts `V3eH58` **and** `tso5KA` (14 gates each), roughly half of all publication wall clock re-proving a byte-identical tree. Because `origin` was never part of `push_to`, a repo publishing GitHub through `origin` rendered with no GitHub icon at all (`push-to: gitlab [excl:github,codeberg]` while GitHub received 41 commits in the preceding hour). Both paths now call ONE calculation, `multi_remote::effective_push_targets`, which de-duplicates by resolved forge identity — `forge::remote_project_identity` is defined once in `forge.rs` and delegates to `canonical_repository_url`, so `ssh://…:22` and `https://…:443` spellings compare equal and an unparseable URL never costs a target. A same-host mirror with a DIFFERENT slug is kept (drift, not duplication) and the name-based `exclude_remotes` opt-out still wins.
- The REM column reported `github,gitlab` even on a repo whose duplicate `github` mirror had just been de-duplicated — the push-target list named a destination that was no longer pushed. `push_to_remotes` is now the LEG list (`origin`, mirror names) and `push_to_forges` carries the forge family per leg, so `db-gateway` reads `push-to: origin,gitlab [dup:github]`: GitHub is absent from the target list, `origin` is the github leg, and the 🐙 still renders from origin's URL. `[dup:...]` stays a separate receipt from `[excl:...]` because an automatic de-dupe and an operator opt-out are different reasons a destination is not pushed.
- The "Stuck Ahead (Unpushed)" alert fired on a flat 10 minutes of "the queue is non-empty", while the daemon had granted that same queue a publication budget of up to an hour. `scale_push_timeout()` sizes every push by the queue depth — at the live 900 s base a repo 13 commits ahead is given 1800 s, 28 ahead 3600 s — but the alert's threshold was a hardcoded `STUCK_AHEAD_THRESHOLD = 600s`, so a round the daemon had explicitly permitted to run for half an hour was reported as "commits not reaching origin for >10 min — push may be failing". On a fast-producing repo the queue is never empty, so the alert fired every 30 minutes while the daemon was publishing normally. That alarm is what sent the coding agents into a hand-verification loop: they saw the alert, saw an unpushed queue, and started polling `git ls-remote` and spawning duplicate test suites to verify a push that was merely slow. The threshold is now the daemon's own budget for that queue depth (`stuck_ahead_threshold()` = `max(600s, scale_push_timeout(base, ahead)) + 120s` grace), and the alert carries the queue depth, the age of the queue and the budget the round was allowed, so a reader can tell "slow round" from "broken push". A genuinely failing push still alerts: its budget expires, the attempt fails, and the stuck-push ledger takes over with the real cause. `RepoActivity` now carries the observed ahead depth that the threshold is derived from.
- The ahead count came from the FIRST existing remote-tracking ref instead of the most out-of-date one. `count_ahead_commits()` walked `refs/remotes/origin/<branch>` and then the `github` / `gitlab` / `codeberg` mirrors and returned the count of the first ref it found. A repo whose `origin` was current but whose `gitlab` mirror lagged reported `ahead=0`, so the daemon classified it as converged and scheduled no push at all — the mirror stayed behind with no push ever attempted. The count is now the MAX across every tracking ref that exists, because a push has to succeed against every remote and the most-lagging remote is the one that decides whether work remains. A repo with no tracking ref anywhere still counts as never pushed from this clone.
- A push that the daemon itself killed at its operation deadline was reported as "transport/auth failure (network, timeout, or credentials)", which sent the operator to the network and the credentials instead of to the thing that actually ate the budget. The daemon's own runner prints `<label> timeout in <dir> after <n>s idle (<m>s hard cap)`, and `hard cap)` appears nowhere else in the tree — the forge's own "Push operation timed out" does not carry it — so the deadline event could be told apart from a forge-side timeout. `classify_push_failure()` now labels it "local operation timeout (daemon stopped waiting at its deadline — inspect hook/transfer progress and the operation budget; remote health is not established)". The change is LABEL-ONLY: the timeout still counts against the stuck-push budget and is still not transient, because the deadline can be consumed by a hook, a payload or a transfer, and none of those should retry silently forever. The new arm sits after the transient-outage arms and after the divergence arm, so a genuine forge outage still wins and a non-fast-forward is never relabelled.
- The SSH hardening only passes the operator's config to ssh when that file exists. `git_ssh_hardening()` always passed `-F $HOME/.dracon/secrets/ssh/config`, and ssh refuses to start when `-F` names a file that is not there ("Can't open user config file ..."), so every SSH push on a machine without the fleet's config store failed with a configuration error and the daemon reported that instead of the real cause. The rest of the hardening (BatchMode, ConnectTimeout, ConnectionAttempts, the keepalives, the SSH_ASKPASS unset) is unchanged.
- The S3 storage fixture assembles its AWS access key at run time. The key is secret-shaped, so the warden's clean filter encrypted it in the committed blob: the working tree (which the filter decrypts on checkout) had the key and the tests passed locally, while the runner and the Nix sandbox read the committed source, where the credential's length and charset checks rejected the encrypted tag and twelve tests failed.
- Cancel owned Git/hook children and release the operation lease when one-shot sync commands receive TERM/INT.
- Serialize daemon and CLI sync operations with a shared Git-directory lease; defer competing operations without counting a push failure.
- Derive worker watchdog deadlines from configured multi-remote push budgets instead of cancelling permitted long pushes after a fixed 15 minutes.
- Reconcile concurrent ref-update races only when fresh remote evidence proves an unchanged local HEAD is already published; preserve genuine hook and policy failures.
- Repository reports read current scheduler evidence after slow Git probes, avoiding stale UNKNOWN results while retaining the 30-second evidence limit.
- Raise the service task budget from 96 to 512 so Git filters and Node pre-push workers do not exhaust the daemon's shared process/thread ceiling. The NixOS operator module now carries 512 as well, and a new parity check compares every source that defines the budget (`scripts/check-task-budget-parity.sh`, with a regression test that tolerates a harmless change and still detects drift). The operator applied `scripts/30-tasksmax.conf` to the live root-owned unit on 2026-10-21 (11:07 BST), so the running service now enforces `TasksMax=512` as both the unit property and the kernel cgroup `pids.max`.
- The task-budget parity check resolves the live unit's budget the way systemd resolves it (merged unit, or base file plus `<unit>.d/` drop-ins) instead of reading the base unit file alone, so an applied drop-in is no longer reported as deployment drift with instructions to install it again. It also reports the kernel-enforced cgroup `pids.max` separately, because that ceiling only changes when the service restarts. A `systemctl show` result is used only when the reported unit `Id` matches the unit that was asked for — `systemctl show` on a name that is not a live unit falls back to the caller's own scope and returns that scope's properties.

### Added

- A redundancy-only epoch spool reclamation route (`dracon-sync repair spools --apply` and the daemon's periodic sweep). The qualified reclaim transaction stays interlocked off, so it still removes nothing; this route is separate and removes a spool ONLY when every byte it holds is already durably published: the producer fence plus an identity-bound settled marker prove quiescence, the object universe (private index entries plus every retained pack object) must be REACHABLE from a published remote-tracking ref in the repository's own object database, the spool index must describe exactly a published tree entry for entry, and no other non-empty file in the spool may carry unknown payload. Object presence is not durability — a dangling object can already be past Git's prune grace — so reachability, not `cat-file` presence, is the proof. Local branches, tags and unconfigured remotes are never published proof, and `git write-tree` is never used on the spool index because it can create tree objects in the main object store and honours a stale cache-tree. Every removal is announced with a durable `dracon-redundant-reclaim.jsonl` record and a `🧹` audit line naming the spool, the number of verified objects and the published ref that proved redundancy. Anything that fails a check — legacy spools without a fence, unsettled or mismatched markers, preserve markers, unpublished objects, an index that matches no published tree, a graft file, a repository with no published ref — is preserved and classified.

### Fixed

- Automatic GC can be switched off per repository (`auto_gc_disabled` in `<repo>/.dracon/dracon-sync.toml`). A repository whose object store is too large to repack inside the gc timeout made EVERY automatic attempt fail after burning the full cap, then retried on its cooldown forever. `ai-auto-video` measured 2026-11-07: 546 loose objects totalling 12.2 GiB (large media), **20 gc failures and 0 successes across six hours**, each attempt swapping >10 GiB on a 30 GiB host and holding ~1.5 GiB resident at multiple cores. Two attempts collided with an in-progress slimming backup bundle and drove load past 80 with `MemAvailable` at zero, to the point ordinary commands could not run. Retrying cannot converge — `git gc` must repack the whole store to discover it is over budget — so the global default is unchanged (gc remains a real self-heal elsewhere) and the affected repository opts out. This is a tuning choice, not a safety bypass: gc creates no commits, touches no refs, and prunes nothing inside Git's two-week grace, so every object is kept. Wired as both halves per the per-repo-knob rule (`SyncPolicy::auto_gc_disabled` + `RepoPolicyOverride::auto_gc_disabled`, merged by `policy::repo_auto_gc_disabled` at the `maybe_auto_gc` call site), with an unparsable override falling back to the global value rather than silently re-enabling the pathology. Live effect after restart: load 83.9 -> 5.9, `MemAvailable` 0 -> 7.1 GiB, zero gc triggers (v0.113.96).

### Improved

- A dropped duplicate mirror is a visible observation, not silence. Origin's identity is claimed first, mirrors are walked in push order (`priority` ascending, name tiebreak), and only a parseable collision drops a leg; the report renders `[dup:<mirror>]` and the JSON row carries `duplicate_mirrors`, so "this mirror stopped receiving pushes because origin already publishes the same project" is readable. Nothing on disk changes: the de-dupe returns names and the caller excludes them for the round, leaving `.git/config` untouched — the previous `github_mirror_is_origin` pre-exclusion reached `remove_stale_remotes`, whose answer to a display question was deleting configuration.
- The redundancy proof now understands what a producer endpoint actually records. `producer-io-*` files are the daemon's own I/O channel for one epoch Git command; the non-empty ones hold a revision expression naming the pack `git pack-objects` just wrote (`git pack-objects <basename>` names its output after a content hash of the pack, NOT an object id). The first version of the rule treated every endpoint token as an object id, so every real spool was preserved with "producer endpoint names an object no published ref reaches" and the route removed nothing at all. A token is now accepted when it is either an object id reachable from a published ref, or the stem of a retained pack this spool itself owns AND holds both halves of; the pack's own objects are already proven reachable by the universe check, so naming it carries no unpublished bytes. A path, a diagnostic, a non-text file, a mixed id-plus-text file, a bare index without its pack, and a hash that is neither published nor one of this spool's own packs all still preserve the spool. Eleven tests pin the accept and reject paths (v0.113.96).
- The redundant-reclaim route no longer starves the machine. It built its published-reachability proof by running one `rev-list --objects` walk PER published remote-tracking ref, and the fleet publishes the same history to origin, github and gitlab — so an identical ~500k-object traversal was repeated three to five times per repository, every sync cycle, to prove spools that then all failed anyway. Two changes: (1) reachability is now walked ONCE over all refs (`rev-list --objects <ref>...`); the union is identical because reachability is a union operation, so the proof never shrinks while the work drops to a single walk (measured 2010ms -> 976ms on browser-extensions-shared), and (2) the route now takes a per-repository hourly cooldown, matching auto-gc's. The cooldown is the decisive fix: the dominant blockers (a spool index that matches no published tree, a legacy spool with no producer fence) are properties of the SPOOL, not of the repository, so re-deriving them every cycle can never change the answer — it just re-paid the walk. Live effect: 955 blocked-spool lines and load average 38-59 with kswapd0 thrashing before; zero reclaim lines and a settled load after (v0.113.96).
- The constant-size `chunks_exact(2)` in the storage path decoder is now `as_chunks::<2>()`, which is what clippy 1.99's `chunks_exact_to_as_chunks` asks for (the lint fires on the runner's toolchain, 1.99.1, and not on 1.97).
- The forge-incident test makes its own change before the second attempt. The worktree used to provide that change by itself, because the warden's auto-harden step rewrote the staged file — on a machine without the warden there was nothing to commit, the attempt never reached the forge, and the shield was never exercised.
- The tests that drive the Node bucket runner report a skip when no Node runtime is present, instead of failing with a spawn error that names the bundle rather than the missing runtime. A runner with Node — the CI jobs, which install the bucket-runner's locked dependencies — still runs them for real.
- The GitHub pack-size measurement test uses a fixture repository rather than the checkout it runs in: the CI checks the nested repositories out at a SHA, which leaves them on a detached HEAD, and a detached HEAD has no branch to measure.
- The rendered-table width assertion measures the text with the ANSI colour codes stripped. comfy-table styles the table when stdout is a terminal — the Nix build's stdout is styled, a piped test run is not — and the escapes occupy no columns on screen, so the same table must measure the same either way.
- Repository legends use bordered, width-aware panels with clear explanations of UNKNOWN, historical push results, active remotes, file counters and per-push GitHub limits. The full key includes actions for failed pushes and missing scheduler evidence.

### Deployment

- Shipped this `[Unreleased]` work to the live daemon and the CLI on 2026-10-21 — the running daemon still executed the deleted Oct-19 inode and the installed CLI was the Oct-20 build, so neither had the operation lease, ref-race reconciliation, one-shot cancellation or push-budget work.
- Deployed artifact `sha256 3b9d4fb03835cf08c837b304cdb8f11ed2a3b4eee4e20d39175dbabd9ceb0ef2` (replacing `df7ec12868123cd1b70156def998e19e3ef5af790886c46427a48bd9e39a3564`), daemon PID `2039261` → `2042366`.
- Method: atomic replace of `~/.local/bin/dracon-sync` (sibling temp file + rename), then a graceful `SIGTERM` to the daemon's main PID, which systemd's `Restart=always` respawned on the new binary. The service was never stopped — `systemctl stop` is banned by the daemon-quiesce policy.
- Receipt and rollback copy: `~/.local/state/dracon-sync/deployments/20261021T051118Z/` (`dracon-sync.before`, `dracon-sync.after`, `receipt.json`).
- Live task-budget state: `scripts/30-tasksmax.conf` was applied to the live root-owned unit on 2026-10-21 at 11:07 BST, so the running service enforces `TasksMax=512` (unit property and kernel cgroup `pids.max`, with `pids.current` at 61 at verification). The change took the graceful path — `sudo install` + `daemon-reload`, then a `SIGTERM` that systemd's `Restart=always` respawned as PID 3228336 at 11:07:50. The service was never stopped.

## [0.113.95] - 2026-10-05

### Fixed

- Gitlinks (mode 160000) are exempt from the staged-blob size gate: they stage a 40-hex nested pointer, never blob content, and the nested SHA never resolves in the parent store — so the R4-SC-05 post-stage sweep unstaged EVERY gitlink each cycle (fail closed) and froze all parent-pointer convergence fleet-wide from the 0.113.94 deploy. Pointer swaps add no bytes and skip the gate like deletions; the nested repos' own sync still gates their blobs.
## [0.113.94] - 2026-10-05

### Fixed

- Stale `index.lock` janitor runs every pulse, not just at startup: a lock created mid-session (crashed git, killed stage task) previously sat until the next daemon restart — dracon-platform stalled 6h on 2026-10-05 with zero journal trace, then stalled again the same day. The per-cycle sweep clears locks older than 120s only after `fuser` confirms no live holder (fail-closed on fuser error; fresh locks retained without consulting fuser); repos without a lock pay one stat. Worst self-heal is now ~2 min.
## [0.113.93] - 2026-10-03

### Fixed (workspace audit 2026-10-03, ROUND3 — 1 HIGH, 3 MEDIUM, 39 LOW)

- Nix watchdog scripts now come from the pinned utility inputs instead of git-filtered `${self}` (R3-H1): `home.file` sources are `${draconSyncSrc}/scripts/...` + `${draconSystemSrc}/scripts/...`, and `check-flake.sh` asserts the `.source` paths exist, so a future filtering regression fails CI instead of shipping empty executables. The nested-source pins were repointed at remote mains (which carry the scripts).
- The bootstrap sweep sizes the staged blob, not the worktree file (R3-M1): `staged_blob_sizes_for()` is shared with the M4 path, the sweep fails closed on unmeasurable blobs, and the unstage uses `git rm --cached -f` so index/worktree skew cannot wedge the sweep.
- `auto_commit_exclude_patterns` is now a global+per-repo UNION at every enforcement site (R3-M2): the old global-only gates dispatched per-repo-only configs every cycle while staging nothing. Single helper `effective_auto_commit_excludes()`; documented in AGENTS.md as the one union exception.
- A detached-HEAD ahead-count failure now propagates instead of reading as 0-ahead (R3-L01): the old `unwrap_or(0)` produced a success outcome that cleared the stuck ledger with zero failure accounting.
- The retry-budget docstring now names the extra transport-fallback attempt (R3-L02), and a total origin-push failure returns the fallback verdict joined with the earlier loop error instead of the stale loop error alone (R3-L03). The remote-vanishes race chains the SSH cause too (R3-L04).
- HTTPS fallback legs skipped for lack of a token now say so in the ledger (`no token configured (skipped)`, R3-L05) instead of leaving only the generic summary.
- One credential redactor (R3-L06): the push paths delegate to the all-scheme `ownership::redact_url_credentials` (the old https-only body leaked `http://user:pass@...` userinfo), and the auto-pull journal print is redacted. Ledger shape changes from `https://***@host/` to `https://host/`.
- `strip_url_credentials` strips only authority userinfo (R3-L07): `@` in path segments no longer mangles the URL.
- Askpass scripts are created exclusive-first with a retry counter (R3-L08): the best-effort pre-remove reopened the symlink race the O_EXCL contract closes.
- Warn+concern rows count once in `repos` summaries (R3-L09): precedence is concern > active > warn > ok via `row_bucket_counts()`, so the `--json` integers sum to `repos`. The JSON shape conventions are documented as a stable contract (R3-L10; no breaking change).
- The stuck ledger is serialized by an in-process mutex with reload-before-save in the apply phase (R3-L11): concurrent worker increments no longer lose updates and a cycle-start snapshot no longer clobbers them. FilterOnly honors the Success contract and clears the ledger (R3-L12).
- Cancelled push tasks map to `AllPaused` instead of `PushFailed` (R3-L13): an abort storm no longer burns failure budget. Stale Owned verdicts revalidate past the TTL with a two-strike flip (R3-L14): a single transient git error still cannot skip a good repo, but persistent origin/identity drift pauses sync with an alert.
- The never-implemented settling knobs are removed — both halves plus docs (R3-L15). Configs still setting `settling_max_delay_secs` / `dirty_max_age_action` parse fine; the keys are ignored.
- Same-host visibility divergence aggregates to unknown (R3-L17): two remotes on one forge naming different (account, project) pairs refuse aggregation before any query runs, so one forge's public verdict cannot authorize publishing a different project.
- The deployment checker matches symlinked roots on their canonical path (R3-L23): `~/.ssh → ~/.dracon/secrets/ssh` no longer false-positives read-only. `check-flake.sh` now asserts EVERY shipped-unit property plus watchdog timers and script sources (R3-L25); the flake gained the watchdog `Documentation`/`After` keys it was missing.
- `install.sh` echoes success only after the binary lands and removes the temp dotfile on failure (R3-L20); fresh installs `enable --now` the main services instead of printing "not found" and waiting on the watchdog backstop (R3-L30); unit-copy failures abort loud naming each failed copy (R3-L32). `uninstall.sh` removes all 8 watchdog units plus the notify scripts (R3-L27). The freeze watchdog skips when both `stat` variants fail instead of false auto-clearing on mtime=0 (R3-L29).
- Display batch: grapheme-width truncation fixes VS16 under-count and ZWJ over-count (R3-L33); full-tier ACTIVITY widened 11→13 with the advisory floor corrected to 315 (R3-L34); PUSH-TO green budget 22→30 (R3-L35); PENDING/push-stuck durations shorten (`30d`, R3-L36); tier docs refreshed to 16/16/23 columns with Rich ≥165 and Full opt-in (R3-L37); width mirrors re-mirrored to production (R3-L38); A/B compacts hostile counts and the 99-repo `#` ceiling + wrap behavior is documented (R3-L39, probed on comfy-table 7.2.2).
- Hardening without finding numbers: every git child is born non-interactive (`SSH_ASKPASS_REQUIRE=force`, agent socket preserved); non-UTF8 askpass paths fail loud per-forge; a mock-git test pins that permanent rejections bypass auto-pull.

### Changed

- `repos` uses a rounded frame with fewer grid lines, right-aligned counts and
  sizes, bold repository names, and a compact three-line key. The complete
  legend remains available through `repos --legend`. Stalled repositories
  show a red status and activity label even when marked active; warnings take
  priority over activity. All rich-table columns and screen-width sizing remain.

### Fixed (workspace audit 2026-10-02)

- Refreshed the standalone lockfile from the tested parent dependency versions and verified isolated `cargo metadata --locked --offline`, so a standalone clone retains the same reproducible dependency graph.
- Daemon pushes now run repository/global pre-push hooks on normal, mirror, HTTPS fallback and maintenance routes (audit A6, 2026-10-02). Approved large-blob maintenance uses the narrow `DRACON_ALLOW_REWRITE=1` exception while retaining secret scans and chained operator hooks. Real local-remote regressions verify refusing and accepting hooks.
- Removed `MemoryDenyWriteExecute` from `dracon-sync.service`: honoring pre-push hooks means hook children (e.g. node/V8, which needs `PROT_EXEC` at isolate init) inherit the unit's seccomp filter, and MDWE killed them with SIGTRAP — fleet-wide push-stuck across `dracon-platform` + 8 nested games on first deploy (2026-10-02). MDWE and honored JIT-based hooks are mutually exclusive; the flag is dropped with rationale in the unit file.
- Late filter-only branch now pushes pre-existing ahead before returning (deathrun 2026-10-02): when the staged diff came back empty after `git add`, `stage_commit_and_push` returned `NothingToDo` without ever reaching `handle_ahead_push`, so ahead>0 sat unpushed indefinitely with zero attempts while every cycle (and `sync-now`) reported no sync changes. Mirrors the early filter-only site fix (junk-runner 2026-07-26); the branch keeps its `NothingToDo` outcome contract and only genuine push failures escalate to `PushFailed`.

### Added

- Unreleased `storage capture` connects enabled placement rules to bounded private
  exact-version source retention. Required recovery copies need distinct global
  security grants. Descriptor-based Unix containment refuses source links,
  nested repositories and special files; existing ignores/exclusions, ownership
  opt-out, tracked content and unapproved filters block capture. Retries reuse
  the same version, while changed bytes create another retained job. Local CLI
  and actual-Warden encryption/copy/decryption fixtures cover the pipeline.
  Unreleased `storage capture-update` retains a new version of an already
  enrolled path under its recorded contract from verified committed metadata,
  even if current rules or sizes changed; unhydrated pointer bytes and missing
  storage filters are refused. Automatic routing/enrollment, provider drills
  and release remain unfinished.

- Unreleased `storage advance-job` prepares an already captured exact version
  through Warden or an explicit non-sensitive grant, verifies all required copies
  and stops at ReadyToStage without changing current edits or Git. S3 writes need
  a fresh endpoint-bound capability check: competing creates, conflicting-write
  refusal and complete readback. `storage probe-backend` exposes the check and
  retains one random 64-byte control object. Selected payload EOF/digest checks
  precede publication. Local and signed HTTPS CLI fixtures verify retries and
  refusal of unsafe providers. Automatic capture/routing, provider durability
  certification, pilots and release remain unfinished.

- Unreleased explicit S3 recovery/hydration resolves named credentials from a
  bounded private operator vault, rejects links/unsafe permissions and Git-
  tracked or unignored credential files, and requires an operator signing region.
  Recovery runs on a blocking worker; a cold-clone HTTPS CLI fixture verifies
  actual signed fetch, exact bytes and unchanged index/working pointer. Automatic
  upload/routing and independent-provider certification remain unfinished.

- Unreleased signed S3 HTTP adapter sends conditional payload-signed requests,
  verifies complete response streams, disables redirects/proxy inheritance and
  decompression, and redacts provider errors. Published AWS signing vectors and
  isolated HTTP fixtures cover headers, session credentials, readback and total
  deadlines. Provider capability approval and automatic daemon activation
  remain unfinished.

- Unreleased S3 protocol driver captures bounded private spools, requires atomic
  create-only transport writes and independently verifies complete readback for
  both new and existing objects. Corrupt objects, failed transfers and oversized
  streams cannot produce successful receipts. The signed HTTP adapter now
  supports explicit recovery; automatic fleet upload/routing remains unfinished.

- Unreleased Linux `storage hydrate` publishes a verified asset only for the
  checked-out commit and matching configured guard/index metadata. Private
  pointer backups, create-only publication and process-backed leases preserve
  concurrent files and support interrupted publication. `--resume-local` uses
  matching retained output without a new backend fetch/decryption. Index bytes
  and Git history remain unchanged; local edits and corrupt/ambiguous state are
  refused. Automatic enrollment, S3 and production routing remain unfinished.

- Storage guards now detect staged/HEAD `filter=dracon-storage` declarations
  even without local filter settings, protecting cold clones and staged
  attribute deletion. Inherited filter settings also require a local binding.
  Bounded declaration checks do not run filters or change index/worktree bytes.

- Unreleased `storage restore-asset` verifies an exact committed reference and
  approved manifest, reads an explicitly authorized local copy and recovers
  verified/decrypted bytes into a private cache. It preserves previous versions
  and refuses corrupt output or capacity overflow without replacing checkout
  files. Encrypted recovery requires authorized Warden keys. S3 and automatic
  working-file hydration remain unfinished. Shared snapshot publication now
  uses create-only linking to preserve a concurrently created destination.

- Unreleased `storage import-manifest` rebuilds a private protected-metadata
  cache from an explicitly selected Git commit and authorized Warden keys.
  Imported ciphertext versions coexist with original preparations; canonical
  decoding, identity checks, bounded I/O and resumable approval fail closed.
  This does not hydrate assets, grant backend access or install filters/hooks.
  Warden adapter cancellation/timeout now terminates its owned Unix process
  group, including descendants holding pipes. The existing locked `tempfile`
  dependency is also used at runtime for anonymous private import spools.

- Unreleased storage commit guard binding and configured-index verification.
  Configured daemon commits validate the immutable staged tree under an owned
  Git index lock, including bootstrap commits, instead of relying on hooks that
  libgit2 bypasses. Binding setup does not install filters or transfer data.
  Attribute queries have explicit input/output/path/value budgets and an I/O
  deadline; failed queries terminate their owned Unix process group. Strict
  response parsing refuses duplicate, unknown or extra records.

- Optional storage policy and read-only `storage plan`, `storage validate`, and
  redacted `storage status` previews for generic repositories. External placement
  remains disabled by default; these commands do not upload or change Git data.
- Shared preservation infrastructure: strict standard LFS pointers, durable
  private job records and resumable snapshots, bounded Warden preparation,
  immutable verified local copies, repository/security-bound adapter grants,
  and a bounded private restore-manifest codec with sticky enrollment tombstones
  and crash-resumable Warden metadata preparation. A repository-bound library
  transaction atomically stages matched pointers and protected metadata while
  preserving unrelated staged edits and reconciling interrupted publication.
  Production configuration resolution, working-file/filter integration, S3,
  packaged restoration and daemon transfers remain gated;
  this infrastructure is not automatic bucket migration.
- Explicit networkless `storage filter-clean` driver checks a repo/path-bound
  prepared job, exact current source bytes and the matching protected metadata
  in Git's actual index. It emits only the canonical pointer, refuses changed
  or unprepared content, and performs no upload, encryption or filter setup.
- Repository-wide clean selection resolves the exact indexed manifest and path
  to a verified local preparation without per-version command arguments.
  `storage verify-index` checks references and staged required-driver attributes
  independently of Git's unchanged-file stat cache. Production hook/setup and
  daemon invocation remain pending.
- Private runtime isolation for journal/local-store writes, including refusal
  of tracked paths, project roots, unmarked nonempty directories and tampered
  protection. Operator files and existing project ignore rules are preserved.

### Fixed

- Repository size legends and push-guard guidance distinguish the per-push
  capacity concern from total `.git` disk usage.

## [0.113.92] - 2026-10-01

### Fixed

- Correct classification cooldown scheduling: failed classifiers wait until
  their retry deadline, then resume. The reversed comparison caused rapid
  retry storms during backoff and indefinite stalls after expiry.
- Resolve TOUCHED authors through Git mailmaps (`%aN`) so confirmed aliases
  display their canonical identity without changing commit hashes or times.
- Release tooling now records the verified package lockfile in the nested
  standalone repository; workspace Cargo commands had left that lock stale.

## [0.113.91] - 2026-09-28

### Fixed

- **The committer was resource-starved by its own push-path pack-size
  guard, not by any repo being slow** (operator report 2026-09-28: "if you
  look at the commiter then its stuck"; `doomtap` dirty 14 h,
  `dracon-strategy` dirty 2 h). The proactive oversized-pack guard
  (`github_pack_too_large`, called from the push path on every push
  attempt) skips its cheap whole-`.git` fast path for any repo at or above
  the 2 GiB limit *by construction*, and `github_push_basis_bytes` then
  re-derived the object set per attempt. Two defects made that object set
  enormous:
  - **A duplicate-URL github remote poisoned the verdict.** The daemon
    configures a named `github` mirror alongside an `origin` pointing at the
    same repository (the fleet's SSH-mirror pattern), and the old code took
    the **max** across one scenario per remote name. A missing tracking ref
    on either is a FRESH-remote placeholder meaning "the whole branch
    ships", so one remote whose local ref happened to be absent forced a
    whole-history measurement even when its duplicate-URL sibling was valid
    and converged. Measured on the fleet: `darklord` 5.66 GiB and
    `endless-td` 4.62 GiB of objects measured to decide whether to push
    **0 bytes**. Scenarios are now deduped by canonical repository URL
    (`same_repository_url`'s `canonical_repository_url`), and within a
    duplicate-URL group the informed exclusion set wins over the
    fresh-remote placeholder — sound rather than merely cheaper, because
    two remotes with the same URL address the same remote, so an absent
    tracking ref on one is a gap in local bookkeeping, not a fact about the
    remote.
  - **A converged repo re-measured on every commit.** The verdict cache key
    contains the branch tip, so each new commit is a guaranteed miss, and
    the guard answered "nothing to push" by deriving the full object set. A
    converged repo is now recognised from the ref files alone (every github
    remote's tracking tip equals the branch tip) and short-circuits to
    `(false, 0)` with no `.git` walk, no `rev-list`, no `cat-file` and no
    `pack-objects`. The verdict is cached like any other, so cache
    population is unchanged.

  The cost of the old path, all measured on the fleet: two `git
  pack-objects --stdout` children running concurrently at 155% and 44% CPU
  and 1.14 GB / 184 MB RSS; the daemon's cgroup throttled in **441 of 451
  CPU periods (97.8%)** with 106 CPU-seconds of demand refused per 45 s
  wall, and pinned at `MemoryHigh`; classifications that take **1.19 s**
  (`ai-auto-writer`) and **4.97 s** (`monster-minecraft`) by hand timing out
  *inside* the daemon at 33 s and 36 s. Repos that lost the scheduler
  lottery sat dirty for hours.

  After the change, **0 repos** are forced into the multi-GiB
  `pack-objects` probe (was 2), and the daemon holds ~87% of one core with
  **0% throttled periods** and 0 CPU-seconds of refused demand.

  Two proposals from the original analysis were **deliberately not
  implemented**, and the reasons are part of the record:
  - *A TTL on the verdict cache* — unnecessary. The key already encodes
    every input that can change the verdict (limit, branch tip, remote
    names, tracking tips), so a TTL could only add staleness.
  - *Bounding the compressed "second chance" probe* — rejected as
    verdict-risking. The probe exists because github receives a
    **compressed** pack, so a large uncompressed delta can still fit; any
    cutoff that skips it flips the verdict from "fits" to "too big" for a
    repo that genuinely would have fit. The whole-history case that made it
    pathological is removed by the dedupe above, so the bound is not needed
    to get the win.

  **Behaviour change, stated explicitly:** the basis reported for a
  **converged** repo is now `0` (what a push actually ships) where the
  `.git` fast path previously reported the whole `.git` as a proxy. The
  delta path already returned `0` for the same case, so this makes the two
  paths agree. `small_repo_is_not_too_big_for_github` was updated to assert
  the invariant it protects (a small repo's basis stays far under the 2 GiB
  limit, so github is never skipped) rather than the incidental `size > 0`.
  **Tests:** 1735 workspace tests pass (was 1729); 6 new, all in
  `git::github_pack_tests` — duplicate-URL remote does not force
  whole-branch, distinct github repos still take the max, converged
  short-circuits a whole `.git` over the limit, the converged verdict is
  cached, no-github-remote is not converged, and a single behind remote is
  not converged. `cargo clippy --workspace --locked -- -D warnings` and
  `cargo deny check` clean.

## [0.113.90] - 2026-09-28

### Fixed

- **`dracon-sync repos` could no longer complete at all** (operator
  report, 2026-09-28: "taking forever, in fact doesn't now"). Measured
  **three consecutive runs over the 10-minute mark**, and the process
  tree showed why: the report was blocked on `git status --porcelain
  -z` in warden-hardened repos, waiting on a `dracon-warden
  filter-process` child that deadlocks in a futex within milliseconds
  (0–2 ticks of CPU, `futex_do_wait`, 18 threads). A plain `git status`
  in `doomtap` took **>40 s and timed out**; the same command with the
  filter bypassed took **0.041 s**. Walking 34 repos that way is the
  10-minute hang.
  - The report's dirty classifier is now BOUNDED (8 s, both porcelain
    passes together) and spawned cancellable, so an abandoned call
    cannot leave `git` and its warden children running to compete with
    the retry. On timeout it degrades to the pre-v0.113.13 defensive
    answer (treat everything as committable), which is the same posture
    the non-zero-exit branch already takes.
  - 8 s is a 9x margin on the honest cost: a healthy `git status` on
    the worst repo in this fleet measures 0.885 s, and 0.018 s on a game
    submodule. The classifier only refines the 🚫 excluded-count
    display; authoritative dirty counts come from the libgit2 status
    pass, so degrading it costs display precision, never correctness.
  - The comment claiming this path is "fast: no clean-filter pass" was
    **wrong** and is corrected at the call site: `git status` does run
    the clean filter whenever the stat cache cannot prove a file
    unchanged, which on an actively-edited warden repo is most of them.
  - Net: `repos` went from >600 s (never finishing) to ~80 s on the
    same fleet state. The residual is the warden deadlock itself.

## [0.113.89] - 2026-09-27

### Fixed

Two independent bounds made the fleet's biggest repo permanently
unsyncable, found live on 2026-09-27 while `dracon-platform` sat at
`↑23` / `🟣 PENDING` / 29 commits absent from **every** forge.

- **The filter-aware diff cap was a SIZE bound dressed as a hang
  bound.** `git diff HEAD --name-only` must run the CLEAN filter over
  every changed file, so on a warden-managed repo each `filter=dracon`
  file costs one `age` decryption subprocess. The cap was a flat 30s.
  Measured the same day:

  | repo | modified | age-filtered | filter-aware diff |
  |---|---|---|---|
  | monster-minecraft | 3 | 0 | 6.6s |
  | pi-plugins | 2 | 0 | 8.6s |
  | ai-auto-video | 7 | 0 | 14.3s |
  | **dracon-platform** | **65** | **25** | **67.7s** (91.7s under load) |

  A 2.3x overrun meant dracon-platform failed classification EVERY
  cycle (`git diff HEAD timed out`, `dirty classification timed out
  after 30s`), was therefore never dispatched, and its commits never
  left. The budget is now `30s + 3s per modified file`, clamped at
  180s (2x the worst measurement), and is the single place the bound is
  computed. Repos with a handful of changed files keep the exact 30s
  they had before.
- **The pending watchdog is derived from that budget (3x) instead of
  being a separate constant**, so the two cannot drift apart again. A
  small repo still loses a wedged job after exactly 90s; the
  monorepo gets 540s — headroom without a global bump, which would
  have pushed the watchdog past the 600s dispatch-starvation paging
  threshold. `CLASSIFICATION_RESULT_MAX_AGE_SECS` deliberately does
  NOT scale: its timestamp is stamped at job COMPLETION, so it
  measures post-completion staleness, not job duration.
- **No global cap on in-flight work (concurrency stampede).** Both
  pipelines were bounded only per repo, so on a fully dirty fleet the
  daemon opened ~34 libgit2 index walks and N filter-aware diffs
  simultaneously, every pulse. Each is individually trivial — measured
  by hand, `git status` on dracon-platform took 0.885s and on one game
  submodule 0.018s — but they starve each other. The signature was
  unmistakable: the ENTIRE dracon-platform family (11 submodules plus
  the monorepo) logged `status inspection wedged over 60s` at the
  *same second*, which is a stampede, not 11 independent hangs. Now
  capped at 4 status tasks and 2 classification jobs in flight. These
  are bounds on work in flight, NOT timeouts: raising the 60s status
  timeout instead would only make the daemon wait longer for tasks
  that never get CPU, and would delay the sweep that frees genuinely
  wedged slots.

Net effect: `dracon-platform` went from 29 commits unpushed across all
three forges to `0/0`, and the fleet from 10 PENDING rows to 1.

## [0.113.88] - 2026-09-27

### Fixed

- **`dracon-sync pause` now records WHO paused** (live incident: two
  unexplained freezes in one evening). On 2026-09-27 the fleet froze at
  15:14:59 and again at 20:10:47. Both markers read
  `paused at <epoch>` and nothing else, and neither could be attributed:
  no surviving process, no `maintenance` line in the journal, nothing in
  interactive shell history — a `pause` issued from an agent's bash tool
  appears in none of those three. The marker is the only artifact that
  outlives the investigation, so that is where the answer now lives:

  ```
  paused at 1790536247
  paused by bash (pid 612276): bash -lc dracon-sync pause · tty pts/7 · cwd /home/dracon/Dev
  ```

  The caller is the **parent** process (comm + argv), not the
  short-lived `pause` process itself, plus the controlling tty and cwd.
  `FreezeState::provenance` carries it and the `repos` freeze notice
  names it: `⏸️ DAEMON FROZEN 4m (paused by bash (pid 612276): … · tty
  pts/7)`. Line 1 stays byte-compatible (`paused at <epoch>`) and the
  provenance is purely additive, so every existing reader (daemon TTL
  check, freeze watchdog, humans) is unaffected. Provenance is
  best-effort: no procfs, no tty, or an unparseable marker all degrade
  to "omitted" rather than failing the pause, and the read is bounded to
  300 chars so a hostile/oversized marker cannot become a memory
  pressure input to the report.

## [0.113.87] - 2026-09-27

### Fixed

- **Load-dependent flake in the classification-cancellation test**:
  `classification_cancellation_terminates_git_process_group` polled
  `.git/filter-pid` with `exists()`, but the fixture is
  `sh -c 'echo $$ > .git/filter-pid; ...'` — the redirection CREATES
  the file before `echo` writes the pid. On a loaded host the test read
  a 0-byte file and died with `ParseIntError { kind: Empty }`
  (reproduced 1-in-3 on the 2026-09-27 workspace run under daemon
  load, never on an idle host). Readiness is now "present AND
  parseable"; 6/6 consecutive runs green on the same loaded host.
- **A frozen daemon now says so on the rows you are looking at**
  (live incident, 2026-09-27 15:14–15:46): a `dracon-sync pause` that was
  never resumed froze 8 repos at `🟣 PENDING` / `🟡 waiting` for 32
  minutes. The freeze banner (v0.113.32) did print — on **line 2 of a
  59-line report**, above a 20-line legend and a 34-row table, i.e.
  exactly where a scrolled-to-the-bottom operator is not looking. The
  finding was "why is nothing pushing", answered by reading the journal,
  and the marker carried no age so even the banner could not say how
  long the fleet had been down. Three changes:
  - `RepoReportRow::frozen_secs` + `policy::freeze_state()` (with the
    marker's age, same stale-marker auto-clear side effect as before;
    `freeze_reason()` is now a wrapper, so no call site changed).
  - ACTIVITY renders `⏸️ frozen Nm` instead of `🟡 waiting Nm` on PENDING
    rows while frozen — the queue is not slow, the dispatcher is off.
    The number stays the row's own wait age, and the wording is never
    wider than what it replaces, so the column budget is unchanged.
  - The freeze notice now prints **under the table too**, with the age
    and the watchdog's remaining window (`watchdog clears in 18m`), and
    the top banner uses the same text so the two cannot disagree. Only
    prints while frozen — the normal report is byte-identical.
  - The legend documents the new `⏸️ frozen` form (it is the column key).
- **`dracon-freeze-watchdog` 10-minute warning now notifies** (operator
  script, not the daemon): the `notify-send` call was wired only to the
  auto-clear branch, so the operator was notified when the problem was
  already being fixed and never notified when a notification could still
  help. `AGENTS.md` already claimed this branch notifies. Verified
  live-path: an 11m marker warns and keeps the marker, a 9m marker is
  silent, a 31m marker auto-clears.

Context for the incident above: the freeze itself was a *forgotten
pause*, not a daemon fault — the watchdog auto-cleared it at 30m
(15:46:44) and the daemon flushed all 8 repos within ~2 minutes. One
repo's github push had also been skipped by the 2 GiB pack guard on an
earlier pass because the compressed-pack measurement failed and the
guard fell back to the conservative uncompressed figure (6.81 GiB); the
retry measured the compressed pack (text/JSON, well under 2 GiB) and
pushed successfully. No repo was actually too large for github.

## [0.113.86] - 2026-09-27

### Fixed

- **`repos` SIZE column read `?` for every repo since v0.113.55**: the
  2026-09-01 "fast default report" deferred the whole cold-path size
  compute, not just the expensive part, so the non-deep branch returned
  no size — and because that path also never wrote a cache entry,
  `repos-size-cache.json` stayed `{}` on the live fleet, meaning no
  later run (and no `repos --deep` within the hour) could recover it.
  Observed live 2026-09-27: all 34 rows rendered `?`. Only the
  genuinely expensive halves are now deferred:

  | probe | cost | status |
  |---|---|---|
  | `git count-objects -v` (own `.git`) | ~30ms/repo (1.3s over the live 40-repo fleet, 16-way on the blocking pool) | **measured again** |
  | `du -sb` over `<gitdir>/modules` | 1.2s for dracon-platform alone | deferred |
  | `github_pack_too_large` (`pack-objects`) | multi-GiB | deferred |
  | `probe_history` (`rev-list --objects` + `cat-file --batch-check`) | seconds on multi-GiB repos | deferred |

  Measured cost of the restoration on the live fleet: `repos` 3.6s →
  4.2s wall for 34 repos (the v0.113.55 regression it fixes was
  36-50s). Last-known pack/history probe values are still served from
  the cache, so an oversized pack or broken history keeps its warning.
- **A superproject's deferred submodule size is now marked, not
  dropped**: `RepoReportRow::git_modules_bytes` is `Option<u64>` and
  `None` means "this repo HAS module gitdirs, size unmeasured", which
  the SIZE cell renders as `own+?` (`12G+?`) instead of rendering as
  if the repo had no submodules at all. `Some(0)` still means
  "measured: none". A previous `--deep` measurement is reused when
  present. The marker uses the compact own-size form so it fits the
  existing 9-content-cell SIZE budget — the 165-column rich-tier floor
  is unchanged. JSON reports `null` for the same distinction.

## [0.113.85] - 2026-09-20

### Fixed

- **Silent-hold starvation: a repo could sit dirty-but-undispatched with zero journal trace until the 600s Starved page**: observed live 2026-09-20 — freeport dirty 34 min, one `Dispatch Starved ... hold: classification-pending` page, zero failure/watchdog lines. Three gaps closed: (1) the status pipeline had NO wedge bound (max-1-in-flight + ready-only collect, so one hung `git status` pinned its repo in `status-pending` forever) — new 60s `STATUS_TASK_TIMEOUT_SECS` sweep aborts the wedged task and frees the slot (`abort_wedged_status_inspection`; abort-side cleanup, the orphaned cancelled join resolves repo-less and inserts nothing); (2) the classification 90s watchdog dropped the reservation but never killed the task — it now aborts the wedged `git diff` too, so re-probes stop piling hung tasks; (3) every silent hold now warns past 60s (throttled to one line per repo per 5 min): `status-pending`, `classification-{pending,cooldown,missing}`, and `reserve-race` (a leaked in-flight owner fails that gate forever on a debug line). The previously log-free empty-classification-on-dirty drop also warns (throttled; a racing worktree re-arms every ~500ms). Fail-before: the production alerts log (600s+ classification-pending hold, no preceding failure or watchdog line) plus the pre-fix code shape (no status timeout existed anywhere in the file). Also fixed two clippy-drift lints (`summary.append`, report.rs doc list) so gates stay green on the current toolchain.

## [0.113.84] - 2026-09-20

### Fixed

- **Single summary tray item replaces per-repo desktop pages**: the daemon sweep's 7 Critical-class sites (Push Stuck, backing-off, Stuck Ahead/Behind, Mirror Degraded, Blocked, Unowned) now record log-only and feed one per-cycle issue set, synced once via `sync_summary_notification` — at most ONE daemon notification exists, updated in place by freedesktop replaces_id (persisted id+render, restart-safe), silent when unchanged, replaced with an auto-dismissing all-clear on resolve. Declared forge incidents are named first in the body. Fail-before: the 2026-09-20 DNS window stacked dozens of sticky per-repo items with no retraction mechanism.

## [0.113.83] - 2026-09-20

### Fixed

- **DNS outage latched repos into manual repair + tray storm**: during the 02:20–02:28 dead-DNS window every repo x every remote failed with `Could not resolve hostname ...: Temporary failure in name resolution`, which was not transient-class — so it burned the 5-fail stuck budget on two repos (Exhausted → auto-push latched paused until manual `repair stuck-unstuck` for a self-healed cause) and paged per-repo/per-remote through the window. New `is_transient_network_outage` predicate (DNS-resolution strings; bare client timeouts still count) wired into all four transient sites: no budget burn (`record_push_attempt_error`), distinct DNS cause string, incident corroboration + shield. Fail-before: the production stuck ledger (consecutive=5, last_error 02:33, all DNS).
- **Mirror Degraded paged through declared incidents**: the one alert site without the v0.113.73 coalescing guard — during a fleet outage it is the spam storm. Now coalesced like the stuck-retry/exhausted sites (alerts-log record still lands; only the desktop page is held).
- **Stuck Ahead re-paged Exhausted-paused repos**: the Push Stuck page (with repair command) already stands; re-paging every 30 min for a pause the daemon imposed is noise. Skipped while `consecutive >= push_max_retries` (throttle slot unburned, so unpausing pages promptly); under-budget retries keep the early warning.
- **`repair stuck-unstuck` rejected bare repo names**: the ledger is keyed by full path but the daemon's own message suggests the name form. Now resolves unique file_name matches (ambiguity lists candidates; unknown input preserves the old message).

## [0.113.82] - 2026-09-20

### Fixed

- **Seen-ledger write-skip defeated by `HashMap` ordering (0.113.81 follow-up)**: `save_seen_ledger`'s compare-before-write never matched because each pass loads a fresh `HashMap` with a new random iteration order — identical logical content serialized to different bytes every time. Production proof: per-minute `.dracon` commits whose ledgers diffed with zero entry changes. `SeenLedger` is now a `BTreeMap` (deterministic key order); new `save_stable_across_reload_round_trip` test locks the byte-stability invariant.

## [0.113.81] - 2026-09-20

### Fixed

- **Machine-state churn starving user commits — seen-ledger quantum**: `update_seen_ledger` stamped fresh `last_seen_secs` every discovery pass, so the ledger file changed every ~25s and the hosting repo (`.dracon`) burned a full status/classify/commit/push cycle per tick (~142 commits/hr), eating scheduler slots fleet-wide (ai-auto-writer canary: 83s dirty-to-commit for one small file). Steady-state heartbeats are now quantized to 600s (`SEEN_LAST_SEEN_QUANTUM_SECS`); vanish stamping AND clearing still land on the very first pass observed (signal, never delayed); `save_seen_ledger` compares before writing and skips identical content (returns whether it wrote). Vanish detection (day-scale TTLs, human response) cannot tell a 10-minute-quantized heartbeat from a live one.
## [0.113.80] - 2026-09-19

### Fixed

- **Notification spam — same-entry persistence gate**: the
  pile-up alert fired on mtime age alone, so a healthy repo
  with a rotating queue paged at threshold-edge (observed live:
  dracon-platform, 1 entry, 632s vs 600s threshold, absorbed
  minutes later). The alert now pages only when the SAME entry
  (path + mtime) persists as oldest past the threshold — rotation
  means progress and resets silently. The message names the
  stalled path. Regressions: `test_stale_entry_persisted_matrix`
  plus oldest-identity asserts on the three age tests.

## [0.113.79] - 2026-09-19

### Fixed

- **Notification spam — throttle survives restarts**: cooldowns
  and streaks were purely in-memory, so every restart re-armed
  ALL alerts — each deploy produced a full re-page storm. State
  now persists to `dracon-sync-notify-state.json` (atomic write
  once per cycle, expired entries dropped on load, corrupt files
  fail open). Regression:
  `test_notify_state_round_trip_and_expiry`.
- **Notification spam — transient statistical pages**: the
  dispatch-starved notice is informational, but it popped as a
  sticky Critical desktop notification that sat in the center
  until manually cleared (old resolved pages looked like fresh
  spam). It now uses Normal urgency with 15s expiry; genuine
  action-required conflicts keep Critical. (`Changes Piling Up`
  / `Pile Growing` never pop up — ledger + journal only.)

## [0.113.78] - 2026-09-19

### Fixed

- **Notification spam — starvation boot grace**: after a restart
  the fleet queues behind the re-inspection storm while
  `last_dispatch` starts empty, so ANY repo dirty-through-restart
  paged "Dispatch Starved" at the 10-min mark even while the
  scheduler worked normally (observed live: two repos, identical
  681s ages, 11 min after boot). No starvation page inside the
  first 15 min of uptime. Regression:
  `test_dispatch_starved_boot_grace`.
- **Notification spam — starvation throttle**: the starvation
  page joins the escalating throttle (30m → 1h → … → 8h cap)
  with streak reset on clear, like the pile-up and pile-rate
  alerts (was a flat 30 min forever).

## [0.113.77] - 2026-09-19

### Fixed

- **Notification spam — never-committed nested repos**: `convos/`
  inside `.dracon` and the audit dir inside `pi-plugins` are
  separately-watched standalone repos the parent worker correctly
  never stages — but the "Changes Piling Up" age computation
  counted them via the dir-mtime fallback and paged a 70h/18h
  pile-up every 30 min forever. Directory entries that contain
  `.git` with no parent history are now excluded from aging, and
  the alert reports the truthful committable count (was
  `entries.len()`). Regression:
  `test_oldest_dirty_change_secs_core_skips_never_committed_nested_repo`
  (fail-before verified).
- **Notification spam — escalating throttle**: repeat "Changes
  Piling Up" / "Pile Growing" alerts backed off 30m → 1h → 2h
  → 4h → 8h cap per repo instead of every 30 min forever; a
  cleared condition resets the streak so the next incident pages
  promptly. Regressions: `test_escalating_cooldown_matrix`,
  `test_notify_throttled_escalating_streak_and_reset`.
- **Firehose TOCTOU on the main stage path**: the generator
  deleted a `_generating.partial.md` between classification and
  `git add`, and one missing pathspec failed the whole batch
  (exit 128). The bootstrap path already pruned vanished paths;
  the main path now does too (`retain_existing_stage_paths`).
  Regression: `test_retain_existing_stage_paths_drops_vanished`.

## [0.113.76] - 2026-09-19

### Fixed

- **Stale classification-result pin**: a kept non-empty result could
  describe a worktree that no longer exists, and the spawn gate
  (which requires no result) then suppressed all future probes — the
  repo filter-clean-skipped real dirt forever with zero further
  output. Observed live: capture-anime-girls sat dirty 36 min on an
  815-entry snapshot whose files were already gone (only
  `tests/phase73.test.ts` remained, genuinely committable). Results
  now carry their collect instant; a dirty repo's result past the
  120s max age is dropped and re-probed (`classification_stale_refresh`
  line + 500ms cooldown). Regressions:
  `test_classification_result_expired_matrix`,
  `test_stale_result_refresh_only_when_dirty_and_expired`.

## [0.113.75] - 2026-09-18

### Fixed

- Clippy-clean under the current toolchain (`unnecessary_get_then_check`
  in three test assertions: `get().is_none()` → `!contains_key()`).
  No behavior change.

## [0.113.74] - 2026-09-18

### Added

- **Firehose fairness (full-program P1-5)**: three mechanisms so a
  giant repo can't delay others' pickup and its own pile pages with
  rates. (1) **Pipelined status inspection**: the serial scan loop
  used to `await` every repo's `get_status()` inline — one giant
  repo's 5–22s status (measured live over 11.5k samples: ai-auto-
  writer up to 17.7s, dracon-platform up to 22.4s, p99 824ms)
  head-of-line-blocked every repo behind it. Status now runs as one
  task per repo with ready-only collection at the repo boundary; a
  repo with no ready result records a `status-pending` hold while
  the scan proceeds, and results older than 30s are dropped as
  stale and re-probed. (2) **Classification scaling guard**: the
  re-probe cooldown after a failed classification scales 1s, 2s,
  4s, … capped at 5 min (was flat 1s, respawning a fresh 30s job
  every ~31s forever on repos whose diff always times out); any
  success resets the streak. (3) **Rate-aware pile alert**: per-repo
  untracked arrival-vs-drain windows; a pile ≥500 files still growing
  net-positive over ≥60s pages `Pile Growing` with both per-minute
  rates (throttled 30 min per repo; draining piles stay silent).
  Regressions: `test_status_pipeline_collects_ready_while_slow_pending`,
  `test_status_pipeline_result_carries_spawn_instant`,
  `test_classification_backoff_secs_matrix`, `test_pile_alert_due_matrix`,
  `test_pile_watch_sample_accumulates_arrival_and_drain`.

## [0.113.73] - 2026-09-18

### Added

- **Forge-degraded mode (full-program P1-4)**: cross-repo per-forge
  outage signal with stretched backoffs + coalesced alerts, in new
  `src/forge.rs` (persisted `dracon-sync-forge-health.json` so the
  signal survives restarts — the in-memory per-remote pause counters
  do not, and every restart re-hammered a sick forge 3 times before
  the pause re-armed). When ≥2 repos report transient-class errors
  (Gitaly/5xx/timeouts) for one host within 10 min, an incident
  declares (🔥 alert once): sick-remote re-probes stretch 15 min →
  60 min, fully incident-covered failures record visibility-only
  instead of burning the stuck budget (🛡️, no per-repo webhook),
  and per-repo Stuck-Retry/Exhausted alerts coalesce into the
  incident alert until the window goes quiet (✅ recovery alert,
  polled once per scan). Single-repo transient still burns (one
  sick repo is indistinguishable from one stuck repo); real
  (non-transient) failures burn regardless of incidents.
  Fail-before/pass-after: `test_forge_incident_declares_and_shields`
  drives two repos against an in-process HTTP-503 fake forge — A
  burns once pre-incident (PushFailed), B's corroborating failure
  declares + shields (PushPaused, budget frozen), A's next failure
  stays shielded, recovery clears on window expiry. Also fixed the
  matcher gap the e2e exposed: git's numeric `returned error:
  500/502/503/504` now classifies transient (previously only
  spelled-out phrases matched, so an empty-body 5xx read as
  transport/auth).

## [0.113.72] - 2026-09-18

### Fixed

- **Degraded success no longer wipes per-remote pause memory**: when
  a push converged the healthy legs while a sick remote was
  pause-skipped, `push_background` returned plain success —
  `record_push_success` cleared the ledger and dropped the activity
  entry, wiping the sick remote's pause counters. Observed live: the
  pause line printed, the mirror no-op success unstuck the repo, and
  5s later the sick forge was re-attempted (consecutive reset to 1)
  — the per-remote pause was defeated by the amnesia. `PushReport::
  Attempted` now carries `degraded` (a configured remote was
  pause-skipped); `ok+degraded` maps to `PushPaused` with NO ledger
  touch either way (no success-clear, no failure burn), retaining the
  activity entry and its frozen pause counters. The mirror still
  converges; the sick remote re-probes only via the 15-min per-remote
  gate. Pinned by `test_degraded_success_reports_paused_not_synced`
  (fails on v0.113.71 with `Synced`, passes here with `PushPaused` +
  frozen counters + mirror convergence + empty ledger).

## [0.113.71] - 2026-09-18

### Fixed

- **Retry stamp written at dispatch, not at log time**: the Retry arm
  stamped `last_retry_at` the moment it logged "retrying push", but
  the cycle can still skip dispatch afterwards (classification-
  pending, quiet, cooldowns) — silently swallowing the retry while
  the ledger claimed an attempt happened (observed live: stamp
  advanced, no worker ran, consecutive frozen; with the commit-only
  throttle the swallowed retry then waits out another full 300s
  window doing nothing). The arm now sets a `stamp_retry` flag and
  the spawn site writes the stamp only when a worker actually
  dispatches; an unstamped retry stays `Retry` and dispatches as soon
  as the gate clears. The stamp's original anti-spin purpose is
  preserved (a dispatched retry stamps exactly once per window).

## [0.113.70] - 2026-09-18

### Fixed

- **Commit-only steady-state throttle**: a commit-only repo with a
  clean worktree now skips dispatch (keeps its activity entry, no
  worker spawned). Without this, a stuck-ahead repo dispatched a
  full worker ~every 3s (312 workers in 16 min observed live) — pure
  churn versus the old `continue`'s zero cost. Fresh dirt flips
  `is_clean` (tracked, staged, AND untracked all count) so commits
  still flow on the normal ~3s quiet path; Retry cycles clear
  commit-only before the gate so the 300s push re-probe is
  unaffected. Pinned by `test_commit_only_idle_skip_matrix`.
  Known trade-off: a repo that is BOTH stuck AND continuously
  filter-noise-dirty still dispatches ~every 3s (PushPaused carries
  no cooldown so real commits are never delayed); bounded ~50ms
  local classification per dispatch, ends when unstuck.

## [0.113.69] - 2026-09-18

### Fixed

- **Commit-despite-paused-push (full-program P0-1)**: Backoff/Exhausted
  repos no longer freeze local commits. The stuck-decision scan arms
  dispatch the worker with `commit_only=true` instead of `continue`;
  the worker commits but never attempts network I/O and returns the
  new `SyncOutcome::PushPaused`, which the apply phase maps to
  `ApplyOutcome::PushPaused` (no failure count, no stuck-ledger write,
  no stage cooldown, activity retained). The Exhausted desktop
  notification is unchanged. Fail-before: no commit-only path existed
  (compile-level absence); pass-after regressions
  `test_commit_only_commits_but_never_pushes` +
  `test_commit_only_control_pushes_and_fails` +
  `test_apply_outcome_push_paused_retains_without_cooldown`.
- **Per-remote pause scope (full-program P0-2)**: remotes fail
  independently. `RemoteFailInfo` gains `last_attempt_unix` (stamped
  on every real attempt, never on a skip); remotes with 3+ consecutive
  failures are pause-skipped for 15 min then re-probed
  (`mirror_push_paused`, unit-tested), while healthy remotes push
  every cycle. `push_background`/`handle_ahead_push` report
  `PushReport::AllPaused` when nothing was attempted (mapped to
  PushPaused, never PushFailed), so sick mirrors stop vetoing repo
  health and stop burning the repo-level stuck budget. Pure helper
  `paused_remote_names` pinned by
  `test_paused_remote_names_lists_only_gated`.

## [0.113.68] - 2026-09-18

### Fixed

- **Watchdog audit (full-program P0)**: enumerated every scheduler
  structure that can suppress a repo and verified each has a release
  bound (artifact:
  `dracon-sync/audit/suppressing-map-watchdog-2026-09-18.md`). Two
  minor leaks fixed: `quiet_evidence` now pruned to the live activity
  set every cycle (was clean-path-only), expired `max_fail_cooldowns`
  dropped via tested `prune_expired_cooldowns` helper. Record
  correction: no 24h stuck-entry expiry exists — Exhausted persists
  until operator unstick or push success, by design.

## [0.113.67] - 2026-09-18

### Fixed

- **Dispatch-hold observability (full-program P0)**: every silent
  scheduler skip now records `(reason, since)` into a per-cycle
  `dracon-sync-dispatch-holds.json` snapshot (pruned to the live
  activity set), and a dirty repo with no dispatch for >10 min fires a
  `Dispatch Starved` desktop notification naming its hold. The 2026-09-18
  16-min silent window would have paged at minute 10 with the reason
  attached. Steady-but-slow repos (dispatch inside the window) never
  trip — pure `dispatch_starved` + `prune_repo_liveness` helpers with
  boundary tests.
- **Remote-drift detection (full-program P0)**: `repair concerns` now
  warns (`REMOTE-DRIFT`, detection only, no repair/count) when one
  repo's same-host remotes name different forge projects — the doomtap
  `origin → web-games-doomtap` vs `github`/`gitlab → doomtap` stale
  remote would have surfaced on first run. Case-insensitive, never
  warns on unparseable URLs or cross-host mirrors.

## [0.113.66] - 2026-09-18

### Fixed

- **Transient outage: GitLab server-side push timeouts**: extended
  `is_transient_forge_outage` with `push operation timed out` /
  `operation timed out` after `web-games-endless-td` burned its stuck
  budget on `remote: GitLab: Push operation timed out` during the same
  Gitaly degradation. Bare client-side timeouts (`connection timed out`,
  op-timeout kills) deliberately still count so a locally wedged push
  escalates instead of retrying silently forever.

## [0.113.65] - 2026-09-18

### Fixed

- **Skip-reason logging for silent scheduler holds**: the three
  pre-eligibility `continue` sites for dirty repos (classification
  pending/cooldown/missing, filter-clean with a dirty worktree,
  in-flight hold with detached age, reserve race) now emit a one-line
  debug-gated `scheduler: skip repo=... reason=...`. Live 2026-09-18 the
  parent repo showed 157 dirty scans over 16.5 min with zero eligibility
  or spawn output; the holds are legitimate (filter-excluded leftovers,
  owned worker slot) but were indistinguishable from a stall in the
  journal. No behavior change.
- **Classification pending watchdog (90s)**: a classification reservation
  older than 3x the job's 30s internal timeout is dropped with a warning
  and re-probed at the spawn gate. A lost job (panic/cancellation
  surfaces its JoinError without repo identity, so collection cannot
  release that repo's reservation directly) previously suppressed all
  future spawns for its repo until daemon restart. Pure decision helper
  `classification_pending_watchdog_due` with boundary tests; collection
  also releases the watchdog timestamp on success.
- **Transient forge-outage classification**: new `is_transient_forge_outage`
  predicate (Gitaly-unavailable, HTTP 5xx markers, try-again-later +
  Cloudflare 52x codes) with its own `classify_push_failure` cause string,
  replacing the misleading "server-side policy rejection" label for
  infra errors. `record_push_attempt_error` routes outages to a
  visibility-only ledger upsert (refreshes message + 300s backoff anchor)
  WITHOUT incrementing the stuck-push budget, so a GitLab-side incident
  can neither pause auto-push nor demand `stuck-unstuck`. Verified live:
  `web-games-doomtap` pack receipt failed with Gitaly-unavailable while
  identical commits reached github and the `doomtap` GitLab project;
  matching is deliberately narrow — `pre-receive hook declined` stays
  permanent so real rules still escalate to the operator.

## [0.113.64] - 2026-09-18

### Fixed

- **Three-tier scan order with ready-classification priority**: the per-cycle
  scan now orders (0) due repos, (1) repos with a completed classification
  result, (2) unknown repos, (3) established-clean repos. A completed
  classifier can establish an older filesystem quiet anchor than the
  provisional status clock, so inspecting its repo before unknown peers
  avoids charging ready work for serial peer inspection. Stable order is
  preserved within each tier; all eligibility, ownership, and filter gates
  still apply. Regression
  `ready_restart_work_precedes_unknown_inspection_with_fixed_pulse_budget`
  fails at 3.2s against the fixed 3s bound before the fix and passes after.
- **Wedge recovery retains ownership until worker teardown**: sync workers
  are tracked in `sync_workers` and cancelled via `request_worker_cancellation`;
  `in_flight` ownership is released only after the worker join is observed.
  An abort request alone no longer frees the repo for redispatch while the
  old task still runs. Regression
  `wedge_cancellation_waits_for_worker_teardown_before_redispatch` covers
  the abort-request/ownership/join/cleanup ordering.
- **Typed push-cancellation aggregation**: `push_to_all_remotes` preserves
  Tokio JoinError identity through anyhow instead of flattening it into a
  transport-error string; `push_error_is_cancellation` detects real
  cancellation via downcast, `record_push_attempt_error` records only genuine
  failures, and `aggregate_push_results` separates interrupted-only results
  (interrupted, no backoff) from mixed results (real failures still recorded).
  Spoofed error text alone is not treated as cancellation. Regressions
  `push_aggregation_cancellation_does_not_arm_backoff` and
  `push_aggregation_mixed_failure_still_arms_backoff` include fault injection
  for the erased-type producer.
- **Parent-owned mirror pushes**: `push_to_all_remotes` uses `join_all` with
  `catch_unwind` instead of detached `tokio::spawn` tasks, so aborting the
  parent terminates every mirror operation before ownership releases. Panics
  surface as `mirror push panicked` with remote names and ordering preserved.
  Regression `cancelled_mirror_parent_terminates_push_process_group` uses a
  fake git with a `sleep 30` helper and asserts both die after abort.
- **Process-group teardown with stderr-holder ordering**: `GroupKillGuard`
  owns the child process group created by `configure_git_process_group` and
  SIGKILLs it on drop (disarmed after reaping to avoid reused PIDs, ESRCH
  tolerated). `run_child_inner` drains stderr before reaping the leader so a
  helper holding the pipe cannot outlive cancellation; `run_git_captured_output`
  keeps the leader unreaped while draining pipes. Regressions cover leader-exit
  with a live stderr holder and exit-wakeup without the old poll tick.
- **Quarantined repos stay excluded in every form**: discovery suppresses
  submodule-fallback candidates and canonical nested paths that match
  `exclude_repos` before legacy-anchor conversion, so an excluded nested
  submodule cannot resurrect as a phantom `healthy`/`EMPTY` row. Regression
  `discover_git_repos_exclude_repos_suppresses_submodule_fallback_candidate`
  covers the hegemon shape.
- **Serialized forge-existence persistence**: concurrent provisioning results
  serialize read-modify-write via `PERSISTENT_EXISTS_WRITE`, preserving every
  confirmed `(repo, remote)` pair under parallel completion. Regression
  `concurrent_forge_confirmations_preserve_every_pair` uses 16 threads.

## [0.113.63] - 2026-09-17

### Fixed

- **Durable forge-existence cache**: confirmed `(repo, remote)` pairs now
  persist to `$DRACON_SYNC_STATE_DIR/forge-exists-cache.json` (atomic
  tmp+rename) and hydrate once per process. Previously the existence cache
  was session-only, so every daemon restart re-paid one serial `ls-remote`
  SSH round-trip per configured remote per established repo before the scan
  could reach later repos — measured live 2026-09-17 16:43–16:44 as ~2.4–3.5s
  of forge probing per repo (32 repos ≈ 90s) with a 3ms classification result
  stranded until the next pulse. With the durable cache, the isolated
  restart-latency harness (`/tmp/restart_latency.py`, 3 fixtures with 1.5s
  simulated ls-remote, phase A requiring a daemon-made commit+push so the
  cache is genuinely warm) measures first dirty-repo dispatch **6.063s**
  after restart on the pre-fix binary vs **2.108s** (2s quiet + one pulse,
  zero fresh ls-remote) on the patched build. The out-of-band-deletion
  self-heal contract is preserved: `evict_forge_existence` removes the
  durable entry too, so a stale cache still costs exactly one loud push
  failure before re-probe; eviction without a persisted file writes nothing
  (unit-tested both ways).
- **Truthful state cause for stuck pulls**: `classify_state_cause` now maps
  the `STUCK_PULL` flag to `Failed` before the generic `PENDING → Pushing`
  rule, and `repo_is_active` treats `Failed` as inactive. A repo whose pull
  is lock-blocked and whose push was rejected non-fast-forward (hegemon,
  2026-09-17 16:52:24–16:52:37) was displayed as actively "pushing" while its
  pushes were failing; it now reports failed, which is truthful and visible.
  Regression `test_stuck_pull_is_failed_not_actively_pushing` reproduces the
  live inventory shape (6731 ahead / 4391 behind / 1390 staged + 1 modified)
  and fails on 0.113.62's behavior (`Pushing != Failed`), passes after.

### Verification status at release time

Post-fix gates: 1049 unit + 10 integration tests (0 failed), clippy
`--all-targets -D warnings` clean, fmt clean with timestamped attestation.
Restart-latency fail-before/pass-after recorded above. The 15-minute live
observation of 0.113.62 (16:51–17:06 BST) remains valid for that release;
this entry documents restart-latency and reporting fixes shipped in 0.113.63,
not a re-run of the full live acceptance.

## [0.113.62] - 2026-09-17

### Fixed

- **Deadline-first scan order**: the per-cycle scan now inspects repos whose
  quiet window (or 5s continuous-work bound) has already expired FIRST,
  instead of by arbitrary discovery order. Under load the 5-repo cycle body
  overruns the 1s pulse (measured gaps 1.5–1.9s), which previously pushed an
  eligible repo's dispatch past its deadline purely because of its position
  in the scan. Strict fairness-probe timing failures on the prior release
  build (B 3.25s/C 3.11s/C 3.15s) were caused by this arbitrary-position
  delay; with the reordering, four consecutive strict runs pass (B 2.21–2.65s,
  C 2.24–2.65s incl. slow-filter and plain modes). Total cycle cost is
  unchanged — scan position, not inspection cost, was the arbitrary part.
- Clean repositories with ahead/behind work now obtain and retain the
  classification result required by the shared dispatch path. Previously they
  could remain unpushed indefinitely. Dirty and clean divergence retain the
  existing filter, retry and exclusive-worker gates; no unconditional push path
  is introduced. The isolated clean-ahead fixture fails against 0.113.61 and
  passes against the patched binary, including two subsequent content edits.
- Ready classification results are collected at the per-repository scheduling
  boundary as well as pulse start, avoiding a gratuitous extra pulse when a
  classifier finishes during the scan. A deterministic test keeps an unrelated
  classifier pending while making the ready result immediately available.
- **Child-exit wake for every Git operation runner**: `run_child_inner`
  observed child completion with a 100ms `try_wait` poll; exit now wakes the
  runner immediately via `child.wait()` inside the same `tokio::select!`
  (cancel-safe). Fail-before regression
  `child_exit_wakes_runner_without_poll_interval` documents the 100ms-per-
  command latency (~15 git commands per stage-commit-push path) and passes
  after the fix. The deadline tick and progress-driven deadline extension are
  unchanged.
- Release commits use the repository's configured identity, without overrides.

### Diagnostics and acceptance status

- Debug logs distinguish pulse, dispatch, task start, staging preparation, add
  spawn/completion and commit completion. With the deadline-first scan order,
  four consecutive strict fairness runs pass on the release build (B 2.21–2.65s,
  C 2.24–2.65s, slow-filter and plain). The 15-minute live observation and
  per-remote verification remain outstanding; this changelog entry is written
  before the release, not after live acceptance. The original manually
  committed live probe is explicitly invalidated and must be replaced by
  daemon-only evidence.

## [0.113.61] - 2026-09-17
## [0.113.60] - 2026-09-17

### Fixed

- Filter-aware classification now owns cancellation of Git and its process
  group on Unix, including required clean-filter helpers. The name-only diff
  path no longer leaves a non-cancellable blocking task behind. Captured
  stdout/stderr are bounded and drained concurrently without detached readers.
  Cancellation signals the group directly; successful completion disarms
  cleanup, with no sleep or shell-out on the success path. An isolated Linux
  fixture verifies termination of a filter ignoring TERM. This fixes a
  demonstrated cancellation defect; whether it explains ai-auto-writer's
  live 30s timeouts remains unproven. Strict staging timing and deployment
  acceptance are still pending.

## [0.113.59] - 2026-09-17

### Fixed

- **Filter-aware classification leaves the pulse loop (slow-filter
  starvation, 2026-09-17)**: dirty classification (filter-aware
  `git diff --name-status -z HEAD` + untracked listing) moved from
  inline per-repo inspection into retained one-job-per-repo background
  tasks (`ClassificationJoin`/`classification_pending`, 30s cap). A
  repo whose required clean filter takes seconds can no longer delay
  the inspection of every other repository in the cycle — the
  reproduced defect had healthy repos staging at 10.7–10.9s behind a
  single 4s-sleep fixture filter (fairness probe,
  `/tmp/sync-slow-filter-before.json`), with ai-auto-writer's
  32,342-file/437-path traversal timing out at 30s every cycle in the
  live journal. Results are consumed at the `reserve_sync` dispatch
  boundary (not on quiet-window `continue`s), so one result serves the
  whole dispatch pipeline without duplicate filter runs.
- **Fail-closed classification errors**: `repo_diff_entries` no longer
  treats a failed filter-aware diff as "untracked-only" (which hid
  tracked changes and made repos look clean while warden-filtered
  changes sat uncommitted). Only genuinely unborn HEAD (empty-repo
  bootstrap) falls back to untracked-only; timeouts, filter refusals
  and corrupt objects now propagate as errors and keep the repo
  pending with logged cause instead of silently disappearing from
  classification. Regressions:
  `classification_applies_filter_once_and_preserves_refusals`,
  `classification_preserves_unborn_untracked_files`.
- **Quiet-window anchoring on the status transition, not classification
  completion**: `changed_at`/`dirty_since` are booked provisionally
  from the first status-dirty pulse (`book_provisional_activity`,
  fingerprint-compatible with the confirmed path) so the configured
  `inactivity_push_delay_secs` window starts when the change actually
  happened. Previously the anchor reset when the classification result
  arrived a pulse later, delaying dispatch by a full pulse; the
  retained result was also destroyed on fingerprint change (duplicate
  filter run). Classification results are now consumed only at the
  dispatch boundary after eligibility and in-flight checks, with the
  positive hint retained across quiet windows (sync reclassifies
  current content before staging; the cache only authorizes
  scheduling).
- **Fairness probe hardened to the verification contract**:
  queue-delay measured from the daemon's own monotonic clock
  (dispatching-cycle start vs quiet expiry, eligibility decision
  required), exact commit-completion timestamps via debug-gated
  `scheduler: commit_done repo=... unix_ms=` lines (libgit2 in-process
  commits are invisible to a CLI wrapper), unix-clock-domain fix for
  the commit→push gate, and a pre-start (missed-event) gate anchored
  at the daemon's own first-observation quiet anchor. Both probe modes
  (plain + `--slow-filter`) pass all checks
  (`/tmp/sync-decision-clock-probe.json`,
  `/tmp/sync-decision-clock-plain.json`); full AGENTS.md gates pass
  (1039 unit + 10 integration tests, clippy `-D warnings`, fmt).
  New regressions:
  `pending_classification_preserves_status_transition_clock`,
  `pre_start_dirty_activity_reaches_exact_quiet_boundary_once`.
- **Nonblocking collection retained**: per-repo sync/classification
  results are collected with single-poll `now_or_never` (never blocking
  a pulse), ownership reserved at the dispatch boundary
  (`reserve_sync`), pulse stays start-to-start via `remaining_pulse`.

## [0.113.58] - 2026-09-16
## [0.113.57] - 2026-09-15

### Fixed

- **Push failure with repository-not-found evicts stale forge state
  (forge-eviction fix, 2026-09-15)**: the session `EXISTS_CACHE` and the
  confirmed set (moved from a daemon-local to shared
  `forge_confirmed_*` helpers in `multi_remote.rs` so the push path can
  reach them) are now evicted when a push fails with not-found phrasing.
  Previously a forge repo deleted out-of-band after confirmation stayed
  "confirmed" for the whole session — every push failed `Repository not
  found` and auto-create never re-fired until SIGHUP/restart. Now one
  loud failure is followed by re-probe (`Missing`) and auto-recreate on
  the next cycle. The classifier explicitly does NOT fire on GH013
  secret-scanning blocks or divergence/transport errors. Follow-up
  2026-09-16: GitLab's purge-locked deletion phrasing ("You are not
  allowed to push code to this project") also evicts — observed live on
  a `glab repo delete`d repo whose push failure otherwise matched
  nothing and reproduced the forever-failure loop.

## [0.113.56] - 2026-09-15

### Fixed

- **Sync-hook warden auto-harden closes the new-repo plaintext race
  (warden-showcase probe, 2026-09-15)**: new `auto_harden_with_warden`
  knob (default true, global-only by design) runs
  `dracon-warden once <repo>` inside `stage_existing_files_filtered` —
  the single choke point every auto-stage flows through — before the
  first auto-stage of any repo lacking the local `filter.dracon.clean`
  config. The probe proved a recreated showcase repo's secrets reached
  remotes in plaintext ~1 minute after creation because hardening was a
  manual pass while sync commits on a ~1s pulse. Fail-open (warn +
  continue staging, one attempt per repo per process lifetime with a
  30-minute retry) so a broken warden binary can never wedge the sync
  loop; skipped in dry-run mode.
- **Startup index-lock cleanup resolves checkout gitdirs (audit F52,
  2026-09-10)**: stale-lock cleanup and the mid-checkout guard now inspect
  the resolved gitdir used by Git, including linked worktrees and nested
  submodules, instead of assuming `repo/.git` is a directory.
- **Publish-upstream setup verifies Git exit status (audit F57, 2026-09-09)**:
  daemon and VS Code origin bootstrap now surface nonzero `git config` and
  remote-add results instead of claiming the upstream was configured.
- **`ever_pushed` resolves worktree and submodule gitdirs (audit F54,
  2026-09-09)**: concern repair now checks remote-tracking refs from the
  checkout's resolved gitdir and a linked worktree's shared `commondir`,
  preventing a previously-pushed checkout from triggering mirror creation.
- **Startup index-lock cleanup fails closed on `fuser` errors (audit F53,
  2026-09-09)**: an unavailable or failing `fuser` result is no longer
  interpreted as proof that a lock is stale. Startup now retains the lock
  unless `fuser` explicitly reports no users, preventing unsafe concurrent
  Git index writes.
- **Origin URLs fully redacted in logs/reports (audit D7, 2026-09-09,
  operator-approved)**: `redact_origin_credentials` kept bare `user@`
  because a bare username is indistinguishable from a token — and
  token-as-username remotes (`https://TOKEN@github.com/...`, the
  standard PAT form) are exactly that. All userinfo is now stripped
  (`https://host/...`), in both the `repos` detail strings and the
  free-text push-error scrubber.
- **Tilde `standard_files` sources rejected (audit F28, 2026-09-09)**:
  `is_safe_standard_file_path` allowed `source = "~/..."`, treating it
  as repo-relative while `ensure_standard_files` resolves it against
  `$HOME` — a path-escape letting a repo config read/write outside the
  repo. Tilde-prefixed sources are now refused at validation and at
  point of use.
- **Per-repo `auto_repair_concerns = false` honored (audit F29,
  2026-09-09)**: the knob was `SyncPolicy`-global-only, so the per-repo
  opt-out parsed but silently did nothing. It is now a real
  `RepoPolicyOverride` resolved at the repair call site.
- **`resume` clears all freeze markers (audit F30, 2026-09-09)**:
  `pause` writes every path in `freeze_marker_paths()` but `resume`
  removed only the first, leaving stale freezes behind. Resume now
  clears all of them and warns if `DRACON_SYNC_FREEZE` is set.
- Plus audit LOWs F31–F35 (2026-09-09): corrected the `run_maintenance`
  TTL comment (24h → 1h), `scale_push_timeout` saturates instead of
  overflowing `u64::MAX`, stale worktree comment fixed, SIGKILL is now
  attempted even if SIGTERM fails, and the integration-test `git` helper
  falls back to `PATH` when the NixOS store path is absent.

## [0.113.55] - 2026-09-01

### Fixed

- **Fast default `repos` report**: the interactive report now continues to
  render every discovered repository without launching the multi-GiB GitHub
  pack-size/history probes when their cache is cold. Use `dracon-sync repos
  --deep` for an explicit full refresh; daemon push-time pack enforcement is
  unchanged.

## [0.113.54] - 2026-08-24

### Fixed

- **Freeze TTL tightened 24h → 1h + freeze watchdog (2026-08-24)**: a manual
  `dracon-sync pause` at 17:26 left the fleet frozen for 3.5 h (14 repos
  `🟣 PENDING`, 2 `🟡 WARN`). The hard TTL was 24 h so nothing would have
  auto-cleared until the next day. Now: daemon hard-clears stale markers
  at 1 h, a new `dracon-freeze-watchdog` timer (every 2 m) warns at 10 m
  and auto-clears at 30 m, and `AGENTS.md`/docs are updated to steer
  operators toward `dracon-sync maintenance -- <cmd>` (always resumes).
  Also fixes `github_pack_tests` for the monorepo layout (crate dir has
  no `.git` of its own — tests now walk up to the enclosing git
  top-level, so `small_repo_is_not_too_big_for_github` no longer
  spuriously reports size 0).

## [0.113.53] - 2026-08-22

### Added

- **Persistent watched-repo-vanished concern** (disappearance doc G2):
  a previously-synced watch path that disappears from discovery is now
  remembered in `repos-seen-ledger.json`, logged once per episode by the
  daemon, and surfaced as a persistent `❌ CONCERN` row by
  `dracon-sync repair concerns` until the path returns (entries
  auto-expire after 90 days). Previously a deleted checkout simply
  stopped being discovered — invisible until commit streams went
  missing, which is exactly how all three utility checkouts stayed gone
  for two days on 2026-08-19..21.

### Fixed

- **`canonical_repository_url` now parses all scp-style remote forms**
  (audit M1, 2026-08-21): the scp branch previously split at the first
  colon — garbage for bracketed IPv6 hosts (`git@[2001:db8::1]:org/
  repo.git`) — and recognized only the literal `git@` prefix, so other
  usernames (`deploy@…`) returned `None` and silently lost mirror-dedup
  and GitHub pack-guard classification. Bracket-aware host extraction and
  general user@ stripping fix both; documented remaining alias
  limitations (ssh.github.com / www.github.com / non-default ports stay
  distinct). Also fixes six pre-existing Rust-1.97 clippy warnings in
  tests so the crate passes clippy `-D warnings`.
- **Cold `repos` render no longer serializes** (operator report:
  36–50s renders): the cold-path size/history probes ran inline in
  async tasks with no await point, degrading `buffer_unordered(16)` to
  near-sequential execution. Probes moved to `spawn_blocking`
  (`compute_cold_size_entry`); measured 42s → 13.7s cold, warm path
  unchanged.
- **History-probe timeout no longer renders healthy repos BROKEN**:
  during a full-fleet cold render, ai-auto-writer's ~99k-object probe
  blew the hard 4s single-shot deadline and was flagged 🩹 BROKEN while
  fsck/push were perfectly fine. Bound raised to 10s AND each step
  retries once before reporting failure — a timeout is not evidence of
  damage. Genuinely invalid HEADs still surface as failed after retries
  (regression-tested).

## [0.113.52] - 2026-08-21

### Fixed

- **A named `github` mirror is no longer skipped when `origin` points at a DIFFERENT GitHub repository**: mirror exclusion previously compared hosts only, so doomtap (`origin = github.com/DraconDev/ultratap`, mirror = `github.com/DraconDev/doomtap`) silently never reached its real GitHub mirror. Remote comparison now uses a transport-neutral canonical repository identity (SSH/HTTPS, credentials, casing, `.git`, and default ports normalized) via the new `canonical_repository_url` helper (`src/git/urls.rs`).
- **Rich `repos` tables no longer wrap four- or five-digit pulse counts**:
  the 1H/6H/24H columns now reserve five content cells, so a busy
  repository with counts such as `1020` stays on one visual row. The REM
  column also grows from the rendered active-remote labels instead of
  clipping an unfamiliar or expanded mirror topology.
- **A malformed symlink descendant no longer wedges staging**: paths below
  symlink components are discarded before the batch reaches `git add`, while
  unrelated real files continue through the same commit.
- **Pending pushes are visually distinguished from live pushes**: when the
  report has no fresh in-flight marker, ACTIVITY shows `🟡 waiting` rather
  than claiming `🟣 pushing`; this makes retry/backoff and stale tracking
  states visible without implying an active Git process.

## [0.113.51] - 2026-08-15

### Changed

- **Transient push failures no longer page the operator** (operator request,
  2026-08-15): a single failed push remains visible in the journal and
  incident/stuck ledgers, but the critical desktop alert and configured push
  webhook now wait until the persisted `push_max_retries` budget is exhausted
  (or another sustained-state threshold is reached). Persistent alerts include
  the classified cause, so a transient GitLab/network blip does not look like
  a repository incident while the actionable stuck state remains visible.

- **Release dry-runs now bump `Cargo.toml` before validation** (audit LOW,
  2026-08-11): `scripts/release.sh --dry-run` now writes the requested
  manifest version instead of reporting a preview while leaving the old
  version in place. A subsequent cargo publish dry-run therefore validates
  the release being previewed; `--abort` restores the manifest.

- **`repos --legend` is now a clean short glossary** (operator
  request, 2026-08-10): the earlier full-width panel grid still made
  the column meanings harder to scan. The legend now uses one aligned
  line per real table category, concise symbol meanings, Unicode-width-
  aware wrapping, and a full-width separator rule without a heavy box.
  It remains clamped to >= 120 and <= 1000 columns; the detailed
  per-repo explanation remains available via `repos <name>`.

- **The REPO lock marker now survives a stale visibility cache** (audit
  follow-up, 2026-08-10): the renderer uses the last-known private value
  for display after the 24-hour refresh window, while Codeberg/publication
  decisions continue using the freshness-checked value and remain
  fail-closed when visibility is stale or unknown.

### Fixed

- **Release previews now execute the local package dry-run** (audit follow-up,
  2026-08-14): `scripts/release.sh --dry-run` previously skipped
  `cargo publish --dry-run`, then failed on a clean checkout because the
  packaged artifact directory did not exist. The local, non-publishing package
  check now runs during previews, and the regression fixture covers the clean
  path.

- **Mirror pushes now receive the scaled timeout** (audit M6, 2026-08-14):
  large ahead backlogs already extended the origin push timeout, but mirror
  pushes still used the unscaled base and could time out during the same
  transfer. All configured remotes now share the calculated timeout.

- **Filter-aware diff failures no longer look like FilterOnly** (audit M12,
  2026-08-14): a transient failure from `git diff HEAD` was converted to an
  empty set, which could suppress a real commit and install a cooldown. The
  error now propagates and is covered by an unborn-HEAD regression test.

- **Branch-cleanup pushes now use hardened non-interactive SSH** (audit M8,
  2026-08-14): remote deletion during main/master consolidation and stale
  branch pruning now disables prompts, applies the daemon SSH policy, and
  reports non-zero exits instead of silently treating them as success.

- **Trusted forge URLs now tolerate harmless casing differences** (audit M11,
  2026-08-14): host and namespace comparisons remain tuple-atomic but are
  ASCII case-insensitive, so custom policies no longer need duplicate
  entries for `DraconDev` versus `dracondev` URL forms.

- **Stale upstream refreshes are rate-limited** (audit M5, 2026-08-14): when
  a mirror push succeeded but a dead or unavailable upstream tracking ref
  stayed stale, the daemon could repeat a 30-second fetch every cycle. Each
  repo now gets at most one refresh attempt per five minutes until its local
  tracking ref converges.

- **Git diff/untracked inspection failures now fail closed** (audit LOW,
  2026-08-14): `git ls-files` failures were previously read as an empty
  untracked set, and report/daemon callers could then classify a repository as
  clean. The command status is checked and affected sync/report passes now
  leave the repository state untouched while surfacing the inspection error.

- **Stale test comment in `test_terminal_width_fallback_is_compact`
  rewritten** (audit LOW, 2026-08-11): the comment described the
  removed Vertical (< 220) / Compact (220-299) bands; the tier layout
  is now Compact < 165 / Rich ≥ 165 (v0.113.8 rewrite, Vertical
  removed in v0.113.26), and 120 columns routes to Compact. The
  assertion and fallback value (120, not 300) are unchanged — only
  the commentary is corrected.

- **SIGHUP and freeze markers now take effect within ~1s instead of a
  full pulse** (audit LOW, 2026-08-11): the daemon loop's sleeps were
  single blind `sleep(scan_interval)` calls (up to 120s+ with a large
  `pulse_interval_secs`), and the freeze marker was only checked after
  repo discovery — so a `kill -HUP` soft reset, `pause`, or `resume`
  could take a whole pulse (plus the cycle body) to land. The new
  `sleep_responsive` helper sleeps in 1s slices and wakes early on the
  SIGHUP wake channel (`tokio::sync::Notify` fired by the HUP handler)
  and on freeze-marker flips; the freeze check also runs at loop top.
  Covered by three new `#[tokio::test]` tests (notify wake, predicate
  wake, full-duration sleep).

- **Push errors are now redacted before reaching the stuck-push
  ledger and the terminal** (audit LOW, 2026-08-11): `record_push_failure`
  and the `handle_ahead_push`/`stage_commit_and_push` eprintln sites
  stored/printed `error.to_string()` verbatim, so a configured remote
  URL embedding credentials (`https://user:token@host/...`) echoed by
  git's stderr could land in the ledger file and the report's HINT
  column. The new `redact_url_credentials` text scrubber (extending
  the F54 `redact_origin_credentials` precedent) strips the userinfo
  password from every `scheme://` URL in a message while preserving
  surrounding quotes/punctuation; text without `://` passes through
  byte-identical (scp-style `git@host:...` remotes are untouched).
  Covered by new unit tests in ownership.rs and a ledger test in
  daemon.rs.

- **The staging batch limit now applies to the union of regular and
  gitlink entries** (audit LOW-MED, 2026-08-11): when a repo had more
  pending files than `max_stage_batch_files`, the regular and gitlink
  path lists were each truncated independently to the limit, so a
  single commit could stage up to 2× the configured batch size
  whenever both entry classes were present — the documented union cap
  was silently doubled. The new `cap_batch_union` helper caps the
  union at `max_batch`, gives gitlink pointer updates priority (single
  non-recursive index entries that drive the parent's submodule
  convergence), and lets regular files fill the remainder. Entries
  beyond the cap stay dirty and are committed by the next cycle (as
  before). Covered by four new unit tests.

- **`release.sh --abort` now enforces its claimed dirty-at-start guard**
  (audit LOW, 2026-08-10): the help text promised "Refuses to run if
  the working tree was already dirty at start" but the abort path ran
  unchecked and blindly reverted `*.toml`/`CHANGELOG.md` and removed
  untracked `release-notes-v*.md`. The guard is now real: a `--dry-run`
  touches only Cargo.toml/Cargo.lock/CHANGELOG.md and untracked
  `release-notes-v*.md`, so any modified/untracked file OUTSIDE those
  release surfaces can only be pre-existing work — `--abort` now
  refuses (exit 2, nothing reverted) when such files exist. The help
  text was tightened to describe the actual rule. Verified live in a
  scratch repo: dry-run-only state aborts cleanly; unrelated modified
  or untracked files both refuse with the tree untouched.

- **`release.sh` now runs the AGENTS.md test-discipline gates** (audit
  LOW, 2026-08-10): the script's only build check used to be
  `cargo publish --dry-run` (compiles, but runs no tests), so a single
  release command could publish a tree that never passed
  `cargo test`/`clippy`/`deny`. New step 1 runs all four gates
  (`cargo test --workspace --locked`, `cargo build --release --locked`,
  `cargo deny check`, `cargo clippy --workspace --locked -- -D warnings`)
  before any mutation — a failed gate leaves the tree untouched. The
  gates run pre-bump because the version bump rewrites the root package's
  entry in Cargo.lock, which makes every `--locked` invocation fail; they
  also run under `--dry-run` (local + read-only). Steps renumbered
  1-8. `cargo-deny` is now a required command.

- **`scale_push_timeout` tiers are no longer dead** (audit LOW,
  2026-08-10): the old fixed 600s cap made the 4×/6× multiplier
  branches unobservable at any base ≥ 150 (with the 300s code default,
  every ahead > 20 yielded exactly 600s, and the "scaling push timeout"
  log always showed the same 300→600). Worse, at the live 900s config
  the cap truncated the operator's configured timeout DOWN to 600s for
  EVERY push (even 0 commits ahead). The cap is now base-relative:
  `max(600, base × 6)` — all four tiers stay observable at any base,
  the timeout is never reduced below the configured value, and a
  runaway push is still bounded at base × 6. Tests updated and
  extended: tiers at the default base (300 → 1200 → 1800), never
  truncating the live 900s base (900/1800/3600/5400), and the 600s
  floor for small bases unchanged.

- **`push_with_retries` comment corrected** (audit LOW, 2026-08-10):
  the post-pull `continue` note claimed "we don't increment `attempt`
  either" — wrong: the `for attempt in 1..=attempts` range iterator
  advances on every iteration, so the immediate retry after a
  successful auto-pull DOES consume one retry-budget slot (it only
  skips the backoff sleep below). The corrected comment documents the
  real semantics: pull is recovery, not a free retry. Comment-only
  change; no behavior change.

- **Restore secret-scrubber damage from the 2026-06-21 monorepo split**
  (audit LOW, 2026-08-10): commit `817ecb2` left
  `[DRACON_SECRET:<age-blob>]` markers embedded mid-word in comments,
  stripped a test fixture, and scrubbed an example-config line. Every
  marker was decrypted with the warden machine identity and cross-checked
  against the pre-split tree (`817ecb2^`); the same commit also RENAMED
  the two referenced test functions, so the comment references are
  repointed to the current names rather than left dangling:
  - `src/daemon.rs` — two comments now read
    `` `test_record_push_failure_increments_counter` `` (the renamed
    test; was truncated to `test_record_push_failu[…]`)
  - `src/sync.rs` — two comments now read
    `` `test_sync_repo_mirror_push_failure_second` `` (the renamed
    test; was truncated to `test_sync_repo_mirror_failu[…]`)
  - `src/git/mod.rs` — the `test_gh_cmd_uses_configured_pat_…` fixture
    write is `"GH_TOKEN=test_pat_from_file\n"` again (was the marker,
    so the PAT-loading path was no longer exercised), and the gh mock
    comparison is restored to `!= "test_pat_from_file"` (was weakened
    to a bare `[ -n ]`-style presence check when the marker was
    hand-deleted). `test_gh_cmd_uses_configured_pat_and_disables_prompts`
    now genuinely verifies the configured PAT is injected.
  - `src/release.rs` was damaged in the same event but hand-repaired
    (fixture renamed to `ghp_test_token_for_release`, mock now checks
    presence) — left as-is.
  - `dracon-sync.example.toml` — the commented-out
    `# token_secret = "CARGO_REGISTRY_TOKEN"   # env var name (token in
    secrets/cratesio.env)` line under `[[publish_targets]]` was
    restored verbatim from `817ecb2^` (was `# [DRACON_SECRET:…]`).
  - After this pass a full tracked-tree scan
    (`git grep DRACON_SECRET`) finds no remaining markers; the only
    mention is this CHANGELOG entry itself.
- **Remove 0-byte `*.rs.plaintext` scrub debris** (audit LOW,
  2026-08-10): seven empty files (`src/bump.rs.plaintext`,
  `src/daemon.rs.plaintext`, `src/git/mod.rs.plaintext`,
  `src/release.rs.plaintext`, `src/report.rs.plaintext`,
  `src/sync.rs.plaintext`, `dracon-sync.example.toml.plaintext`) had
  been tracked since the monorepo split. They are regeneratable
  plaintext siblings with no content — deleted.

## [0.113.50] - 2026-08-09

### Changed (v0.113.50)

- **Classified push failures in the Mirror Degraded alert + stuck ledger (2026-08-09, pi-goal-loop-audit divergence incident)**: the alert text "mirror may be unreachable" misdirected the operator to network/credentials when the real cause was a history fork, and the stuck-ledger `last_error` recorded only the failing remote names ("git push returned non-zero (remotes: gitlab, codeberg)") without the rejection reason. New `classify_push_failure()` (`src/git/push.rs`) maps a raw push error to one of four operator-actionable causes — `history divergence (non-fast-forward …)`, `server-side policy rejection (protected branch / hook declined / missing repo / lost key)`, `pack exceeds forge size limit`, `transport/auth failure`. Per-remote failure tracking now carries `RemoteFailInfo { consecutive, last_error }` (was a bare `usize` count) so the raw error survives to the reporting layer; the Mirror Degraded alert names the classified cause; the stuck-ledger `last_error` appends a deduplicated cause line so the `repos` HINT column shows WHY, not just WHO.

  Test suite: **1244 passed, 9 ignored** (+3: classifier coverage for all four failure modes, cause dedupe across two divergent mirrors, empty-map fallback; the mirror-failure tracking test now also asserts the raw error is captured). Clippy `-D warnings` clean; `cargo deny check` clean. Incident analysis + reconciliation options: `docs/design/pi-goal-loop-audit-divergence-2026-08-09.md`.

## [0.113.49] - 2026-08-09

### Fixed (v0.113.49)

- **PUSH legend documented all 8 cell labels (2026-08-09, pi-goal-list-loop-audit cascade finding)**: the `repos` legend's PUSH row used to list 5 markers (✅ OK, 🟣 push in flight, ❌ FAIL, 🩹 broken history, 🔑 forge token missing) while the code in `push_cell_label` (`src/report.rs:5337`) emits 8 distinct cell labels — three of which were undocumented: `🛑 STUCK` (the `PUSH_STUCK` and `STUCK` states — a critical alarm that has fired in production), `🩹 BROKEN` (the BROKEN push_status cell label), `🚫 BLOCKED` (BLOCKED), plus `✅ INTENT` (INTENTIONAL). Operators seeing `🛑 STUCK` in the PUSH column had no legend entry to look it up. The PUSH legend now reads: `✅ OK +age · ✅ INTENT · 🟣 PENDING · 🛑 STUCK · ❌ FAIL · 🩹 BROKEN · 🚫 BLOCKED (+🩹 +🔑 markers)` — listing every cell label the code emits (with `🩹` and `🔑` noted as appended markers). New regression test `test_repos_legend_covers_all_push_cell_labels` (`src/report.rs`) pins the legend as the source of truth: it iterates every `push_status` value passed through `push_cell_label`, asserts the rendered text appears in the legend, and asserts the 🩹 and 🔑 markers are documented. The existing `test_repos_legend_lines_fit_min_width` (≤ 120 cols) still passes.

  Test suite: **1241 passed, 9 ignored** (+1 regression test), clippy `-D warnings` clean (0 new warnings in the touched file), `cargo deny check` clean.

## [0.113.48] - 2026-08-09

### Fixed (v0.113.48)

- **Detached-HEAD push stuck on bare `HEAD` refspec (2026-08-09, pi-goal-loop-audit incident)**: three push sites — `push_with_transport_fallbacks` (`src/git/push.rs:97`), `push_with_retries` (`src/git/push.rs:165`), and `multi_remote::push_to_remote`'s retry loop (`src/git/multi_remote.rs:609`) — used the bare refspec `HEAD` when `current_branch(repo) = Some(branch)` and only fully-qualified `HEAD:refs/heads/main` as the detached fallback. When `HEAD` is interpreted as a commit SHA (detached worktree, mid-migration race), git rejects it with `error: The destination you provided is not a full refname`. Observed live: `pi-goal-loop-audit`'s 197-file commit stuck for ~50 minutes (10:05:42 → ~10:55) on gitlab before self-recovering via the HTTPS fallback's already-correct refspec. All three sites now use `HEAD:refs/heads/<branch>` whenever a branch is known (works for both attached and detached worktrees); the detached-only fallback to `"main"` is preserved as a last resort. The corresponding regression test in `git/mod.rs` (`test_push_to_named_remote_https_fallback_failure_still_retries_ssh`) is updated to assert the new (deterministic) failure mode: with the qualified refspec, the retry loop fails the same way as the SSH attempt instead of accidentally succeeding via the bare-HEAD escape hatch.
- **New regression tests for detached-HEAD push**: `test_push_succeeds_with_detached_head` (`src/sync.rs`) — builds a repo, detaches HEAD, and verifies the fully-qualified refspec push from a detached HEAD lands on origin. `test_refspec_format_is_always_qualified` (`src/sync.rs`) — pins the contract that no push refspec is the bare `HEAD` form.

  Test suite: **1240 passed, 9 ignored** (+2 regression tests, −0 broken), clippy `-D warnings` clean (only the 6 pre-existing daemon.rs / report.rs warnings remain — none in the touched files), `cargo deny check` clean.

## [0.113.47] - 2026-08-09

### Fixed (v0.113.47)

- **Dirty-but-nothing-to-stage repos never pushed ahead commits (2026-08-09, dracon-platform incident)**: when a repo was dirty (`is_clean=false`) but nothing was committable (`to_stage` empty — e.g. every dirty file excluded by `auto_commit_exclude_patterns`, or phantom WT_MODIFIED submodule gitlinks from the libgit2 ignore bug), `sync_repo` returned `Synced` at the end of the auto-commit block WITHOUT calling `handle_ahead_push`. Unpushed commits (`ahead > 0`) then sat unpushed forever: the daemon logged `🔁 synced` every ~40s, the report showed a false "pushing Xm", and no push was ever attempted. Observed live: dracon-platform's `690d39180` stuck unpushed for 40+ minutes on 2026-08-09 (last successful push 00:17, ahead commit 00:24, no push attempt in between). The dirty-nothing-to-stage path now falls through to the `handle_ahead_push` gate; the committed case (`Ok(None)` from `stage_commit_and_push`) still returns `Synced` as before. New regression test `test_sync_repo_dirty_nothing_to_stage_still_pushes_ahead` (fails pre-fix, passes post-fix).

  Test suite: **1238 passed, 9 ignored** (+1 regression test), clippy `-D warnings` clean, `cargo deny check` clean.

## [0.113.46] - 2026-08-08

### Fixed (v0.113.46)

- **`dracon-git` resolved from crates.io v94.7.2 — `[patch.crates-io]` removed (2026-08-08)**: `dracon-git v94.7.2` (with the `git ls-files --others --exclude-standard` untracked-count override, the git2 0.21 ssh/https transport fix, and the agent-less ssh fallback) was published to crates.io. The workspace `[patch.crates-io]` git+tag workaround (2026-07-18 → 2026-07-25) is removed and the dependency bumped to `dracon-git = "94.7.2"`; `deny.toml [sources].allow-git` cleared. Why this matters: `cargo publish` strips `[patch]` sections from the published manifest, so every `cargo install dracon-sync --version X` silently built against crates.io dracon-git 94.7.0 — whose libgit2 status path counts gitignored files (`.pi/`, `docs/screenshots/`, …) as untracked (the 2026-08-08 phantom-untracked incident: endless-td 294 / dracon-platform 48 / hellhunter 16 / polis 8 / deathrun 4 while `git status` said 0). Display/classification noise only — commit/push paths use git CLI and were never affected. See `docs/design/installed-binary-drops-patch-dracon-git-2026-08-08.md`.
- **Release pipeline: fixture check on the published artifact (new step 6)**: `scripts/verify-install.sh` builds a scratch repo with a gitignored `.pi/` dir and asserts the binary under test reports `untracked=0`. `scripts/release.sh` now installs the packaged crate (the exact artifact that goes to crates.io, with fresh dependency resolution — no workspace lock, no patch) and runs the fixture before the tag is created; a failure aborts the release. The same check is reminded after every release for the operator's own `cargo install`.

  Test suite unchanged: **1237 passed, 9 ignored**, clippy `-D warnings` clean, `cargo deny check` clean.

## [0.113.45] - 2026-08-07

### Fixed (v0.113.45)

- **"Changes Piling Up" alert now ages submodule entries by gitlink
  absorption time, not directory mtime.** The stale-dirty scan aged
  every entry via `metadata().modified()`; for a submodule entry that
  path is the submodule DIRECTORY, whose mtime only moves on file
  create/delete inside — never on content edits. Healthy,
  actively-committing submodules therefore fabricated huge pile-up
  ages (dracon-platform: endless-td's dir mtime anchored at
  2026-08-03 16:25 while its gitlink was updated every ~3 min all
  day; the alert reported a 92h pile-up that was minutes old, and
  re-fired every cooldown while any submodule sat in its normal
  gitlink-ahead window). The age for directory entries is now the
  commit time of the parent's last commit touching the gitlink path
  (`git log -1 --format=%ct -- <path>`) — i.e. how long the parent
  has NOT absorbed submodule work. Genuine stalls still fire
  (endless-td's real 46.8h catch from v0.113.42 keeps working); a
  gitlink updated minutes ago does not. Non-git directories fall
  back to the dir mtime (conservative: may over-alert, never
  under-alert). New unit test
  `test_oldest_dirty_change_secs_core_submodule_uses_gitlink_age`
  (backdated gitlink registration vs fresh dir mtime). The committable
  entry COUNT is unaffected — content-dirty submodules are filtered
  before the alert by the diff-HEAD check and
  `should_stage_entry::is_gitlink_unchanged`, and those changes are
  committed by the submodule's own daemon instance (hegemon/polis
  verified live, 2026-08-07).

## [0.113.44] - 2026-08-07

### Added (v0.113.44)

- **`dracon-sync maintenance -- <cmd...>`** — the sanctioned wrapper
  for git surgery on daemon-owned repos. Pauses sync (freeze marker),
  runs the command, then ALWAYS resumes — even when the command
  fails — and exits with the command's exit code (127 spawn failure,
  128 signal-kill). If sync was already paused (freeze marker or
  `DRACON_SYNC_FREEZE`), the command runs without touching the
  pre-existing freeze state. This replaces the
  `systemctl --user stop` … `start` pattern, which had no backstop:
  `Restart=always` only covers crashes, so a forgotten manual stop
  left the fleet unsynced (see the 2026-08-06 dracon-platform
  remediation). The daemon keeps RUNNING during maintenance — health
  stays green, and the 24h freeze TTL self-heals forgotten pauses.
  The resume-after-failure and preserve-existing-freeze semantics are
  covered by 4 new unit tests. See
  `docs/design/daemon-quiesce-policy-2026-08-07.md`.

## [0.113.43] - 2026-08-06

### Fixed (v0.113.43)

- **`refresh-visibility` now prefers the named `github` remote over
  the legacy `origin` remote.** Previously, when a repo had both
  remotes and `origin` was mispointed (e.g. `folder-auto-banner-fab`
  → `DraconDev/folder-auto-banner`, a *different* public repo), the
  refresh queried the wrong GitHub repo and cached the wrong
  visibility. The `github` remote is the canonical name the daemon
  uses for its multi-remote push path, so the preference is now
  aligned. The `origin` fallback is preserved for repos that
  only have `origin`. Extracted into
  `visibility::select_github_remote_url` so the preference order is
  unit-testable. 4 new tests cover the regression and edge cases.
  See `docs/design/refresh-visibility-origin-preference-2026-08-06.md`.

## [0.113.42] - 2026-08-05
### Added (v0.113.42)

- **Stale-dirty pile-up alert**: when a watched repo has committable
  changes whose oldest file mtime exceeds `stale_dirty_alert_secs`
  (default 600s = 10 min, 0 disables), the daemon emits a
  "Changes Piling Up" alert to the journal and the alerts ledger
  (`~/.local/state/dracon/dracon-sync-alerts.jsonl`), throttled to
  once per 30 min per repo. The age is mtime-based, so a frozen
  daemon or a wedged cycle is surfaced on the first cycle after the
  daemon resumes — even when it then commits immediately. Excluded
  dirs/files, per-repo `auto_commit_exclude_patterns`, oversized
  files (> 100 MiB), and unchanged gitlinks never trigger it.
  Per-repo override: `stale_dirty_alert_secs` in
  `<repo>/.dracon/dracon-sync.toml`.

## [0.113.41] - 2026-08-05

### Fixed (v0.113.41)

- A repository that completed discovery grace is now retained as initialized
  across successful syncs. Previously successful clean mirror retries removed
  the marker and re-entered the 15-second grace period every cycle, starving
  the normal push path.

## [0.113.40] - 2026-08-05

### Fixed (v0.113.40)

- Clean repositories now retry configured mirrors that are behind the local
  primary tip, even when the primary `origin` is already synchronized. A
  divergent/ahead mirror is excluded from this fast-forward retry path so it
  remains an explicit reconciliation concern instead of causing push churn.

## [0.113.39] - 2026-08-05

### Fixed (v0.113.39)

- Public-only Codeberg eligibility is no longer marked terminally confirmed
  while visibility is private or unknown. A later visibility refresh can now
  authorize mirror creation for clean repositories instead of requiring a
  manual change to trigger the create path.

## [0.113.38] - 2026-08-05

### Fixed (v0.113.38)

- Codeberg Forgejo `Cannot find repository` responses are classified as
  definitive missing repositories, allowing public mirror auto-provisioning
  instead of leaving the repository in an inconclusive retry state.

## [0.113.37] - 2026-08-05

### Fixed (v0.113.37)

- Public Codeberg auto-provisioning now configures a newly authorized
  Codeberg remote before probing its existence. Repositories that already
  have GitHub/GitLab remotes no longer report `codeberg is not a git
  repository` and skip creation forever.

## [0.113.36] - 2026-08-04

### Fixed (v0.113.36)

- A public Codeberg mirror whose existence check was inconclusive no longer
  falls through to a guaranteed Forgejo push-to-create failure. Definitive
  Forgejo `Push to create is not enabled` responses are classified as missing
  so the API auto-create path can run; if creation still fails, Codeberg is
  excluded for that cycle and retried later.

## [0.113.35] - 2026-08-04

### Added (v0.113.35)

- **Path-owned synchronization**: repositories beneath configured watch roots
  are owned by policy by default; `owned = false` remains the explicit opt-out
  and legacy `owned = true` remains compatible. Untrusted identity and foreign
  origin signals are warnings rather than synchronization gates for owned paths.
- **Any-public Codeberg mirroring**: a positive public result from any owned
  GitHub/GitLab forge enables a public Codeberg mirror. Unknown/API-failure
  visibility never authorizes publication; private-everywhere repositories
  stop new Codeberg pushes without deleting existing mirrors.
- **State accuracy**: invalid HEAD/ref probes are reported as broken history,
  not empty repositories, and ownership-skipped rows show `BLOCKED` instead of
  a false active `PENDING` push.
- Added regression coverage for path ownership, stale/unknown visibility,
  Codeberg gating, broken history, and ownership-blocked activity.

### Fixed (v0.113.35)

- GitLab and Codeberg visibility aggregation now preserves the safe unknown
  state and provisions new mirrors with the correct public/private setting.
- History-repair preflight refuses to operate when the history probe itself
  fails, not only when it finds explicitly missing objects.

## [0.113.34] - 2026-07-31

### Added (v0.113.34)

- **Per-repo override coverage tripwire** (operator: "prevent such
  things automatically, not hack every separate case"): the
  v0.113.29→v0.113.33 incident class — a SyncPolicy knob whose
  RepoPolicyOverride half was forgotten, silently dropping per-repo
  settings in production — is now structurally impossible.
  `test_repo_override_field_coverage_tripwire` enumerates both
  structs' serde field names and FAILS `cargo test` when:
  (a) a SyncPolicy field has no RepoPolicyOverride counterpart and
  isn't listed in `OVERRIDE_COVERAGE_GLOBAL_ONLY`,
  (b) an override field names no global field and isn't in
  `OVERRIDE_COVERAGE_OVERRIDE_ONLY`, or
  (c) either allow-list rots (stale entries).
  Adding a knob now forces the decision "per-repo or global-only?"
  at test time. SyncPolicy, RepoPolicyOverride, RemoteConfig,
  PublishTarget, StandardFileConfig, AuthType, PublishRegistry
  gained `Serialize` derives to enable the enumeration. The
  convention is documented in the meta-repo AGENTS.md
  ("Per-repo knobs need BOTH halves").

## [0.113.33] - 2026-07-31

### Fixed (v0.113.33)

- **Per-repo `build_artifact_cleanup = false` actually works now**.
  v0.113.29 added the SyncPolicy field but forgot the
  `RepoPolicyOverride` half: per-repo `.dracon/dracon-sync.toml`
  files are parsed into `RepoPolicyOverride` (not SyncPolicy), which
  lacked the field — serde silently dropped the setting, and the
  ai-auto-writer `output/` ping-pong kept running in production
  (every ~84s: untrack + gitignore, loop re-adds) despite the
  opt-out being set. The churn starved pushes again (the "pushing
  78m" PENDING the operator spotted). The effective value is now
  resolved exactly like `auto_bump_versions`
  (`repo_override.build_artifact_cleanup.unwrap_or(policy.*)`),
  carried on `SyncContext`, and `clean_staged_paths` reads the
  merged value. Regression test
  `test_repo_override_build_artifact_cleanup_round_trip` pins the
  per-repo file → override → resolution path that v0.113.29's
  SyncPolicy-only test missed.

## [0.113.32] - 2026-07-31

### Added (v0.113.32)

- **Daemon-pause warning in `repos`** (operator: "a good thing to
  check for and warn about"): when the daemon is frozen
  (`dracon-sync pause` marker or `DRACON_SYNC_FREEZE`), a bold-yellow
  `── ⏸️ DAEMON PAUSED (<reason>) — nothing is committing or pushing
  · resume: dracon-sync resume ──` line prints directly under the
  banner, in every layout tier. Motivation: the 2026-07-31 pause
  made every row silently stale — PENDING pushes never completed,
  ↑N accumulated fleet-wide — and nothing in the table said why.
  Invisible when the daemon is not frozen.

## [0.113.31] - 2026-07-31

### Changed (v0.113.31)

- **Legend moved ABOVE the table** (operator): terminals auto-scroll
  to the bottom when `repos` finishes, so the table — the thing you
  actually look at — is now the last thing printed. Previously the
  legend occupied the bottom of the screen and every run required a
  scroll-up to see the table.

### Fixed (v0.113.31)

- **Freeze tests isolated from machine state**: `freeze_marker_paths`
  intentionally probes the real `~/.dracon/` (ignoring its policy
  path arg), so a live operator pause marker
  (`~/.dracon/dracon-sync.freeze`) failed
  `test_freeze_reason_none_when_not_frozen` /
  `test_freeze_reason_none_when_no_marker` on a real machine. Both
  tests now redirect `HOME` to a tempdir. Bonus hardening: the
  policy env mutex now tolerates poisoning (`into_inner`) — a
  panicking env test no longer cascade-fails every later `VarGuard`
  user at `lock().unwrap()` (2 innocent tests died that way here).

## [0.113.30] - 2026-07-31

### Changed (v0.113.30)

- **Rich table flex-grows to full terminal width** (operator: "make
  the table as wide as the screen, and flex grow like the repo
  name"): REPO is now the flex column — it absorbs every terminal
  column beyond the 159-col fixed floor, so the table always spans
  the full screen and repo names truncate far less on wide
  terminals. Below the floor REPO stays 20 (test-pinned) and
  comfy-table squashes gracefully as before.
- **TOUCHED column = author only** (operator: "touched is a bit of
  a weak column — who touched, perhaps, but the time we already
  show"): the relative age was redundant with ACTIVITY's
  `synced 19m`; dropping it gives long loop identities
  (`Virtual Pet Loop`) the full column budget.
- **A/B dims while a push is in flight** (operator: "A/B oddness"):
  the ↑N shown during 🟣 PENDING is exactly the batch being pushed
  — it now renders DarkGrey (pipeline-in-motion) instead of Yellow
  (unpushed-work alarm). The count stays; only the urgency changes.

## [0.113.29] - 2026-07-31

### Added (v0.113.29)

- **`build_artifact_cleanup` per-repo opt-out** (operator decision
  2026-07-31): the daemon hard-codes `output` (and `gen`, `.output`,
  `*_output`, …) as build-artifact dir names and was untracking +
  gitignoring tracked files under them every cycle. For
  **ai-auto-writer** `output/` is CONTENT — the generated books are
  the project's deliverable and the audit loop deliberately commits
  new chapters — so daemon and loop fought in a ~30-commit/hour
  ping-pong (daemon untracked, loop re-added) that starved pushes
  (permanent ↑N A/B, "pushing 25m"). Set
  `build_artifact_cleanup = false` in a repo's
  `.dracon/dracon-sync.toml` to keep such dirs tracked. Default
  stays `true` for TOML-loaded configs (derived `Default` stays
  `false`, matching the documented auto_* footgun). Deployed on
  ai-auto-writer alongside removing the daemon-added `/output/`
  .gitignore line.

## [0.113.28] - 2026-07-31

### Changed (v0.113.28)

- **Unchanged-gitlink submodule dirt no longer counts as "excluded"**
  (operator: "just because they didn't commit why are they counting
  as excluded"): the 🚫 column and `· N excl` marker mixed two
  different things — POLICY exclusions (per-repo
  `auto_commit_exclude_patterns`, e.g. junk-runner's
  `.pi-glla/active.jsonl`) and MECHANICS (a submodule whose worktree
  is dirty but whose gitlink SHA didn't move — there is nothing to
  commit at the parent, and the gitlink auto-advances the moment the
  sub commits). The mechanics bucket now has its own
  `DirtyClassification.unchanged_gitlink` counter: still subtracted
  from the parent's committable counts (v0.113.13 behavior intact)
  but never displayed. 🚫 now fires only for true, documented
  pattern exclusions — dracon-platform's transient 🚫 3 is gone,
  junk-runner's stable 🚫 1 stays.

## [0.113.27] - 2026-07-31

### Changed (v0.113.27)

- **Public repos now render BLANK in the REPO cell** (operator:
  "blank for public is good but make sure we see the text in the
  same cell column"): only private repos carry 🔒; public/unknown
  rows pad the vis slot with 2 spaces so the repo name starts at
  display column 4 on every row. Retires the 🌍 globe (one day old)
  whose glyph centering looked off-column in the operator's font.
  Legend updated: "no icon = public/unknown".
- **Header is now a single banner line** (operator: "make the top
  better looking too", picked the banner mockup):
  `── dracon-sync repos ── 📦 36 · ✅ 33 clean · 🔄 3 active · 🟡 0
  · ❌ 0 · ⛔ 0 ────…`, color-aware, padded with ─ to the table
  width. The 📜 config-path line was dropped from default output
  (stable knowledge; still in `--json` payload / doctor flows).

## [0.113.26] - 2026-07-31

### Changed (v0.113.26)

- **Wide terminals now get the rich table too** (operator: ran
  `repos` on a maximized window and got "the old table, no legend or
  indicators"): the auto-pick bands `242-314 → Compact` and
  `≥315 → Full` were pre-rich-design leftovers — a terminal ≥242
  cols silently served the OLD 16-column compact table instead of
  the 10-column rich one. Auto-pick is now simply `< 165 → Compact`
  (rich table can't fit) / `≥ 165 → Rich`. Compact, Full, and
  Vertical remain reachable via `--layout`.

## [0.113.25] - 2026-07-30

### Added (v0.113.25)

- **Periodic visibility sweep** (operator: "some rows are just
  missing the lock icon — why?"): the GitHub visibility probe ran
  only inside `sync_repo`, but the daemon's fast path skips dispatch
  entirely for clean+synced repos — so an idle repo whose cache was
  pruned/missing NEVER re-probed and its REPO cell showed a blank
  icon forever (pi-length-continue, bookmarks-new-tab,
  folder-auto-banner-fab were all blank despite GitHub knowing their
  visibility). A spawned sweep now refreshes stale caches for ALL
  watched repos every `sync_visibility_interval_hours`, decoupled
  from sync dispatch; mirror flips use the same remotes as the
  sync-time path.

### Changed (v0.113.25)

- **Public icon 🔓 → 🌍** (operator: "the lock character is
  effectively the same with a tiny piece missing on the unlocked
  one"): locked/unlocked padlocks differ by a 2-pixel shackle gap;
  a globe reads "public to the world" at a glance. Private stays
  🔒; blank remains "unknown" (now rare thanks to the sweep).
- **Legend is now a comfy-table** (operator: "make the legend
  table-like") in the same UTF8_FULL_CONDENSED style as the main
  table: label column + meaning column, blank rows between the
  semantic groups, 120-col fixed width. Legend content is now
  single-sourced as (label, text) rows.

## [0.113.24] - 2026-07-30

### Changed (v0.113.24)

- **Legend spacing** (operator: "lets make the legend better looking,
  give it some spacing"): blank gap after the header rule and blank
  lines between the semantic groups — daemon state (STATUS /
  ACTIVITY), local work (CHANGES / A/B), remote sync (PUSH / REM),
  repo identity (REPO / SIZE / TOUCHED), the pulse columns
  (1H/6H/24H), and the hint. Same content, scannable layout.

## [0.113.23] - 2026-07-30

### Changed (v0.113.23)

- **Submodule badge glyph `>`** (operator: the `└` tree-child glyph
  "doesn't look right, maybe do > to imply it's a sub"): nested
  submodules now render `🔒> name` — plain ASCII, renders
  identically in every font, reads as "sub of a parent".

## [0.113.22] - 2026-07-30

### Changed (v0.113.22)

- **Submodule badge redesigned** (operator: "we need a better badge
  and put it after the lock for similar reason"): the v0.113.21 `↳`
  name SUFFIX is now the tree-child glyph `└` DIRECTLY AFTER the
  privacy lock (`🔒└ hellhunter`) — all markers form one fixed
  leading column, and the badge never truncates away. The REPO
  prefix is a fixed 4 cells (vis 2 + badge slot 1 + space 1) so
  names align across nested/standalone/unknown rows.
- **REM reverted to active-push-remotes-only** (operator: "leave
  codeberg out if we are not using it — easier to see"): the
  v0.113.21 dim-excluded suffix put a dim 🗻 on EVERY row under the
  fleet-wide codeberg quota posture — noise, not signal. Excluded
  remotes are again omitted (see `repos <name>` for detail).
  Net effect: codeberg appears on a row only when the repo actually
  pushes to it.

## [0.113.21] - 2026-07-30

### Added (v0.113.21)

- **Rich-table information audit, four additions** (operator: "audit
  what else we could feature on the table — we are not showing if
  submod or standalone"):
  - **↳ nested-submodule marker** in the REPO cell: a `.git` gitdir
    POINTER FILE (nested submodule / linked worktree checkout) vs a
    `.git` DIR (standalone) — e.g. `🔒 hellhunter ↳`. Suffix
    survives name truncation.
  - **🩹 broken-history marker** in the PUSH cell when the repo has
    missing objects (the next push WILL fail — makes the last
    invisible hegemon-class precondition explicit; the config-based
    "filter-only push" case no longer exists in the daemon).
  - **🔑 token-missing marker** in the PUSH cell when a forge token
    file is absent for a forge the repo pushes to (or is
    policy-excluded from) — auth failures visible before ❌ FAIL.
    Markers append only while the 10-cell budget allows.
  - **Dim policy-excluded remotes** in the REM cell: active remotes
    bright, policy-excluded appended dim (embedded ANSI, no `.fg()`
    repaint) — e.g. `🐙🦊` + dim `🗻` under the codeberg quota
    posture explains WHY the forge is absent at a glance.
  - Legend updated for all four (REPO / PUSH / REM lines).

## [0.113.20] - 2026-07-30

### Added (v0.113.20)

- **SIZE column shows `own+mods` for superprojects** (operator: "we
  made them submods so we don't end up with one huge repo, so it
  would be useful to know both sizes — partly to see if it would
  get stuck when pushed"): dracon-platform now renders `12G+7.3G`
  (own pack + combined submodule gitdirs under `.git/modules/`).
  Plain repos are unchanged (adaptive `713 MiB` form). Color still
  follows the OWN pack (that is what pushes per-push); the suffix is
  the wholesale-push gauge. New `measure_modules_size_bytes` probe
  (one extra `du` only for repos with a `modules/` dir), cached
  alongside the own-size probe (`git_modules_bytes` in
  CachedRepoSize, serde-default 0 for old cache files). SIZE column
  widened 10 → 11 for MiB-scale combos; table total 159 cols.

- Ground truth documented: dracon-platform's own pack is genuinely
  ~12 GiB (345k objects, zero garbage); the 7.3 GiB of submodule
  gitdirs is additionally reported per-game in the nested repos'
  own rows.

## [0.113.19] - 2026-07-30

### Changed (v0.113.19)

- **CHANGES column split into four per-class columns** (operator:
  "the changes should be in their respective columns, not just
  dumped there"): 📝 modified · 📦 staged · 🆕 untracked · 🚫
  excluded-by-policy, icon headers, count in white when non-zero,
  `—` dim when clean. Each column is 5 wide so a 3-digit count
  (junk-runner's 282-modified churn) fits unclipped. Table is now
  16 columns / 158 cols total (still inside the 165-col rich floor).

### Fixed (v0.113.19)

- **SIZE column: du-fallback double-counted submodule gitdirs**
  (operator: "is the dracon platform size calculation wrong?"). The
  `count-objects` fast path measures only the repo's OWN object
  store, but the `du -sb` fallback descended into
  `<gitdir>/modules/` — a superproject would report its own pack
  PLUS every submodule's gitdir (each already reported in the
  nested repo's own row). The fallback now subtracts `modules/`, so
  both paths agree. Ground truth on dracon-platform: the 12 GiB
  SIZE is the parent's own genuine pack (345k objects); the 7.7 GiB
  of `modules/` is correctly reported in the game repos' own rows —
  the calculation was right, but only via the fast path.

## [0.113.18] - 2026-07-30

### Changed (operator table feedback, 2026-07-29)

- **Visibility marker moved to the FRONT of the REPO cell** —
  `🔒 name` / `🔓 name` / 3-space pad for unknown, so the icons form
  a single vertical column (operator: "the lock in front so its in
  one column visually").
- **CHANGES cell switched to icon form** (operator: "changes should
  be shown differently") — 📝 modified · 📦 staged · 🆕 untracked ·
  🚫 excluded-by-policy, count adjacent to its icon (`📝1🚫3`).
  All four icons verified Emoji_Presentation=Yes (width-2) by the new
  `v011318_tests`; worst case `📝9📦9🆕9🚫9` = 12 cells = the exact
  column budget. Composition extracted into the pure
  `changes_cell_content` helper for direct unit-testing.

### Fixed (independent audit of the v0.113.15-18 table work)

- **Report missed the daemon's over-2-GiB github skip** (audit M2):
  `report_effective_remotes` now takes the `pack_too_large` signal and
  excludes github, mirroring `sync.rs:1807-1811` — latent today (no
  repo currently over the limit) but the REM cell would have shown 🐙
  for a repo the daemon deliberately skips. The helper is also called
  ONCE per repo now (was 3× = 3 `git rev-parse` subprocesses).
- **Legend printed under every tier** (audit M3) while documenting
  only the rich columns — now rich tier only; `--legend` unchanged.
- **Width-test arithmetic corrected** (audit M1): the rich-table
  floor test omitted CHANGES_COL AND added a bogus padding term
  (Absolute widths already include padding) — passed ≤165 by
  coincidence. Now asserts the exact measured total (149).
- **Compact PUSH-TO reason annotation clipped** (audit L4): the
  ` (quota)` suffix pushed past the 30-col budget; reason folded into
  the bracket — `github,gitlab [codeberg:quota]` = exactly 30.
- **A/B cell could silently clip** (audit L7): `↑423 ↓12` overflowed
  the 7-cell budget showing a wrong count; now no-space + truncated.
- Stale REM_COL/rem-cell comments claiming dim/ANSI rendering
  (removed in v0.113.17) corrected; REPO-cell marker extracted into
  the pure `repo_cell_content` helper with tests.

## [0.113.17] - 2026-07-30

### Changed (operator table feedback, 2026-07-29)

- **REM column shows ACTIVE push remotes only** — excluded remotes
  are no longer rendered dim (operator: "we are showing github gitlab
  and codeberg for all, that is almost certainly wrong"). The dim
  styling was invisible in pastes and read as "all repos have all
  three remotes". Now `🐙🦊` = github+gitlab only; exclusion detail
  lives in `repos <name>` / the JSON row.
- **CHANGES column split out of ACTIVITY** (operator: "the activity
  can just have the first part and anything excluded or modified or
  changed or waiting to commit can be its own column"). ACTIVITY now
  holds only the state label (`⏳ dirty 0m` / `🟢 synced 19m` /
  `⚪ idle 6h` / `⚫ cold 1d`); the counts (`1 mod`, `1 mod 1 excl`)
  render in their own column, `—` when clean. ACTIVITY_COL 23 → 16,
  CHANGES_COL 14, rich-tier floor still ≤ 165.
- **🔓 public marker** joins 🔒: the REPO cell now shows BOTH
  visibility states from the github visibility cache (operator: "we
  need to show public and private"). Unknown/unprobed repos still get
  no marker.

## [0.113.16] - 2026-07-29

### Fixed

- **REM column lied about codeberg for quota-postured repos**
  (operator live-table spot, 2026-07-29): the report's
  push-to/excluded computation applied only the codeberg-public-only
  visibility gate, missing the daemon's v0.112.28 quota-posture rule
  (`codeberg_push_excluded` — codeberg skipped at push time when the
  repo has no codeberg tracking ref AND effective auto-create is
  off). convos, dracon-libs, practice-form and DraconDev showed a
  BRIGHT 🗻 while the daemon deliberately skipped codeberg — a
  silent push-gap lie. New `report_effective_remotes` helper computes
  the FULL daemon-equivalent filter once and drives both
  `push_to_remotes` and `excluded_remotes`; `codeberg_skip_reason`
  gains the `"quota"` variant so the compact/text renderers can
  distinguish quota skips from visibility skips.

### Added

- **🔒 private-repo marker in the REPO cell** (operator request):
  repos whose github visibility cache entry says private render as
  `name 🔒` (3 cells carved from the truncate budget; unknown/unprobed
  repos get no marker — a false 🔓 would be worse than none). Legend
  gained the REPO line explaining both the ⚡branch fold and 🔒.

## [0.113.15] - 2026-07-29

### Added

- **REM column in the rich `repos` table** (operator request,
  2026-07-29): one icon per configured push remote — 🐙 github,
  🦊 gitlab, 🗻 codeberg — bright when the daemon pushes there,
  dimmed when excluded from auto-push (e.g. junk-runner's
  policy-excluded codeberg). Unknown remote names render as their
  first two letters rather than being dropped. Width funded by
  narrowing REPO 22→20, ACTIVITY 28→23, TOUCHED 16→15 (still 165-col
  budget). Requires comfy-table's `custom_styling` feature (now
  enabled) so the per-icon embedded ANSI is width-safe. Legend gained
  the REM explainer line. NOTE: codeberg is 🗻 (U+1F5FB) not ⛰/🏔 —
  those measure width-1 in unicode-width but render 2, which would
  break the table math.
- **Last-push age in the PUSH cell** (operator request): a successful
  push cell now reads `✅ OK 5m` / `✅ OK 3h` (git `%cr` relative time
  parsed + shortened via the ACTIVITY age pipeline). PENDING/FAIL
  cells unchanged.

## [0.113.14] - 2026-07-29

### Fixed

- **WARN flag still read the RAW dirty counts** (operator live report,
  2026-07-29): v0.113.13 applied exclusion-aware classification to the
  ACTIVITY label and status flags but the `warn` computation in the
  main `repos` row pass still read the unclassified `status` — a repo
  whose only dirt is policy-excluded (junk-runner's
  `.pi-glla/active.jsonl`) showed `synced · 1 excl` in ACTIVITY while
  STATUS stayed 🟡 WARN, re-creating the exact false-WARN class the
  release was shipped to kill. `real_is_dirty` now reads
  `effective_status`. Verified live: junk-runner back to
  `✅ CLEAN synced · 1 excl`, fleet header WARN 0.

## [0.113.13] - 2026-07-29

### Fixed

- **False WARN on excluded-only dirt** (goal-list item, 2026-07-29):
  the report's dirty counts came from raw dracon-git status, which
  includes files the daemon will never commit
  (`auto_commit_exclude_patterns` — e.g. junk-runner's 15 MiB
  append-only `.pi-glla/active.jsonl` — and submodule-worktree-only
  gitlink dirt). Both looked like permanent stalls: junk-runner showed
  `⏳ dirty 2h` + 🟡 WARN forever, and dracon-platform inherited a
  second false WARN through the junk-runner submodule entry. The report
  now re-derives dirty counts from `git status --porcelain -z
  --ignore-submodules=dirty` for tracked-dirty repos only, classified
  with the same patterns the sync loop stages by. Excluded entries show
  as a `· N excl` ACTIVITY marker ("dirty by policy, visible, not
  alarming") and CANNOT drive the dirty-clock or WARN; gitlink SHA
  drift still counts (the daemon advances gitlinks). Fast: no
  clean-filter pass, and clean repos pay nothing.

### Changed

- **`dracon-sync repos` table v2**: the USED column was dropped
  (operator feedback: it duplicated ACTIVITY's tiers) and the single
  `N/N/N` COMMITS cell was split into dedicated **1H / 6H / 24H**
  columns (bright = active window, grey = zero). `used_label` and
  `commits_window_label` removed; legend updated to match the shipped
  columns; header-fit / narrow-terminal / legend tests updated.

## [0.113.12] - 2026-07-29

### Changed

- **`dracon-sync repos` prints its legend under every table by
  default** (goal-list item, 2026-07-29). The legend text was rewritten
  to match the columns that actually ship in the v0.113.8 rich table
  (the 2026-07-08 text referenced removed columns — MOD, PUSH-TO,
  "Daemon =" — and the pointer line "run `repos --legend` when
  confused" didn't prevent operator confusion: an explanation you have
  to remember to ask for doesn't explain). Covers STATUS, ACTIVITY,
  A/B, PUSH, USED, COMMITS (1h/6h/24h), SIZE (white <1 GiB / 🟡 ≥1 GiB
  / 🔴 ≥2 GiB github limit), TOUCHED. Width-gated: suppressed on
  terminals < 120 cols (compact tier) rather than wrapping brokenly;
  `repos --legend` still prints it unconditionally on demand.

## [0.113.11] - 2026-07-29

### Added

- **Tip-keyed verdict cache for the push-path `github_pack_too_large`
  guard**. The verdict is fully determined by (pushed-branch tip, github
  tracking tips, limit) under the v0.113.10 delta semantics, so the
  cache key is resolved by reading ref files directly (loose refs,
  packed-refs, HEAD indirection, config-file remote scan) — a cache hit
  performs NO git subprocess and skips the `.git` dir walk. Previously
  every push cycle re-measured in full; an actively-committing repo
  with gitdir ≥ 2 GiB and an over-limit uncompressed delta would have
  paid a multi-second `pack-objects` run per cycle. Only clean
  determinations are cached (the conservative detached-HEAD/error
  fallback is never pinned behind an unmoved key), and caller-supplied
  precomputed sizes bypass the cache.

### Fixed

- **`release.sh` remote derivation + idempotency** (failed identically
  on v0.113.9 and v0.113.10). The github push remote is now derived
  from `remote.*.url` (new `scripts/resolve-github-remote.sh`) instead
  of the hardcoded name `github` — this repo names it `origin`. The
  CHANGELOG-close step is extracted to `scripts/close-changelog.py`
  and is idempotent (a re-run on an already-closed version leaves the
  file byte-identical; the v0.113.10 re-run duplicated the header).
  Steps 5/6 now tolerate the partial-failure re-run path: already-
  published crates.io version, existing tag, nothing-to-commit, and
  existing GitHub release are all "already done", not fatal errors.
  The script also prints the exact mirror-tag push commands
  (codeberg/gitlab) at the end — both prior releases forgot them.

## [0.113.10] - 2026-07-29

### Changed

- **`github_pack_too_large` measures the push delta, not the whole
  branch** (fixes the junk-runner-class false positive). The slow path
  now computes, per github-host remote, the objects the remote does not
  already have (`rev-list --objects <branch> --not <remote-tip>`), and
  when the uncompressed delta exceeds the 2 GiB limit it takes a
  compressed second chance: the same object set is streamed through
  `git pack-objects --stdout` and counted — github's limit applies to
  the compressed pack it receives. Compressible histories (junk-runner:
  3.79 GiB uncompressed whole-branch vs 14.77 MiB actual next-push pack)
  now clear correctly; incompressible over-limit deltas (CAG's PNGs)
  remain flagged. Safety degradations: missing/non-ancestor tracking
  tips and the no-github-remote case measure the whole branch
  (fresh-remote = whole branch ships); multiple github remotes take the
  worst case; measurement errors stay conservative. The `.git` < 2 GiB
  fast path is unchanged.

### Added

- **`auto_prune_stale_backup_branches`** (default `false`): opt-in
  janitor for stale daemon-created branches
  (`backup/pre-sync-largeblob-fix-*`, `daemon-standalone`) and orphaned
  remote-tracking refs (`refs/remotes/<removed-remote>/*`). A daily
  per-repo pass bundles all candidates into
  `<backup_dir>/auto-prune/`, verifies the bundle, deletes locally, and
  deletes remote copies whose tracking tips match the bundled local tip
  (never the remote's default-HEAD branch). The remote deletion injects
  `DRACON_ALLOW_REWRITE=1` into that single push command's environment —
  the sanctioned narrow exception to the no-auto-rewrite policy — and
  every deletion is `log_warn!`'d with repo, ref, tip, and bundle path
  so the journal remains the operator-review trail. Requires
  `backup_dir`.

## [0.113.9] - 2026-07-29

### v0.113.9 — 2026-07-29 — advisor-catch: SIZE color semantics + assert removal

Two follow-up fixes to v0.113.8 surfaced by the
post-release advisor review:

- **SIZE color threads `pack_too_large` explicitly** —
  `size_label(Option<u64>, bool)` now takes the same bool
  the daemon uses for PACK_SIZE_WARNING / CONCERN. Red iff
  `pack_too_large == true` (the actual github-rejection
  condition); yellow iff gitdir ≥ 1 GiB (capacity warning
  independent of push). **deathrun** (4.08 GiB gitdir but
  ✅ CLEAN) was the test case that exposed the bug: the
  original code colored it Red, contradicting its STATUS
  cell. Post-fix: Yellow. `RepoReportRow` gained a new
  `pack_too_large: bool` field.
- **Removed runtime `assert!` in `print_repos_rich_table`** —
  the column-set ≤ 165 cols invariant was enforced at
  runtime (panicking the process on forced-narrow layouts).
  The invariant is already pinned by the test
  `test_rich_table_fits_narrow_terminal`; runtime enforcement
  was the wrong layer. comfy-table's `Absolute(width)`
  degrades gracefully on narrow terminals.

`test_size_label_units_and_colors` rewritten to cover the
new signature including the deathrun-vs-junk-runner
color-distinction case. See `release-notes-v0.113.9.md`
for full source-change table, before/after fleet state,
and cross-references.

### v0.113.8 — 2026-07-29 — rich-table diagnostic columns

The `dracon-sync repos` rich-table default view dropped the
HINT prose column and gained 4 new diagnostic columns:

- **USED** — combined human + daemon activity tier
  (`🟢used` / `🟡mod` / `⚪idle` / `⚫cold`). Answers
  "which repos are used" at a glance.
- **COMMITS** — 1h/6h/24h commit split (`N/N/N` format).
  Reveals recent iteration cadence.
- **SIZE** — gitdir bytes in adaptive units (B → KiB → MiB
  → GiB), color-coded by github's 2 GiB pack-size threshold
  (red at ≥ 2 GiB, yellow at ≥ 1 GiB, white below).
- **TOUCHED** — last commit author + relative time
  (`DraconDev 14m`, `dracon 10 sec`).

The ACTIVITY column widened from 21 to 28 cols (now fits
`⏳ dirty 8m · 1 mod + 5 ut` without truncation). The rich
table grew from 7 to 10 columns; the minimum terminal width
bumped from 90 to 165 cols (operators on narrower terminals
route to the Compact tier automatically, unchanged from
v0.113.7).

Detail / "why is this row in this state?" moves to the
per-repo drill-down (`dracon-sync repos <name>` or
`--layout vertical`); the rich table surfaces *what* is
happening (use, growth, recency) and leaves the *why* for
follow-up.

6 new unit tests cover the 4 new helpers
(`used_label`, `commits_window_label`, `size_label`,
`touched_label`) + the rich-table layout invariants
(`test_rich_table_headers_fit_columns`,
`test_rich_table_fits_narrow_terminal`). Total daemon
test count: 854 (was 854 in v0.113.7; the new tests
added 6 net new).

See `release-notes-v0.113.8.md` for full source-change
table, before/after fleet state, and trade-off analysis.

## [0.113.5] - 2026-07-27

### v0.113.7 — 2026-07-28 — concern-retry-softening: auto-mirror eager-create fix

Addresses the concern-repair `create_private_remote` eagerness
gap: pre-fix, the daemon's auto-repair concern path forked an
offline mirror on the FIRST invocation of `handle_no_origin`
whenever `has_origin` was false — even on a transient SSH/DNS
hiccup or for a repo that was previously pushed. Post-fix:

- **3x retry with 5s delay** before declaring origin gone
  (`probe_any_remote_reachable` in `src/report.rs`, runs
  `git ls-remote <name> HEAD` per configured remote; definitive
  not-found answers count as "reachable but missing" so the
  probe does not hang on a configured-but-empty forge).
- **Gone-since ledger** (`<policy_dir>/origin-gone-ledger.tsv`):
  records the first observed unreachable failure; cleared when
  the next invocation succeeds. The mirror-create gate is open
  only when the elapsed window exceeds the
  `CREATE_MIRROR_GONE_THRESHOLD_SECS = 900` (15 min).
- **"Never pushed" guard** (`ever_pushed`): the gate stays
  closed even after 15 min if the checkout has any
  `refs/remotes/<name>/*` entry — if the operator ever pushed,
  the current missing-origin is transient by definition.
- **Pure decision helper** (`decide_create_mirror` +
  `CreateMirrorDecision` enum, both `pub(crate)`) extracted for
  regression-testing without network probes.
- **Two new regression tests** (`concerns_retry_softening`,
  `concerns_retry_softening_really_gone`) cover the 5+ boolean
  input combinations and the 900-sec threshold boundary.
- **Log distinction**: `transient ssh hiccup — will retry`
  (probe inconclusive, ever-pushed, or gone < 15 min) vs
  `origin gone > 15min AND never pushed — creating offline
  mirror`. Both also go through `log_incident` for the
  ledger audit trail.

**Honest framing**: the 73-minute browser-extensions-shared
stall from 2026-07-27 was the SYNC-M3 issue, closed in
v0.113.5 (the `should_push = ahead > 0 || upstream_ref_missing`
gate; `git log empty..tag-sha` for an unreachable origin no
longer pushes). This v0.113.7 release closes the distinct
`create_private_remote` eagerness gap — a real but separate
soft-spot, located in the `handle_no_origin` concern-repair
path rather than the daemon's per-cycle sync loop.

### v0.113.7 — 2026-07-28 — pack-size-concern: silent-skip → ❌ CONCERN

Surfaces the github-push-permanently-skipped class as a
visible CONCERN in the `repos` table (was a buried HINT with
a `🔄 ACTIVE` row). Pre-fix, a repo whose pushable branch
exceeded GitHub's 2 GiB pack limit emitted only a HINT like
`.git exceeds 2 GB (github limit) — may fail to push to
github` while the daemon's push path was silently skipping
GitHub — and the row's STATUS cell stayed at `🔄 ACTIVE`. The
operator had to read journalctl to learn the push was being
skipped. Post-fix:

- **CONCERN reclassification** (production call site at
  `src/report.rs:3157`, helper `pack_too_large_forces_concern`
  at `src/report.rs:1693`, both `pub(crate)`). When
  `github_pack_too_large.0` is true, the row is now classified
  as `❌ CONCERN` (not `🔄 ACTIVE`). The helper is a pure
  function so the regression test does not have to spin up a
  whole `RepoReportRow` (same pattern as M1/M2/M4 helper
  extraction: `daemon.rs:72`, `sync.rs:3652`, `daemon.rs:124`).
- **HINT text updated** (`src/report.rs:2100`): the misleading
  "may fail to push to github" phrasing became "github push is
  skipped; shrink history or migrate assets to OVH". The hint
  tells the operator (a) the push is permanently skipped, and
  (b) the two available remediations.
- **Auto-repair no-op** (`src/report.rs:6417`, the
  `run_repair_concerns` loop): when the `PACK_SIZE_WARNING`
  flag is present, the auto-repair short-circuits with
  `⏭️ skipping auto-repair: github push is permanently
  skipped (pushable branch > 2 GiB). Operator action
  required.` Without this guard, the new CONCERN would invoke
  every handler in the loop (`handle_no_origin`,
  `handle_no_upstream`, `handle_behind`, etc.) and silently
  fail every sync cycle, producing journalctl noise.
- **One new regression test** (`test_pack_too_large_forces_concern`):
  pins the helper's 4-case boolean matrix (true with size,
  true without size, false with size, false without size).

**Live evidence**: `capture-anime-girls` (CAG) — pushable
branch 2.37 GiB, was at `🔄 ACTIVE` with the HINT buried in
journalctl. Post-deploy, the row shows `❌ CONCERN` with the
updated HINT and the daemon's `auto_repair_concerns` cycle
no longer iterates past it.

**Investigation**: `docs/design/cag-github-push-block-2026-07-28.md`
(the github-side remediation is still operator's call: orphan
cutover vs OVH migration vs filter-repo).

**Design doc**: `docs/design/pack-size-concern-2026-07-28.md`.

**Test count**: 1158 → 1159 (1 new). Clippy + deny clean.

### v0.113.6 — 2026-07-28 — completes v0.113.5: M4 trailing-drain unification

The published `v0.113.5` tag was created on a doc-only commit
before the M4 helper (`apply_outcome`) was actually added to source.
This release re-tags the M4-complete state under a new tag (no tag
rewriting, AGENTS.md "no force-push anywhere" honored).

- **SYNC-M4 — main apply phase vs trailing-drain symmetry** (helper
  `apply_outcome` at `daemon.rs:124`, `ApplyOutcome` enum at
  `daemon.rs:95`, call sites at `daemon.rs:4261` and `daemon.rs:4424`).
  Pre-fix the main apply phase and the trailing-drain path each had
  their own `match sync_res { ... }` block — nearly identical, but
  with two divergence bugs the audit caught. First, trailing-drain
  `NothingToDo` did nothing (no activity.remove / failure_count
  reset, leaking entries across cycles). Second, trailing-drain
  `Synced` did not call `stuck_push_repos.remove + save` (ledger
  would stay stale until a main-phase success). Post-fix, both
  phases route through the single `apply_outcome` function; the
  `is_late: bool` parameter toggles the log suffix only — outcome
  classification and side effects are structurally identical.
  `RepoActivity` was promoted to `pub(crate)` so the helper can
  take `&mut RepoActivity` (still crate-private, not exposed to
  downstream crates). Regression test
  `test_m4_helper_structurally_unified` drives each `SyncOutcome`
  variant through the helper and pins the
  `ApplyOutcome::Success / Blocked / BackstopSkipped / Failure`
  classification matrix plus the side-effect contracts.

- **Release-notes correction**: `release-notes-v0.113.5.md` line
  refs and the test-count claim (`851 passed`) were written before
  the M4 fix landed in source. The corrected posture (matching
  this release) is `852 passed` (the M4 regression test was added
  during this session), with M1/M2/M3 line refs as published.

### v0.113.5 — 2026-07-27 — MEDIUM-finding remediation batch (M1-M4)

Closes the 4 still-open SYNC MEDIUMs from `AUDIT_FULL_2026-07-26.md`:

- **SYNC-M1 — `detached_discard` keyed per-task-generation, not
  per-repo** (`daemon.rs:4176-4196`, helper
  `should_discard_stale_detached_result` at line 65). Pre-fix the
  `HashSet<PathBuf>` discarded whichever future result arrived
  first, inverting outcome depending on completion order. Post-fix
  `HashMap<PathBuf, u64>` stores the wedged generation; only a
  result whose generation matches is dropped. `SyncTrioJoin` tuple
  extended 3 → 4 elements (added `u64` generation); per-repo
  `dispatch_gen` counter bumped on every dispatch.
- **SYNC-M2 — filter-only early return drops injected stale-gitlink
  entries** (`sync.rs:4216` plus helper
  `should_short_circuit_filter_only` at `sync.rs:3989`). The
  short-circuit now also requires `stale_gitlink_injected == false`;
  if the gitlink-injection step ran, the rest of the apply phase
  continues and the parent gitlinks converge.
- **SYNC-M3 — v0.113.1 FilterOnly `handle_ahead_push` flips benign
  repo to PushFailed / stuck-ledger exhaustion** (`sync.rs:4214`).
  Removed the `|| !branch_has_upstream` clause from `should_push`.
  Pre-fix, mirror-only repos with no upstream configured had
  `should_push=true` forever; every 300s stage cooldown cycle issued
  a real push attempt that could write to the stuck ledger.
  Observed live on browser-extensions-shared (73-minute stall on
  2026-07-27 after a transient ssh hiccup). Post-fix `should_push =
  ahead > 0 || upstream_ref_missing`: push only when there is
  positive evidence of unpushed work (the v0.112.30 bootstrap-push
  behavior is preserved via the `upstream_ref_missing` arm).
- **SYNC-M4 — main apply phase vs trailing-drain asymmetry**
  (`daemon.rs:2641-2799`, helper closure `apply_outcome` inside
  `run_daemon` returning the closure-local `ApplyOutcome` enum).
  Pre-fix, the two phases each had their own `match sync_res { ... }`
  block; trailing-drain `NothingToDo` did nothing (leaking activity
  entries across cycles) and `Synced` did not clear the
  stuck-ledger. Post-fix both phases route through the single
  `apply_outcome` closure; divergence is structurally impossible.

Also closed 14 unrelated pre-existing baseline clippy warnings
(`int_plus_one`, `bool_assert_comparison`, `cmp_owned`,
`useless_conversion`, `unused_variables`, `useless_vec`,
`unnecessary_get_then_check`, `cloned_ref_to_slice_refs`) so
`cargo clippy --workspace --locked --all-targets -- -D warnings`
is clean again at the workspace root.

See `release-notes-v0.113.5.md` for the audit cross-references and
operator notes. Regression tests: `test_m1_*`, `test_m2_*`,
`test_m3_*`, `test_m4_*` in `daemon.rs` and `sync.rs`.

## [0.113.4] - 2026-07-26

### v0.113.4 — 2026-07-26 — full-audit remediation batch 4 (visibility + standard_files)

- **SYNC-H4 — visibility cache-poison on transient gh failure**:
  `sync_mirror_visibility` used the bool `get_github_visibility`
  (safe-default `true` on ANY failure) and unconditionally wrote the
  visibility cache "even on partial failures" — violating the
  `get_github_visibility_opt` cache-poison invariant. A network
  hiccup / auth expiry / rate limit flipped PUBLIC mirrors to
  private (an uncommanded remote state change) and poisoned the
  cache for 24h, gating the codeberg-public-only push path off.
  Now uses `_opt` and skips BOTH the mirror flips AND the cache
  write when visibility is unknown. The test that encoded the buggy
  contract was rewritten to assert the new one.
- **SYNC-H5 — `standard_files` source path traversal**: the target
  got full component validation but the source only an `is_absolute`
  check on the RAW string — and tilde expansion happened AFTER
  validation, so `source = "~/.ssh/id_rsa"` or `../../etc/passwd`
  passed. Worse, the daemon's execution path never calls
  `validate_config` at all. A config typo or write to the policy
  file was a read-anywhere → publish-everywhere primitive under the
  daemon's UID (copied into every watched repo, auto-committed,
  auto-pushed to public forges). New shared
  `is_safe_standard_file_path` (no absolute, no `..`; `~/...` still
  allowed) enforced BOTH by `validate_config` AND at the point of
  use in `ensure_standard_files` (skip + warn). Regression tests
  added.

## [0.113.3] - 2026-07-26

### v0.113.3 — 2026-07-26 — full-audit remediation batch 3 (auto-repair path)

Remediation batch 3 of `AUDIT_FULL_2026-07-26.md`. Investigation first:
the SYNC-H6 repair path DID fire in the fleet (dracon-platform,
2026-07-15 02:02 — a `backup/pre-sync-largeblob-fix-*` branch exists
that post-dates the 2026-06-30 audit's "zero backup branches" claim),
but the feared self-undo did NOT materialize: no merges in the window,
no blobs >6 MiB in main's history today. The backup branch tip points
at a commit in main's first-parent history (unrewritten), so the
filter-repo either no-op'd or never ran; the code path is live though,
and its failure mode (verified by reproduction in the audit) is
unacceptable. Fixes:

- **SYNC-H6 — `rewrite_ahead_paths` destroyed its own backup, deleted
  `origin`, and reported real rewrites as no-ops** (empirically
  reproduced in the audit): `git filter-repo --invert-paths --force`
  rewrites ALL refs — the `backup/pre-sync-*` branch created before
  the rewrite preserved nothing; backup-tree vs HEAD-tree were
  therefore ALWAYS equal, so the F31 no-op check deleted the backup
  and returned `Ok(None)` for REAL rewrites → the caller never
  pushed; and filter-repo deletes the `origin` remote, so the next
  cycle's auto-pull-on-reject would merge the PRE-REWRITE history
  back in (the >100 MiB blob returns to local history and is pushed
  to all mirrors — the repair silently un-doing itself). Now:
  (1) the backup is a `git bundle` FILE in the gitdir — not a ref,
  so the rewrite cannot touch it; (2) filter-repo runs with
  `--refs HEAD` (only the current branch is rewritten); (3) the
  no-op check compares pre/post-rewrite HEAD SHAS; (4) the origin
  URL and upstream sha are captured BEFORE the rewrite, origin is
  re-added afterwards, and the caller force-pushes origin + mirrors
  with `--force-with-lease=<ref>:<pre-rewrite-upstream-sha>` via the
  new `force_push_after_rewrite` (a diverged remote fails the lease
  and is logged, never clobbered). New regression test:
  real-rewrite → Some(outcome), bundle contains pre-HEAD, origin
  preserved, lease captured, side branches untouched.
- **M7 — auto-pull-retry hazards** (folded in, same function
  cluster): `git pull --no-rebase origin HEAD` pulled the remote's
  DEFAULT branch (not necessarily the branch being pushed), could
  open `$EDITOR` on a tty (`dracon-sync once` hanging in vim), and
  left the repo in MERGING state on conflict. Now pulls the explicit
  `refs/heads/<branch>`, passes `--no-edit`, and runs
  `git merge --abort` on failure.

## [0.113.2] - 2026-07-26

### v0.113.2 — 2026-07-26 — full-audit remediation batch 1 (4 HIGH fixes)

Remediation batch 1 of `AUDIT_FULL_2026-07-26.md` (13 HIGH findings
fleet-audit; every HIGH independently verified against code, two
empirically reproduced). Fixes:

- **SYNC-H8 — conflict-state detection was a no-op for nested
  submodules** (all 10 nested game repos):
  `is_merge_in_progress` / `is_rebase_in_progress` /
  `is_cherry_pick_in_progress` probed `<repo>/.git/MERGE_HEAD` etc.,
  but for the canonical nested-on-`main` submodule layout `<repo>/.git`
  is a FILE (gitdir pointer) — ENOTDIR, always false. The daemon could
  `git add -A` through an operator's in-progress conflicted merge,
  silently "resolving" conflicts with markers and auto-pushing them to
  all forges. All three helpers now resolve the real gitdir via
  `path_gitdir()` (same fix class as the v0.112.33 IndexLock fix).
  Regression tests: gitfile + plain layouts.
- **SYNC-H2 — auto-commit backstop was self-defeating**: it returned
  `NothingToDo`, which the daemon apply phase treats as success —
  removing the activity entry and wiping `ahead_since`, the very signal
  `is_backstop_active` needs. The backstop disarmed after ONE skipped
  dispatch and the daemon re-committed the next cycle; additionally the
  early return suppressed the push that would have drained the backlog.
  The backstop now calls `handle_ahead_push` first (draining ahead<N is
  the fastest way out of the state) and returns the new
  `SyncOutcome::BackstopSkipped`, which retains the activity entry, is
  excluded from failure accounting, applies a 60s cooldown, and does
  not feed the sustained-blocked notification machinery.
- **SYNC-H3 — `maybe_auto_gc` blocked a tokio worker with no timeout
  and ran before the conflict check**: v0.113.0 used synchronous
  `std::process::Command::output()` for `git gc --prune=now` — a
  multi-GiB gc pinned a worker for minutes, the wedge valve could
  re-dispatch the repo while the old gc was still running, and
  `--prune=now` (no mtime grace) racing any concurrent writer is the
  classic prune race against in-flight object writes. Now: runs AFTER
  `check_conflict_state`, async bounded via `run_git_with_timeout`
  (600s, kill-on-timeout) using the shared git builder (honors
  `DRACON_SYNC_GIT_BIN`), plain `git gc` (2-week prune grace retained —
  stale tmp_pack_* files, the actual incident driver, are removed by gc
  regardless), plus a per-repo 1h attempt cooldown so a failing gc
  doesn't re-run every cycle.
- **SYNC-H1 — quiet-daemon permanent wedge**: the detached-task
  registry drain and the 15-minute wedged-task valve lived inside
  `if !to_sync.is_empty()`. A repo whose task outlived the trailing
  deadline stayed in `in_flight`; with no other repo dispatching
  (overnight, single active repo) the whole block was skipped every
  cycle — the finished/wedged task was never applied, the valve never
  fired, and `repos` reported the repo as actively-processing forever
  (false-healthy), re-opening the 2026-06-15 permanent-skip class. The
  gate now also opens when the detached registry is non-empty; in that
  quiet-maintenance mode the trailing drain runs with a ZERO deadline
  (poll-only: finished tasks applied, running ones not awaited) so
  cycle responsiveness is unchanged.
- **SYNC-H7 — `detect_large_blobs_ahead` pipe deadlock** (fixed ahead
  of its scheduled batch): cat-file's stdin pipe was filled BEFORE
  `wait_with_output()` started draining stdout — with ~4000 objects
  ahead the 64 KiB stdout pipe fills, cat-file stops reading stdin, and
  the parent's `write_all` blocks forever (uncancellable spawn_blocking
  thread + leaked child every repair cycle), leaving the 100 MiB blob
  guard silently disabled via `.unwrap_or_default()`. cat-file stdin is
  now fed from a temp FILE (std-only, Drop-guard cleanup) — no pipe, no
  deadlock. (Initial patch contributed by an audit subagent; repaired
  here to drop the dev-only `tempfile` dependency and a borrow error.)

## [0.113.1] - 2026-07-26

### v0.113.1 — 2026-07-26 — FilterOnly push starvation fix + stale upstream refresh

**Filter-only dirty no longer starves pending pushes.** The
`filter_only_cleared` early-return ran BEFORE the push phase: a repo
whose only dirty entries are filter noise (junk-runner's tracked +
gitignored `.pi-glla/active.jsonl` heartbeat, rewritten every ~15s by
its loop agent) returned `FilterOnly` every cycle, the 300s stage
cooldown silenced it, and the push phase was never reached —
already-committed work piled up unpushed indefinitely (junk-runner:
**19 commits, 10h of silent starvation** while the report showed
"pushing 240m"). Now the FilterOnly path runs `handle_ahead_push`
first (a cheap local no-op when there is genuinely nothing to push).

**Stale upstream tracking refs converge after a successful push.**
The daemon pushes to named mirror remotes; when `origin` shares a
URL with one of them (junk-runner: origin = gitlab), the push never
updates `refs/remotes/origin/main`, so libgit2 reported ahead>0
forever and the report lied ("pushing 240m" with the push long
done). `refresh_stale_upstream_ref` runs a bounded `git fetch
<upstream-remote>` after a successful push, but only when the
tracking ref actually disagrees with HEAD (zero network cost in the
common converged case).

### v0.113.0 — 2026-07-25 — auto-gc garbage knob + gitlab auto-protect on create

**`auto_gc_garbage_threshold_bytes`** (default 2 GiB, 0 disables): when a
repo's dangling-object garbage (`count-objects` `size-garbage` — the
tmp_pack_* debris of interrupted pushes) exceeds the threshold, the daemon
runs `git gc --prune=now` itself. Root-cause fix for the recurring `.git`
bloat incidents (hegemon 4.9 GiB, dracon-platform 37 GiB) that previously
needed manual gc and tripped the GitHub 2 GiB pack guard.

**gitlab branch protection on auto-create**: `create_repo_on_gitlab` now
immediately protects `main` (maintainers push, `allow_force_push=false`),
and re-ensures it on the already-exists path. Without this, the
2026-07-25 fleet protection sweep (19 branches) would silently regress
with every new auto-created repo.

**Note**: the no-history-rewrite hook enforcement designed for this
release moved to **dracon-warden 0.113.0** — warden owns the hook layer
fleet-wide via global `core.hooksPath` + `init.templateDir`; a second
installer in dracon-sync would have ping-ponged ownership every cycle.

### v0.112.42 — 2026-07-25 — `repos` cold-run perf (TTL 30s→1h) + KiB unit fix

**Perf**: `REPO_SIZE_CACHE_TTL_SECS` 30 → 3600. The 30s TTL meant every
`repos` run more than 30s after the last paid the full cold path
(count-objects + pack-check + missing-objects probe × 35 repos) —
measured 6.9–17.6s. Sizes and object corruption don't need 30s
freshness; the gitdir-mtime signature still invalidates post-TTL, and
the PUSH path measures fresh (`github_pack_too_large(repo, None)` in
sync.rs), so push-time 2 GiB accuracy is unaffected. Measured: every
run within the TTL is now ~0.98s (was 1s only within 30s).

**Correctness**: `measure_git_size_via_count_objects` treated
`git count-objects -v` output as **bytes** — git reports **KiB**. Every
repo looked 1024× smaller, which silently disabled
`github_pack_too_large`'s 2 GiB fast-path guard since v0.112.40
(dracon-platform's 11.4 GiB pack read as 0.011 GB). Fixed (×1024 on
parse). Verified no push-behavior flip: dracon-platform's pushable
bytes = 1.49 GiB < 2 GiB, all other repos far below.

### v0.112.41 — 2026-07-25 — daemon-mode GIT_SSH_COMMAND (systemd 258.7 userns ssh fix)

**Fix: every CLI fetch/pull from the daemon failed with `Bad owner or permissions on /nix/store/.../20-systemd-ssh-proxy.conf`.**

Root cause: the systemd 258.7 user-service sandbox (`ProtectSystem=strict`, `ProtectHome=read-only`, `PrivateTmp`) now runs the daemon inside a **user namespace** where root-owned files appear as `nobody(65534)`. OpenSSH's `secure_filename()` rejects any config path component not owned by euid or uid 0, so the `/etc/ssh/ssh_config` system Include of systemd's nix-store `ssh_config.d` file failed the check — breaking plain-ssh `git fetch`/`git pull` from the daemon while pushes (which already set `GIT_SSH_COMMAND` with the `-F ~/.dracon/secrets/ssh/config` hardened config) kept working. Reproduced deterministically via `systemd-run --user -p ProtectHome=read-only ssh -G ...`.

Fix: daemon mode now sets `GIT_SSH_COMMAND` process-wide (only if not already set) to the same `git_ssh_hardening()` value pushes use, so dracon-git's CLI-first `fetch()`/`pull_merge()`/`pull_rebase()` subprocesses inherit it. See `docs/design/incident-amend-race-and-trust-2026-07-25.md`.

Ships together with **dracon-git v94.7.2** (`[patch.crates-io]` tag bump): git2 0.21 changed `default = []`, so the bare `git2 = "0.21"` built libgit2 with NO ssh/https transports — the libgit2 fetch/pull fallback always failed with `unsupported URL protocol; class=Net (12)`, masking the real CLI error above. v94.7.2 enables the `ssh`/`https` features and adds `ssh_cred()`: probe `SSH_AUTH_SOCK` eagerly (the agent failure is lazy — a naive `.or_else()` never fires) and fall back to `~/.ssh/id_ed25519|id_rsa|id_ecdsa`, mirroring CLI ssh `IdentityFile` behavior. Required because the daemon runs with no `SSH_AUTH_SOCK`.

### v0.112.40 — 2026-07-24 — `repos` perf fix (count-objects fast path + 30s cache TTL)

**Two-part fix for the `dracon-sync repos` 4-12s slowness during active daemon work.**

1. **Fast-path size probe** (`report.rs`): replaced `du -sb` (200ms+ per multi-GiB gitdir) with `git count-objects -v` parsed for `size + size-pack + size-garbage` (~10ms per gitdir — 17× speedup on 54 GiB gitdirs). `du -sb` retained as fallback for `count-objects` failures. Semantically tighter: the new number is **reachable object bytes** (what would actually ship to a remote, plus orphaned tmp_pack_* bloat) rather than total gitdir tree bytes (which included logs/refs/config). This means `github_pack_too_large`'s fast-path precondition (`if size < 2 GiB, skip slow path`) is now correct — previously a repo with 20 GiB of unreachable garbage could falsely trigger the slow path.
2. **30s cache TTL**: the size+pack cache (`repos-size-cache.json`) now records `cached_at_secs` alongside the gitdir mtime signature. The lookup honors entries within `REPO_SIZE_CACHE_TTL_SECS = 30` **regardless of gitdir mtime** — the daemon's constant commits/fetches bump the mtime but the cache is still valid for 30s. Old cache files (`cached_at_secs: None`) load successfully via `#[serde(default)]` and force one recompute, then start honoring the TTL.

**CRITICAL FIX (R2)**: the initial TTL implementation required `sig matches AND fresh` — which meant the TTL never fired because the daemon's gitdir mtime updates always invalidated the sig before the TTL could help. The corrected logic drops the sig check for fresh entries: if the cache was written within 30s, we serve it regardless of whether the daemon has since bumped the gitdir mtime. This was the difference between 6-7s per repo (`probe_missing_objects` running on every cache miss) and <1s per repo (cache hit).

**Measured impact** (live CLI, 34 repos, daemon actively committing):

| Scenario | v0.112.39 | v0.112.40 | Δ |
|---|---|---|---|
| Steady-state (no daemon activity) | 1.3s | 1.0s | 1.3× |
| Active daemon (back-to-back calls) | 1.3s–11.8s | 1.0s–4.1s | up to 3× |
| Cache miss (every gitdir changed) | ~10s | ~10s | flat — floor is libgit2 working-tree walk |

**Side effect (operator-visible):** the new `count-objects` measurement surfaces dangling tmp_pack_* files that were previously invisible to `du`. The fleet-wide scan in this release found ~50 GiB of orphaned tmp_pack_* files in `dracon-platform/.git/` (10 files, 30 GiB) and `hegemon` gitdir (9 files, 19 GiB). Running `git gc --prune=now` on those two repos freed 50 GiB. The repo sizes shown via `count-objects` are now ~3 orders of magnitude smaller for those repos (20.4 GiB → 19 MiB for hegemon; 54 GiB → 12 MiB for dracon-platform) because the orphaned objects are now `size-garbage` rather than masquerading as reachable.

**Tests:** 829 daemon tests pass (+4 new: cache round-trip with `cached_at_secs`, count-objects fast path, fallback chain, missing-repo returns None). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

See `docs/design/repos-perf-fix-v0.112.40-2026-07-24.md` for the full investigation, measurements, and design rationale.

### v0.112.39 — 2026-07-23 — deathrun size fix (orphan cutover) + BROKEN_HISTORY detection + frame-dump prevention

**deathrun fix + prevention, with an important diagnosis correction.**

1. **deathrun orphan cutover**: pushable branch was 2.85 GiB (audit-screenshot churn — `docs/audit-browser-v3` alone 1.5 GiB/4311 files, `.pi/chrome-screenshots` 585 MB), tripping github's 2 GiB pack limit. Orphan-cutovered to a clean root (`a77d795b rebirth`, 2388 files, 261 MB), force-pushed to gitlab (unprotect/push/re-protect) and github (`--force-with-lease=main`). **github accepted the push** — pushes resumed after days of the guard skipping it. All 3 forges + local at `036dedd8`, parent gitlink converged, `🟢 synced · healthy`.
2. **BROKEN_HISTORY detection** (`report.rs`): `probe_missing_objects` (with a path-strip fix) + a `BROKEN_HISTORY:N` state flag → CONCERN with hint "history damaged (N objects missing) — fresh clones fail; needs clone-from-forge or orphan cutover". Cached 24h alongside the size probe (`CachedRepoSize.missing_objects`).
3. **Frame-dump prevention** (`dracon-warden.toml`): `hygiene_patterns` now ignores `**/.pi/chrome-screenshots/` and `**/audit-*/screenshots/` fleet-wide (audit `.md` REPORTS still committed). AGENTS.md commit-all policy documents the exception (regeneratable frame dumps are valid to regenerate, wrong to keep forever). Same anti-rebloat class as hegemon's `**/.state-recon/**`.
4. **Auto-repair pre-flight** (`rewrite_ahead_paths`): refuses to rewrite a damaged gitdir (missing objects) with an alert instead of writing broken history.

**DIAGNOSIS CORRECTION**: the initial "2092 missing objects / broken history on both sides" was a **probe bug** — `git rev-list --objects` appends paths to blob/tree lines (`<sha> <path>`) and `cat-file` mis-parses them as "missing". The corrected probe (strips paths first) shows **0 missing objects everywhere**; deathrun was **fat, not broken**, and the auto-repair largeblob rewrites did NOT break history. The orphan cutover was still the right fix for the real size problem. See `docs/design/audit-screenshot-bloat-deathrun-2026-07-23.md`.

**Tests:** 825 daemon tests pass. `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.38 — 2026-07-22 — rich table default + per-repo detail

**Operator-requested UX reshape of `repos`:**

1. **New default view**: plain `dracon-sync repos` (at <242 cols) now shows a rich 7-column table (`# · STATUS · REPO · ACTIVITY · A/B · PUSH · HINT`) instead of the verbose per-repo block view. ACTIVITY includes dirty counts inline (`⏳ dirty 1d · 101 stg + 2 ut`); **A/B is the ahead/behind column** (`↑N` unpushed = data at risk, `↓N` upstream drift, `↑N ↓M` both, `—` in sync — the most important missing field); PUSH is the dedicated push-state cell (✅ OK / 🟣 PENDING / 🛑 STUCK / ❌ FAIL); branch is folded into REPO only when ≠ main (`darklord⚡master`). Sorted by severity. At ≥140 cols a PUBLISH column is added.
2. **Per-repo detail**: `dracon-sync repos <name>` (e.g. `repos darklord`) shows the full detailed block for ONE repo (branch, publish, changes, ahead/behind, push-to, push, last commit, pushed, activity, state, hint) — the "run details on a certain repo" path. Exit 2 on unknown basename or ambiguity.
3. The old block view remains available via `--layout vertical`; `-s/--summary` (3-col glance) and `--layout compact/full` (detailed tables at 242+/315+ cols) are unchanged.

New `LayoutTier::Rich` variant + `print_repos_rich_table`; `choose_layout_tier` returns Rich for <242.

**Tests:** 825 daemon tests pass (2 tier tests updated to the new default). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.37 — 2026-07-22 — desktop notifications for sustained problem states

**Operator-requested.** Two new sustained-state desktop notifications (`notify-rust`, Critical urgency, throttled to 30 min via the v0.112.31 expiring throttle) closing the gaps from the darklord and F0.2 incidents:

1. **Blocked >30 min**: a repo continuously blocked by a needs-human guard (merge/rebase in progress, commit-time ownership check) now fires a desktop notification after 30 continuous minutes. The darklord M10 block sat for ~a day with zero desktop notifications. New `blocked_since` field on `RepoActivity` (set on `SyncOutcome::Blocked`, cleared on any non-Blocked outcome).
2. **Unowned >15 min**: a repo continuously skipped by the ownership guard now notifies after 15 minutes with a pointer to `dracon-sync ownership --explain`. The F0.2 incident (daemon's own repo unowned for 25 minutes) had no operator signal beyond the journal. New `unowned_since` field (set in the ownership-skip branch, cleared when owned).

Also extracted `sustained_threshold_met` (unit-tested) shared by all four sustained checks (ahead/behind/blocked/unowned).

**Tests:** 825 daemon tests pass (+1). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.36 — 2026-07-22 — M10 guard honors ownership overrides + WARN width fix

1. **darklord WARN (operator-reported)**: the v0.112.33 M10 pre-commit identity guard used a raw trusted-list check and blocked darklord's deliberate per-repo identity (`darklord-dev <darklord@dracon.local`) despite its `owned = true` override — 101 staged files sat for a day, journal warning every ~50s. `commit_allowed_by_ownership` now accepts `owned = true` in `.dracon/dracon-sync.toml` (operator-blessed) OR an identity in the trusted lists (the F0.1 `test@test` case still blocks). It does NOT re-adjudicate origin trust (the loop's ownership gate already did). `Blocked` outcomes now cool the repo down 300s (was ~50s retry churn). 3 new tests; darklord's 101 files committed on deploy.
2. **darklord row visual drift (operator-reported)**: the WARN status cell used ⚠️ (U+26A0) — `unicode-width` counts it 1 but terminals render it 2 cells, so every WARN row's separators drifted one column right of the table frame. Replaced with 🟡 (yellow circle, width 2 = rendered 2, matching the 🟢⚪⚫🟣 activity-dot family) in the STATUS cell and the tally line.

**Tests:** 824 daemon tests pass (+3). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.35 — 2026-07-22 — activity-label date parser fix

- **Repos with commits older than ~2 weeks lost their activity indicator** in the `repos` WHAT cell (spotted live on `DraconDev`: last commit "4 weeks ago" rendered as a bare "healthy" with no `⚫ cold` prefix). `activity_label` used a unit-limited duplicate (`parse_relative_minutes_to_u64`) of the report's full `parse_relative_minutes` — it handled only seconds/minutes/hours/days. It now delegates to the complete, already-tested parser. Verified live: `DraconDev` shows `⚫ cold 28d · healthy`. Regression test: `test_parse_relative_minutes_to_u64_handles_weeks_months_years`.

**Tests:** 821 daemon tests pass (+1). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.34 — 2026-07-22 — excluded-path semantics preserve edits (F1.16)

**Operator-visible change (operator-approved, from `AUDIT_FULL_2026-07-21.md`):**

- **`auto_commit_exclude_patterns` no longer deletes your edits.** After each commit, the daemon UNSTAGES excluded files (so its own `git add -A` doesn't sweep them into your next manual commit) but **preserves their worktree content** — your edits to excluded files stay on disk as modified-unstaged. Previously `restore_excluded_paths` ran `git restore --staged --worktree`, silently deleting uncommitted edits to excluded files after every commit (audit F1.16). Operators who WANT hygiene enforcement ("these files must always equal HEAD") opt in per-repo with `revert_excluded_to_head = true` in `.dracon/dracon-sync.toml`. 2 regression tests (default preserves, opt-in reverts). Documented in AGENTS.md.

**Tests:** 820 daemon tests pass (+2). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.33 — 2026-07-21 — audit MEDIUM sweep (M2-M28 daemon/git/policy + M10)

**Operator-visible changes (from `AUDIT_FULL_2026-07-21.md`):**

1. **Daemon state machines (M2-M9)**: auto-create stops re-checking confirmed repos (forge_confirmed terminal state); empty-repo bootstrap cools down 60s on nothing-to-stage and sweeps operator-staged oversized/excluded files before the root commit; MAX_FAILURES no longer abandons repos forever (15-min backoff + re-probe + notification) and merge-in-progress (`Blocked`) no longer counts toward the budget; an origin push failure no longer starves github/gitlab/codeberg mirror pushes for the cycle; push-timeout scaling works for mirror-only and non-main repos (dynamic `count_ahead_commits`); SIGHUP clears all cooldown maps; the trailing-drain timeout no longer causes duplicate concurrent sync_repo (detached-task registry + 15-min wedged valve); filter-noisy repos get a real 300s stage cooldown (`SyncOutcome::FilterOnly`).
2. **Git layer (M11-M19)**: startup repair now fixes the CHECKED-OUT branch's gone upstream; the filter-branch fallback actually works (argv rebuilt); 7 git call sites now check exit codes (`std_git_checked`) — critically `consolidate_to_main` no longer deletes master on a failed checkout; `remote_repo_exists` distinguishes missing from network-down (tri-state + session cache); deleted forge repos fail fast (permanent push rejection class) instead of retrying forever; IndexLock works on submodules (real gitdir); non-ASCII filenames no longer dropped from diffs (`-z` parsing + exit propagation); `remove_stale_remotes` preserves operator-added remotes (`dracon.managed-*` marker scoping); `is_safe_git_path` rejects `..` at any depth.
3. **Policy/visibility (M20-M28)**: `config validate` now prints warnings and detects top-level fields silently absorbed into the last `[[table]]` entry (live-verified on the operator's own `standard_files_auto`); `expand_tilde("~/x")` resolves to `$HOME/x` (was filesystem root); the visibility cache is only written when the github leg succeeds (a failed `make-public` can't open the codeberg gate for a still-private repo); `make-public`/`make-private` detects basename ambiguity and prints the resolved path; `refresh-visibility` counts gh failures as errors instead of poisoning the cache to private; `parse_github_owner_repo` is host-verified (gitlab/codeberg origins no longer queried as github); `.env`-file secrets get the F52 control-char refusal (curl header injection); exclude patterns like `reports/kdp-live-*.md` work (were silently dead) and `**/tmp/**` no longer excludes `tmpl/` paths (segment-exact matching).
4. **M10 (F0.3)**: the daemon verifies the committer identity (user.email + user.name) is in the trusted lists BEFORE auto-committing — the F0.1 post-hoc lockout is now a pre-commit guard.

**Tests:** 818 daemon tests pass (+21). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.31 — 2026-07-21 — audit HIGH batch: failure-visibility + policy-enforcement

**Operator-visible changes (8 fixes from `AUDIT_FULL_2026-07-21.md`):**

1. **Push failure is no longer reported as `🔁 synced`** (H3/F1.3). New `SyncOutcome::PushFailed`; the apply phase counts the failure (no synced log, `failure_count` increments). A mirror-leg failure (origin succeeded) also returns PushFailed — sync isn't healthy until ALL forges are current.
2. **Throttled notifications actually expire** (H4/F1.1). Every notification previously fired exactly ONCE per daemon lifetime (the `Entry::Vacant` deadlines were never read). New `notify_throttled` helper at 7 sites + SIGHUP clear.
3. **Stuck-push ledger unified; `push_max_retries` enforced** (H5/F1.2). Per-cycle disk reload fixes the split-brain; retries stamp `last_retry_at` instead of deleting the entry (the budget reset every 5 minutes); `StuckDecision::Exhausted` stops auto-push when the budget is spent and tells the operator how to resume (`dracon-sync unstuck` / `repair-concerns --apply`). Startup logs repos entering already-stuck.
4. **Directory-expansion can no longer bypass the 100 MiB hard limit** (H6/F1.5). New `stage_existing_files_filtered` re-applies size + pattern policy to every file discovered by the untracked-dir recursion.
5. **Local-first ahead counting** (H7/F1.4). No more `git ls-remote` (SSH) every 1s cycle for broken-push repos — a missing tracking ref already implies all-commits-unpushed (local `count_all_head_commits` + new `any_mirror_tracking_ref_exists`); ls-remote fallback behind 300s cooldown.
6. **Codeberg API URL fixed** (H10/F3.1). The v0.112.29 GitLab two-placeholder `str::replace` bug had a codeberg twin — every codeberg visibility/metadata call 404'd. `make-public --include-codeberg` now works (live-verified: corrected URL → 200, old → 404).
7. **Ownership verdict re-detects on a 10-minute TTL** (H1/F0.2). Operator remediation (fixed user.email/origin) is picked up without a daemon restart; recovery gets a `✅ ownership restored` log + alert. The skip log carries the SIGHUP recovery hint.
8. **Mirror failures tracked and named** (M1/F1.7+F3.9). `mirror_consecutive_fails` is finally populated (Mirror-Degraded notification was dead code); the stuck-ledger `last_error` names the failing remotes (`remotes: bad-mirror`) — the `repos` HINT says WHICH forge is failing.

**Internal:**

- `sync.rs`: PushFailed outcome + propagation, `stage_existing_files_filtered` (+ per-file re-filter), `failing_remote_names`.
- `daemon.rs`: `notify_throttled` (+7 sites, SIGHUP clear), stuck-push reload/`last_retry_at`/`StuckDecision`, ahead-override local-first reorder + `ls_remote_cooldowns`, ownership TTL re-detect (`ownership_needs_redetect`, `OWNERSHIP_REDETECT_TTL = 600s`) + recovery alert, `mirror_consecutive_fails` wiring at both apply-phase sites.
- `git/status.rs`: `any_mirror_tracking_ref_exists`.
- `visibility.rs`: codeberg single-placeholder template.
- `main.rs`: sync-now PushFailed arm.

**Tests:** 797 daemon tests pass (+14). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean. Audit: `AUDIT_FULL_2026-07-21.md` (H1, H3, H4, H5, H6, H7, H10, M1 remediated).

### v0.112.30 — 2026-07-21 — empty-repo bootstrap + never-pushed detection + codeberg exclusion

**Operator-visible changes:**

1. **Brand-new `git init` repos are now fully bootstrapped by the daemon.** Previously the daemon loop bailed on `!is_repo_ready` before dispatching `sync_repo`, so an empty repo sat at "❌ CONCERN · no commits yet" until the operator committed manually. The new `sync::bootstrap_empty_repo_commit` creates the root commit from the operator's untracked files with the full staging policy (gitignore/warden secrets respected, size limits, exclude patterns, ownership gate). Gated on `git::is_stable_empty_repo` so mid-clone repos are never touched (lock-file + `tmp_pack_*` checks).
2. **Never-pushed repos no longer show a false "synced".** After `configure_publish_upstream_if_missing` wrote branch config, libgit2 computed ahead=0 (no remote-tracking ref) and the repo was skipped forever. New `upstream_tracking_ref_missing` + `count_all_head_commits` fallback: no tracking ref anywhere ⇒ every commit is unpushed. `handle_ahead_push` treats a missing tracking ref as push-needed.
3. **Codeberg is skipped for new repos under the quota posture.** Previously every push failed with `Forgejo: Push to create is not enabled` (guaranteed-failure spam). New `codeberg_push_excluded` skips codeberg at configure+push time when effective auto_create is off AND no codeberg tracking ref exists. Pre-v0.112.28 repos keep pushing; the dead remote is auto-removed from `.git/config` on first push.
4. **v0.112.29 auto-create throttled** to one attempt per 300s per repo (was 2 SSH `ls-remote`/sec per empty repo forever).

**Latent bug fixed:** the codeberg arms in `auto_create_all_remotes` (v0.112.28) and the new exclusion matched the raw `auth_type` field, which defaults to `GitHub` when unset in TOML — the per-repo `auto_create_on_codeberg` opt-in was silently ignored. Both now use `effective_auth_type()` (push_url auto-detect).

**Internal:**

- `git/status.rs`: `is_stable_empty_repo`, `upstream_tracking_ref_missing`, `count_all_head_commits`.
- `sync.rs`: `bootstrap_empty_repo_commit`; old bare `git add -A` bootstrap replaced; `handle_ahead_push` missing-ref fix.
- `git/multi_remote.rs`: `codeberg_push_excluded`, `has_codeberg_tracking_ref`, `push_mirror_remotes` exclusion, `auto_create_all_remotes` effective-auth fix.
- `daemon.rs`: bootstrap call at `is_repo_ready` site, ahead-override extension, `auto_create_cooldowns` + `empty_bootstrap_cooldowns`, configure-time codeberg skip.

**Tests:** 783 daemon tests pass (+25 new). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean. Design doc: `docs/design/empty-repo-auto-create-fix-2026-07-21.md`.

### v0.112.29 — 2026-07-21 — empty-repo auto-create + gitlab URL bug fix

**Operator-visible changes:**

1. **Empty local repos are now auto-created on github + gitlab as soon as the daemon discovers them.** Previously, a fresh `git init` repo with no commits would silently skip auto-create forever, leaving the operator staring at "❌ CONCERN · run repair-concerns --apply (set upstream)" until they made their first commit — at which point the daemon would finally try to push and fail because the forge-side repo didn't exist. Now `push_mirror_remotes_create_only` runs BEFORE the readiness check. Idempotent via `git ls-remote` pre-check.
2. **Empty repos show an accurate hint** ("no commits yet — make first commit to enable push") instead of the misleading "push: fail" label. New `EMPTY_REPO` flag drives the new `repo_hint` branch; `push_status` is now `EMPTY` not `FAIL`.
3. **`make-public` / `make-private` for GitLab is fixed.** Pre-existing URL bug in `set_gitlab_visibility`: the `GITLAB_API_PROJECTS` template had two `{}` placeholders, but `str::replace` replaced both, producing `projects/owner%2Frepo%2Fowner%2Frepo`. GitLab returned 404 for every visibility flip. Fixed to single-placeholder template.

**Internal:**

- `daemon.rs`: pre-`is_repo_ready` `push_mirror_remotes_create_only` call.
- `multi_remote.rs`: new `push_mirror_remotes_create_only` helper.
- `report.rs`: new `EMPTY_REPO` flag, updated `repo_hint`, updated `push_status` derivation.
- `visibility.rs`: fixed `GITLAB_API_PROJECTS` template (one `{}` placeholder).

**Tests:** 758 daemon tests pass (+3 new). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.28 — 2026-07-20 — visibility-flip CLI + codeberg quota opt-in

**Operator-visible changes:**

1. **New `dracon-sync make-public <repo>` and `make-private <repo>` subcommands.** Flip repo visibility across github + gitlab. Codeberg skipped by default (85 GiB grace quota); pass `--include-codeberg` to flip it too. Updates the local visibility cache on success so `repos` reflects the new state immediately.
2. **New repos skip codeberg by default.** Global config `codeberg.auto_create` changed from `true` to `false`. Per-repo opt-in: set `auto_create_on_codeberg = true` in `<repo>/.dracon/dracon-sync.toml`.
3. **GitHub noreply identities whitelisted.** `trusted_emails` in the global config now includes `dracon@users.noreply.github.com` and `DraconDev@users.noreply.github.com` — the GitHub web-UI default identity for known usernames. Fixes the `🚫 unowned` warning on repos authored via the GitHub web editor (e.g. `pi-goal-loop-audit`).

**Internal:**

- `multi_remote.rs:create_repo_on_github` no longer hardcodes `--private`. Honors the `private` parameter so `auto_create_repo(..., private=false)` actually creates a public repo.
- `auto_create_all_remotes` takes a new `codeberg_override: Option<bool>` parameter (per-repo opt-in for codeberg).
- `visibility.rs:flip_repo_visibility(...)` is the new helper for the CLI subcommands. Calls `set_github_visibility` (new), `set_gitlab_visibility` (existing), and `set_codeberg_visibility` (existing) per remote.
- `RepoPolicyOverride.auto_create_on_codeberg: Option<bool>` is the per-repo config field.

**Tests:** 755 daemon tests pass (+2 new). `cargo clippy --workspace --locked -- -D warnings` clean. `cargo deny check` clean.

### v0.112.27 — 2026-07-20 — operator UX: glance view for `repos` (3-column table)

The `repos` command had grown to 16 columns (ROLE, BRANCH, PUBLISH, M/S/U counts, AHEAD, BEHIND, PUSH, PUSH-TO, LAST COMMIT, STATE+ACT, HINT). For the common "is anything broken?" check, this is too noisy.

Fix:
- Added `--summary` / `-s` flag to `repos`: proper 3-column `comfy-table` (STATUS · REPO · WHAT) with UTF8_FULL_CONDENSED borders.
- WHAT = `activity + dirty-counts + push-status-if-stuck + hint` joined by ` · `, truncated to terminal width.
- `#` / `STATUS` / `REPO` columns use fixed `Absolute(N)` widths; `WHAT` uses `Dynamic` to absorb leftover terminal width.
- Works with `--only-concern` / `--only-warn` for "show me just the broken ones".
- Added `--summary-by-severity` to sort concerns first, clean last.
- New helpers: `severity_tier()` (0=concern, 1=warn, 2=active, 3=clean), `summary_what()` (builds WHAT), `print_repos_summary()` (3-col table renderer).
- Fixed R0 duplication bug: `🟣 pushing 0m (1 ahead)` no longer followed by a separate `1 ahead`.

**R1 fix**: operator feedback was "the summary needs to be a table." R0 used `println!` with manual spacing which broke alignment under ANSI color codes. R1 uses `comfy-table` for correct unicode width + ANSI handling.

**R2 fix**: operator feedback "the authors are wrong, we're freestyling some of it" — dropped the author from ALL three `repos` view variants. The author is `git log -1 --format=%an` (git commit author of the latest commit); for a solo operator who freestyles git identities (`DraconDev` / `dracon` / `darklord-dev`), this misleadingly implies multiple people. Removed from: (1) summary WHAT, (2) detailed Compact/Full HINT column suffix (the Compact tier had no dedicated author column — its 23-cell data row was truncated to the 16-col header, so author was only ever visible via the HINT suffix), (3) Vertical tier `author:` line. The `last_author` field is still computed but no longer displayed.

**+7 new regression tests** (`test_summary_what_clean_idle_repo`, `..._dirty_repo_includes_dirty_counts_and_hint`, `..._pending_push_drops_redundant_ahead_note`, `..._stuck_push_shows_status`, `test_severity_tier_ordering`, `test_print_repos_summary_renders_as_table`, `test_summary_what_handles_long_hint_with_word_boundary`). **935 total daemon tests** passing. `cargo build/test/clippy/deny` all green.

Verified:
- `repos -s` at 300 cols → clean 3-col table, headers + borders
- `repos -s` at 120 cols → still fits, REPO + WHAT show full
- `repos -s` at 80 cols → REPO truncates with `…`, WHAT truncates with `…`, no wrap
- `repos -s --only-concern` → filters to concern rows only
- `repos -s --summary-by-severity` → concerns first, clean last

### v0.112.26 — 2026-07-19 — UI polish follow-up (clean STATE+ACT truncation + wider HINT)

After v0.112.25, two cosmetic artifacts were still visible in the `repos` table:

1. **STATE+ACT mid-emoji truncation**: `🟠 dirty · ⏳ …` — the second emoji (⏳) was kept but the trailing text was clipped, leaving a dangling emoji + ellipsis.
2. **HINT column too narrow**: `daemon handles afte…` clipped the operator-friendly phrase mid-word.

Fix:
- New `state_plus_act_cell()` helper drops the activity part **cleanly** when the 15-col budget is tight. State always renders (`🟠 dirty`); activity only when there's room (`🟠 dirty · ⏳ dirty 1h`). State is preserved over activity because state is the actionable classification.
- Widened HINT column from `Absolute(22)` → `Absolute(26)` (budget 20 → 24 cols). Now fits `daemon handles after ch…` instead of `daemon handles afte…`.
- Bumped Compact tier threshold from `< 238` to `< 242` to match the new HINT width.

**+3 new regression tests** (`test_state_plus_act_cell_drops_activity_when_tight`, `..._keeps_activity_when_it_fits`, `..._handles_dash_activity`). **928 total daemon tests** passing. `cargo build/test/clippy/deny` all green.

Verified:
- 240 cols → Vertical (no wrap)
- 300 cols → Compact, all single-line, clean truncation (no `⏳ …` artifacts)
- 400 cols → Full, all single-line

### v0.112.25 — 2026-07-19 — UI render fix follow-up

v0.112.24's Compact-tier table used `LowerBoundary(N)` for REPO/ROLE/PUBLISH/STATE+ACT/HINT — meaning cells could GROW with content but not truncate. On terminals 220-237 cols (just below Compact threshold) the table rendered but variable-length cells wrapped to 2 lines.

Fix:
- Switched REPO/ROLE/PUBLISH/STATE+ACT/HINT (Compact) and REPO/PUBLISH/ACTIVITY/STATE/DAEMON/HINT (Full) to `Absolute(N)` widths
- Added `truncate_unicode_width(..., N-2)` to `role_cell()`, `publish_cell_label()`, REPO name in row loop
- Bumped Compact tier threshold from `< 220` to `< 238` (new column budget)
- Renamed parent label `parent (N submods)` → `parent·N` (9 chars, fits in 14-col ROLE column)

**+1 new regression test** (925 total daemon tests). `cargo build/test/clippy/deny` all green.

Verified:
- 230 cols → Vertical (no wrap)
- 240 cols → Compact, 32 single-line rows, 0 wraps
- 300 cols → Compact, all single-line
- 400 cols → Full, all single-line

**Stalled repos investigation** (neonbreak + endless-td showed `🔴 stalled`): root cause was the user's own `pi-loop` LLM agent repeatedly regenerating `tools/spec-audit.mjs` + `docs/spec-compliance.md` while hitting Anthropic 429 rate limits (160 iterations from 14:54 to 21:06 BST, 13 rate-limit errors, 1 operator_abort at 20:50). The loop is now stopped. Daemon was working correctly — no fix needed.

### v0.112.24 — 2026-07-19 — goal `4555eaf6` (unowned + codeberg-as-main + role layout)

Four operator-visible issues from `repos` table:

1. **hegemon was `🚫 unowned`** (HEAD author `Hegemon Audit <hegemon@local>`, F44 flags when either name OR email is untrusted):
   - Added `hegemon@local` to global `trusted_emails`
   - Amended the 2 audit-script commits on hegemon's main to use canonical `DraconDev` name (was `Hegemon Audit`)
   - Force-pushed to github + gitlab

2. **`opencode-plugins` (PRIVATE) showed `PUBLISH = codeberg/main`** because no `origin` remote existed:
   - New `ensure_origin_for_vscode()` in `multi_remote.rs` adds `origin = github URL` when mirrors exist but origin is missing
   - Never overwrites an existing origin (operator override wins)
   - One-time `git fetch origin` for existing repos

3. **ROLE column was 51 chars wide** for submods:
   - `RoleKind::Submod` now renders just `wip/<name>` (strips `web/games/` prefix)
   - Preserves `wip` vs `released` tier marker
   - Falls back to full sub_path for non-standard layouts

4. **Audit-script identity impersonation**: fixed by the hegemon amend

**+8 new regression tests** (924 total daemon tests). `cargo build/test/clippy/deny` all green.

### v0.112.23 — 2026-07-19 — UI rendering fix

`repos` table layout was broken — cells were wrapping to 2-5 lines per row. Root cause: `LowerBoundary` constraints allowed columns to GROW to fit the longest content (152-char auto-commit subjects), and `truncate_unicode_width()` wasn't being applied to cells.

Fix:
- LAST COMMIT, AUTHOR, STATUS, PUSH-TO: `LowerBoundary` → `Absolute`
  so columns are truly fixed at the listed width
- Every cell with variable-length content: `truncate_unicode_width(..., column - 2)` before passing to comfy-table
- STATUS 11 → 13 cols (so `🚫 unowned` = 11 cols + 2 padding fits)
- Full-tier threshold 300 → 315 cols (sum 287 + 24 borders = 311)
- New regression test: `test_long_commit_subject_truncated_to_last_commit_width`

Truncation budgets (column_width - 2 padding):
LAST COMMIT 17 → 15, PUSH-TO 32 → 30, HINT 15 → 13, ACTIVITY 11 → 9,
AUTHOR 11 → 9, STATE 15 → 13, DAEMON 15 → 13, STATE+ACT 17 → 15.

Test count: 916 (was 915, +1 new). `cargo build/test/clippy/deny` all green.
All 30 data rows now render on single lines.

### v0.112.22 — 2026-07-19 — MEDIUM-sweep follow-up

5 MEDIUM + 2 LOW deferred from v0.112.21, now remediated:

- **F31** `git/staging.rs`: `rewrite_ahead_paths` now compares
  `backup_branch^{tree}` vs `HEAD^{tree}` after the rewrite and
  deletes the empty backup branch on a no-op. Test:
  test_f31_noop_rewrite_deletes_backup_branch.
- **F33** `git/diff.rs`: `parse_name_status_line` now requires a
  digit suffix on rename (`R100`, not bare `R`). 7 new tests cover
  the matrix.
- **F34** `main.rs`: `dual-branch-repair` defaults to DRY-RUN; pass
  `--apply` to actually delete master locally + remotely.
- **F47** `git/ops.rs`: `kill_process_group` SIGTERM→SIGKILL gap
  extended from 200ms to 2s with `kill`-missing diagnostic.
- **F49** `git/ops.rs`: child-wait poll interval 250ms → 100ms (the
  `tokio::select!` was already event-driven via `progress_rx`).
- **F55** `role.rs`: `classify_roles` now prefers full-path equality
  over basename-only. Test: f55_full_path_distinguishes_same_basename_repos.
- **F60** `secrets.rs`: `check_secrets_dir_permissions` refuses
  group-writable (was world-writable only).
- **F61** `test_helpers.rs`: corrected doc-comment that falsely
  claimed `test_git_cmd()` serializes git invocations.

Test count: 915 (was 906, +9 new). `cargo build/test/clippy/deny` all green.

### v0.112.21 — 2026-07-19 — post-v0.112.20 audit remediation

8 daemon HIGH + 3 warden HIGH findings remediated from `AUDIT_FULL_2026-07-18-POSTFIX.md`. Critical changes:

- **F30 — Full table layout constraint sum 345 → 299 cols**: the v0.112.19 fix was incomplete because the test array had 22 entries but production had 23 (ROLE was added but never propagated to the test). At terminal width 300, the v0.112.19 table letter-wrapped ROLE and PUSH-TO columns. This release: (1) trims ROLE 35→18, PUSH-TO 32→22, LAST COMMIT 22→17, ACTIVITY 17→11, DAEMON 17→15, HINT 22→15; (2) updates the test array to match production (now 23 entries summing to 275+24=299); (3) replaces the stale "Sum: 268/Plus 23 borders: 291" comment with the actual values. New floor 299 cols fits any 300+ terminal.

- **F39 — ownership substring bypass** ([ownership.rs:267](src/ownership.rs)): `is_trusted_origin("https://github.com/DraconDev.evil.com/x.git", ...)` matched the trusted entry `"github.com/DraconDev"`. New `parse_origin()` extracts `(host, first_path_segment)` atomically and the matcher requires tuple equality, not substring. Also `redact_origin_credentials()` strips `user:password@` from URLs before logging.

- **F40 — `standard_files` path traversal** (policy.rs: validate_config): rejects absolute `target` paths, `..` components, Windows-prefix paths, and absolute `source` paths. A config typo `{target = "/etc/cron.daily/evil"}` is now an error rather than a write-anywhere primitive.

- **F41 — `git_askpass_script` token leak** ([git/ops.rs:263](src/git/ops.rs)): file is now created with `O_EXCL | O_NOFOLLOW` and mode `0o700` atomically (no world-readable race between write and chmod). New `AskpassScript` Drop guard for RAII cleanup. Tokens containing `'` (F59) are refused outright.

- **F42 — nix.rs comment clobber** ([nix.rs:65](src/nix.rs)): `update_version_in_flake_nix` now skips `version = "..."` lines that begin with `#`.

- **F43 — TOML trailing `;`** ([bump.rs:16](src/bump.rs)): `extract_version_from_cargo` strips a trailing `;` before the closing-`"` check.

- **F44 — classify step 3 OR-of-untrusted** ([ownership.rs:185](src/ownership.rs)): now flags Unowned if EITHER email OR name is untrusted. Previous logic was too lax: a single trusted value bypassed the check.

- **F45 — mem::forget TempDir leak** ([test_helpers.rs:67](src/test_helpers.rs)): temp dirs are now registered in a global `TEST_TEMPS` Vec and reaped at process exit, instead of being permanently stranded.

- **F46 — EnvRestorer Drop UB** ([test_helpers.rs:222](src/test_helpers.rs)): documented the racy `set_var` during unwinding; relies on `--test-threads=1` discipline in `.cargo/config.toml`.

- **F32/F48/F50/F51/F52/F53/F54** MEDIUMs (selected): `restore_paths` now validates paths; `is_git_push_progress_line` switched to a regex (substring `delta`/`bytes` no longer extend the deadline on error messages); stderr-task `Err` is now surfaced instead of silently dropped; `extract_version_from_json` uses `serde_json` (handles escaped quotes); `load_secret` refuses env values with control characters; SSH `ssh://host:port` URLs now parse correctly; logged origins redact `user:password@`.

Test count: 906 (was 890, +16 new regression tests). `cargo build/test/clippy/deny` all green.

### v0.112.19 — 2026-07-18 — `repos` table fix for narrow terminals

The `dracon-sync repos` output renders a 22-column v1 Full table (~620 chars wide) at any terminal width where `terminal_size()` cannot determine the width (piped, scripted, agent-captured output). At 80-col wezterm ptys with redirected stdout (e.g. `script -q -c '...'`, piped logs, agent stdout capture), the result is 600+-char rows that wrap mid-cell, misaligning header/separator/data rows and producing visually broken tables. This was observed live by the operator on 2026-07-18 against 31 watched repos.

**Fix:** change the non-TTY fallback width from `Some(300)` (Full) to `Some(120)` (Compact-friendly) in `report.rs::terminal_width()`. Add `COLUMNS` env var support as a fallback after `DRACON_SYNC_TERM_WIDTH` (ncurses convention). Raise the Compact-tier threshold from `< 250` to `< 300` because the 15-column Compact layout's `LowerBoundary` constraints sum to ~215 cols minimum; comfy-table's `Dynamic` arrangement letter-wraps cell content (e.g. `PUSH` / `PENDING` on separate lines, `STATUS` header → `STA` / `TUS`) when the available width is below the sum of minimums. Routing 120–219 cols to Vertical instead avoids the letter-wrap artifact entirely.

**New CLI flag: `--layout <vertical|compact|full>`.** Bypasses terminal-width detection and forces the requested tier. Useful when piping to a file (where `terminal_size()` returns None and the fallback picks Compact) but the operator actually wants Vertical or Full. Emits a warning and falls back to auto-detection for unknown values; clap rejects invalid values up front.

**`comfy_table::Table::set_width(w)` applied to Compact and Full tables.** Forces the table to fit the actual terminal width; columns shrink to fit and cell content is truncated (with `…`) instead of letter-wrapped. Combined with the new tier thresholds, this means:

| Width | Tier | Max line length | Notes |
|---|---|---|---|
| 80 | Vertical | 86 | one repo per multi-line block |
| 120 | Vertical | 116 | (was 553, now readable) |
| 220 | Compact | 231 | (was 553, now readable) |
| 300 | Full | 346 | (was 616, now readable) |
| 400 | Full | 400 | (was 620, now readable) |

**3 new tests** (890 total, up from 887): `test_terminal_width_columns_env_var`, `test_terminal_width_fallback_is_compact`, `test_choose_layout_tier_fallback_no_env_no_tty_yields_compact_or_smaller`. Updated existing tier tests to match the new threshold (`< 220` → Vertical, `220-299` → Compact, `≥ 300` → Full). `cargo build --release --locked`, `cargo test --workspace --locked`, `cargo clippy --workspace --locked --all-targets -- -D warnings`, `cargo deny check` all clean.

**Design doc:** `docs/design/repos-table-fix-2026-07-18.md` — root cause, threshold rationale, before/after pty captures at 80/120/220/300/400 cols.

### v0.112.20 — 2026-07-18 — `dracon-git` v94.7.1 patch (libgit2 ssh-agent fix)

The 2 CONCERNs surfaced by `dracon-sync repos` on 2026-07-18 (`endless-td` 53-ahead push-stuck with 35 consecutive failures, `neonbreak` 4-minute PENDING with 6 ahead / 4 behind) were caused by a libgit2 fetch bug in the external `dracon-git` crate v94.7.0. The daemon's `fetch()` function used `git2::Cred::ssh_key_from_agent`, which requires a running ssh-agent — the operator's wezterm/NixOS session has no ssh-agent (only a wezterm socket at `/run/user/1000/wezterm/agent.25368`), so every libgit2 fetch failed with `unsupported URL protocol; class=Net (12)`.

This release **doesn't change any daemon source code**. Instead, it patches the workspace `Cargo.toml` to use a locally-built `dracon-git v94.7.1` (from `DraconDev/dracon-libs`) where `fetch()` is rewritten: **CLI primary path** (`std::process::Command("git fetch origin")` which respects `~/.ssh/config` and the `IdentitiesOnly yes` + `IdentityFile ~/.ssh/id_ed25519` pattern that std::process ssh reads) **+ libgit2 fallback** (the original `Cred::ssh_key_from_agent` code) for repos where the CLI path fails (binary blob edge cases).

The phantom MERGE_HEAD state (a side effect of the failed libgit2 fetch leaving `MERGE_HEAD` and `MERGE_MSG` files in the working tree's gitdir) was resolved automatically once `git fetch` started working and updated the remote tracking refs. No daemon-side handling needed.

**Operator's manual intervention for endless-td:** chose reset+replay strategy (per `ask_user_question`): saved 3 untracked files, `git merge --abort`, `git reset --hard origin/main`, `git cherry-pick` of the 57 local-only commits, resolved 2 conflicts on `TASKLIST_FIXES.md` by taking "theirs" (the cherry-picked version, which is the correct new state). Result: 0 ahead / 0 behind, all 3 remotes at HEAD `16720ca7`.

**Operator's manual intervention for neonbreak:** none — auto-recovered once `git fetch origin` updated the remote tracking ref.

**Endless-td CONCERN resolution** (Cherry-pick: 57 commits replayed, 2 TASKLIST_FIXES.md conflicts auto-resolved by taking theirs, push to github + gitlab + origin all succeeded, ~6 seconds each).

**1 new test** in `dracon-git` (33 total, up from 32): `test_fetch_uses_cli_path_successfully` — verifies `fetch()` succeeds against a local bare remote (no ssh involved), confirming the CLI primary path works end-to-end.

**Live verification**: 890 tests pass, clippy clean, deny clean. Tally: `📦 32 repos · ✅ CLEAN 28 · 🔄 ACTIVE 4 · ⚠️ WARN 0 · ❌ CONCERN 0`. Both endless-td and neonbreak ✅ CLEAN (0/0 ahead/behind, healthy daemon state). The 32nd repo is `dracon-libs` itself (auto-discovered after the clone).

**Workspace `Cargo.toml` patch**:
```toml
[patch.crates-io]
dracon-git = { path = "/home/dracon/Dev/dracon-libs/tools/sync/dracon-git" }
```

This patch should be removed once `dracon-git v94.7.1` is published to crates.io (requires operator's `CARGO_REGISTRY_TOKEN`).

**Design doc**: `docs/design/concerns-investigation-2026-07-18.md` (14.7 KiB). **Release notes**: `release-notes-v0.112.20.md`. **AUDIT update pending**: `AUDIT_FULL_2026-07-18.md` §F5.

### Added
- **Codeberg quota leak fix (`default_untracked_exclude_patterns`):**
  added 9 DIR-level patterns (`**/.pi/**`, `**/test-results/**`,
  `**/verify-screenshots/**`, `**/__screenshots__/**`,
  `**/.state-recon/**`, `**/chrome-screenshots/**`,
  `**/chrome-*/**`, `**/sign-in-flash-audit/**`, `**/~/**`) that
  catch the unambiguous collection directories identified by the
  2026-07-13 codeberg audit. Forward-compatible: any future agent
  tool using one of these names is auto-excluded from auto-stage.
  Empirical verification: 17 watched repos scanned, no false
  positives on intentional content like 1mg marketing screenshots,
  audit REPORTS (`docs/audit-*.md`), audit SCRIPTS
  (`scripts/audit-*.mjs`), or intentional game art. See
  `docs/design/codeberg-quota-leak-fix-2026-07-13.md`.

- **`scan-bloat` subcommand:** new `dracon-sync scan-bloat` that
  walks every watched repo, finds untracked collection directories
  not yet covered by `untracked_exclude_patterns`, aggregates
  them by leaf name across repos, and emits a sorted-by-size
  report with a suggested glob per bucket (e.g.
  `**/dracon-sync/**` for the per-crate build-artifact leak the
  audit found). The operator's manual review loop for forward
  compatibility — new tools using novel directory names will
  surface here instead of silently accumulating. Flags:
  `--min-size-mib <N>` (default 5) and `--min-repo-count <N>`
  (default 2), plus `--json` for machine-readable output. See
  `docs/design/codeberg-quota-leak-fix-2026-07-13.md`.

### v0.112.16 — 2026-07-17 — Codeberg public-only policy

The structural problem: codeberg has an 85 GiB global quota across
ALL private repos in an account, while github and gitlab use
per-repo limits with no global cap. On 2026-07-17, all codeberg
pushes were failing with `remote: Forgejo: Quota exceeded` even
though github and gitlab pushes succeeded for every repo. This
release implements the operator's strategic decision: use codeberg
as a curated marketing surface for public repos only.

**New policy field: `codeberg_public_only` (default `true`).**
The daemon now reads the cached GitHub visibility state (populated
by the existing `sync_mirror_visibility` cycle, 24h interval by
default) and automatically excludes the codeberg remote when a
repo is private. Public repos are unaffected. The safe-default
path (skip codeberg) fires when no cache exists yet, so private
work is never accidentally pushed to codeberg before the first
visibility sync.

**Per-repo override:**
```toml
# <repo>/.dracon/dracon-sync.toml
codeberg_public_only = false   # force codeberg push for this private repo
```

**Visibility cache file format change** (backward-compatible):
old `timestamp-only` files still pass freshness checks but surface
as `None` (unknown) so the safe-default skip fires until the next
sync rewrites them in the new `visibility=<public|private>\n<ts>`
format.

**`repos` output change:** the PUSH-TO column annotates the
policy-driven exclusion with the visibility reason:
`github,gitlab [excl:codeberg] (private)` (yellow). Manual
`exclude_remotes = ["codeberg"]` overrides are unchanged.

**24 new tests** (701 total). Design doc:
`docs/design/codeberg-public-only-policy-2026-07-17.md` (13.6 KiB).

## [0.112.14] - 2026-06-22

### Fixed
- **`.pi/` recursion-skip bug**: the daemon's `stage_existing_files`
  recursion had a broad `name.starts_with('.')` skip that was meant
  to skip `.git/`, `.cache/`, `.venv/`, etc., but it ALSO skipped
  `.pi/` — silently blocking `*/.pi/goals/archived/*.md` from
  being auto-staged. These are operator docs (pi-goal tracking
  records) that the commit-all principle says MUST go up. The
  fix removes the dotfile-skip entirely; the dot-dirs we want to
  skip (`.cache`, `.direnv`, `.venv`) are already in the
  `excluded` BTreeSet, and `.git/` is handled by a separate
  `full_dot_git.is_file()` check. Adds regression test
  `test_stage_existing_files_recurses_into_pi_dir`.

## [0.112.13] - 2026-06-21

### Added
- **`auto_resolve_unmerged` policy field** (default `true`): when the
  daemon's commit cycle is about to fail on an unmerged index, it now
  lists unmerged paths via `git ls-files --unmerged`, compares each
  working-tree file byte-for-byte to `git show HEAD:<path>`, and runs
  `git reset HEAD -- <path>` to clear the unmerge when the bytes match
  (the user has the HEAD content already; we're just clearing git's
  bookkeeping). When the working tree differs from HEAD, the path is
  left alone (the user has unmerged work in progress that the daemon
  must not touch).
- **`push_debounce_secs` policy field** (default `30s`): reduces push
  churn. The daemon still commits as soon as a batch is ready, but it
  coalesces pushes within the debounce window so a burst of small
  commits becomes one push per remote.
- **`untracked_warn_threshold` policy field** (default `500`): emits a
  `⚠️ untracked count exceeded threshold: <N>` log line when the
  untracked count exceeds the threshold. Set to `0` to disable.

### Fixed
- **4+ hour daemon stall when a watched repo has unmerged index
  entries** (`web/ai-hub/audit-20260629/...` on `dracon-platform`).
  The daemon's `git add -A` would fail with `cannot create a tree from
  a not fully merged index`, the entire batch (444+ files) was
  discarded, and the loop retried every 10s without making progress.
  The new `auto_resolve_unmerged` step (above) prevents this by
  clearing safe unmerged entries before the staging step.

### Verified
- 597 unit tests pass (587 existing + 8 new + 2 modified)
- `cargo build --release --locked` succeeds
- `cargo deny check` is clean
- Live verification on `dracon-platform` (the worst case): unmerged
  cleared in 19s, 293+ untracked files drained in 90s, all 4 remotes
  at 0/0 within 3 min
- No regression in 11 other watched repos (auto-resolve is a no-op
  when the index is clean)

### Backwards compatibility
- All 3 new policy fields have `#[serde(default = ...)]`, so existing
  `dracon-sync.toml` policy files load unchanged
- The new defaults match the operator's commit-all policy:
  `auto_resolve_unmerged=true`, `push_debounce_secs=30`,
  `untracked_warn_threshold=500`

## [0.112.12] - 2026-06-21

### Changed
- **Standalone repo**: `dracon-sync` is now a first-class standalone git
  repository at
  [`DraconDev/dracon-sync-background-auto-commit-multi-remote`](https://github.com/DraconDev/dracon-sync-background-auto-commit-multi-remote).
  Previously this code lived in
  [`DraconDev/dracon-utilities`](https://github.com/DraconDev/dracon-utilities)
  as a workspace member. Source-of-truth has moved to the standalone repo;
  future releases are cut from there via `scripts/release.sh`.
- **`scripts/release.sh`**: new per-repo release script. Same interface as
  the parent monorepo's `release.sh` (`<version> --yes [--dry-run] [--abort]`),
  scoped to the standalone repo's Cargo.toml, CHANGELOG, crates.io publish,
  and GitHub release. Each utility now releases independently on its own
  cadence.
- **Push-protected remotes**: the verbose repo name
  (`dracon-sync-background-auto-commit-multi-remote`) is the public-facing
  identity. Local directory is `dracon-sync/` for ergonomics. The 4-keyword
  description in the repo metadata ("background, auto-commit, multi-remote")
  is the canonical public description.

### Verified
- `cargo info dracon-sync` confirms version 0.112.12 on crates.io
- `gh release view v0.112.12` (verbose repo) shows the github release
- Daemon's `dracon-sync repos` continues to see this repo and pushes to
  the 3 remotes (github + gitlab + codeberg) on its own cycle

[Unreleased]: https://github.com/DraconDev/dracon-sync-background-auto-commit-multi-remote/compare/v0.112.12...HEAD
[0.112.12]: https://github.com/DraconDev/dracon-sync-background-auto-commit-multi-remote/releases/tag/v0.112.12
<!-- cache test 1784643652 -->
