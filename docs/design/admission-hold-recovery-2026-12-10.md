# Recovering from a sustained memory-admission hold

## Failure reproduced on the operator host

On 2026-12-10, a running v0.114.7 daemon reported `memory_admission_held: true` for hours. Fresh scheduler evidence showed 14 queued publications, no executing pushes, and 28 inspections held. The hold began with local full PSI at 0%. One quiet sample charged 1,729,077,248 bytes against `MemoryHigh=2,147,483,648`, of which 204,566,528 bytes were `inactive_file`, 233,472 were dirty, and none were in writeback. No cgroup max or OOM events were recorded. Higher samples also included substantial anonymous memory; this is not evidence of an all-cache workload or of a heap leak.

Two distinct effects kept admission closed: the early soft brake counted raw charge including cold page cache, and queued publication owners continued starting local Git refreshes while regular probes and publication were stopped. A restart alone clears these symptoms temporarily; increasing the limit would still leave the feedback loop in place.

## Admission and evidence

- At calm local PSI, give a bounded credit for clean, unmapped inactive file pages. Do not deduct anonymous memory, tmpfs, kernel charge, or active file cache. Without usable accounting or local PSI, use raw cgroup charge where available. Raw usage at `MemoryHigh` still holds work; `MemoryHigh`, `MemoryMax`, and the external guard are unchanged. Isolated-push OOM and real stalls still engage the brake. Recovery still needs continuous calm.
- Apply the same brake before a publication refresh requests local capacity and again after a queued refresh gets a permit. A refresh already running keeps its lease and is allowed to drain. Publication does not lose its owner or spend its execution budget just because admission is closed. Preserve least-recent inspection order and the existing separate heavyweight FIFO and fleet publication limits.
- Distinguish a failed attempt on the current ahead tip from an older failure and from a memory hold. The undispatched alert clock does not include the hold. Attribute a failed push to the actual transport pin, which can differ both from the initial plan and from HEAD after local refresh. If failed destinations attempted different objects, keep their exact evidence in the destination queue without assigning the repo summary to any single revision. A legacy retry-budget reset does not relabel a past failure. Post-commit freshness remains advisory. `health --json` has separate memory, publication, containment and aged-spool fields.

## Qualification and rollout

Run the locked workspace gates (build the local debug epoch helper first), including the existing Git-backed hook rejection and spool ownership/recovery tests. The new tests replay the live accounting shape and check pressure entering on both sides of a refresh's local permit. Deploy the tested release binary with `scripts/install-qualified-daemon.py`; retain the checksummed previous executable and check the new unit's `/proc/<pid>/exe` before assessing health.

For `browser-extensions-shared`, a matched manifest and `bun.lock` passed the pinned Bun 1.3.14 frozen install in a disposable tree. That was only a preflight. The real gate runs on the daemon-committed snapshot, and publishing is verified at the configured origin. Don't commit manually, drop unrelated worktree edits, or bypass the pre-push gate. Measure live remote-ref advancement on `dracon-platform` and `ai-auto-writer` independently of dirty-tree churn. Count aged spool bytes without deleting material lacking proof of ownership and recoverability.
