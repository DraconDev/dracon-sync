#!/usr/bin/env python3
"""Inventory object presence in retained packs for historical comparisons.

Object presence can include dangling objects and alternates. This diagnostic
does not establish ownership, durable retention, or index recovery.
Use `dracon-sync repair spools --repo PATH` to preview publication proofs.
"""
import argparse
import json
import os
import subprocess
import sys
import time

PROTECTED_MARKERS = ("preserve-rejected", "original-index")


def main_objects(repo: str) -> set[str]:
    out = subprocess.run(
        ["git", "-C", repo, "cat-file", "--batch-all-objects", "--batch-check=%(objectname)"],
        capture_output=True, text=True, check=True,
    )
    return set(out.stdout.split())


def pack_objects(repo: str, pack: str) -> list[str]:
    out = subprocess.run(
        ["git", "verify-pack", "-v", pack],
        capture_output=True, text=True, check=False,
    )
    if out.returncode != 0:
        # No objects listed etc. Treat as unreadable → never delete.
        raise RuntimeError(f"verify-pack failed for {pack}: {out.stderr.strip()}")
    objects = []
    for line in out.stdout.splitlines():
        if len(line) >= 40:
            try:
                oid = line.split()[0]
            except IndexError:
                continue
            if all(c in "0123456789abcdef" for c in oid) and len(oid) == 40:
                objects.append(oid)
    return objects


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--repo", required=True, help="watched repo worktree")
    ap.add_argument("--apply", action="store_true", help="retired; returns an error")
    ap.add_argument("--backup-dir", help=argparse.SUPPRESS)
    args = ap.parse_args()

    if args.apply:
        print(
            "error: this diagnostic cannot establish safe removal; "
            "preview the publication proof with dracon-sync repair spools --repo PATH",
            file=sys.stderr,
        )
        return 2

    gitdir = subprocess.run(
        ["git", "-C", args.repo, "rev-parse", "--path-format=absolute", "--git-dir"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()

    spools = sorted(
        d for d in os.listdir(gitdir)
        if d.startswith("dracon-staging-") and os.path.isdir(os.path.join(gitdir, d))
    )
    print(f"{args.repo}: {len(spools)} spool dir(s); apply={args.apply}")

    main_set = main_objects(args.repo)
    print(f"main object store: {len(main_set)} object(s)")

    report = {"repo": args.repo, "started": time.time(), "deletable": 0, "bundled": 0,
              "skipped": 0, "missing_objects": 0, "bytes_freed": 0}

    for name in spools:
        spool = os.path.join(gitdir, name)
        if any(os.path.lexists(os.path.join(spool, m)) for m in PROTECTED_MARKERS):
            print(f"  SKIP  {name}: protected marker present")
            report["skipped"] += 1
            continue
        packs = [os.path.join(spool, f) for f in os.listdir(spool)
                 if f.startswith("retained-") and f.endswith(".pack")]
        if not packs:
            # No retained pack: index-only spool. Its objects were never
            # independently packed; verify the index's objects are in main.
            print(f"  SKIP  {name}: no retained pack (index-only; manual review)")
            report["skipped"] += 1
            continue
        size = sum(os.path.getsize(os.path.join(spool, f)) for f in os.listdir(spool)
                   if os.path.isfile(os.path.join(spool, f)))
        missing: set[str] = set()
        for pack in packs:
            try:
                missing |= {o for o in pack_objects(args.repo, pack) if o not in main_set}
            except RuntimeError as exc:
                print(f"  SKIP  {name}: {exc}")
                report["skipped"] += 1
                missing = None
                break
        if missing is None:
            continue
        if missing:
            print(f"  MISSING {name}: {len(missing)} object(s) missing from main store")
            # Preserve the historical preview field for comparisons.
            report["bundled"] += 1
            report["missing_objects"] += len(missing)
        else:
            print(f"  PRESENT {name}: retained objects readable in main store ({size} bytes)")

    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
