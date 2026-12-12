#!/usr/bin/env python3
"""Exercise the actual repos command through a Unix PTY with isolated state."""
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import select
import signal
import struct
import subprocess
import sys
import tempfile
import termios
import time

CSI = re.compile(rb"\x1b\[[0-?]*[ -/]*[@-~]")


def normal(raw):
    # Ratatui skips unchanged/blank cells using cursor moves.
    return re.sub(rb"\s+", b"", CSI.sub(b"", raw))


def terminal(command, env, exercise):
    master, slave = os.openpty()
    child = None
    raw = bytearray()

    def resize(rows, cols):
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))

    def drain():
        if select.select([master], [], [], 0.1)[0]:
            try:
                raw.extend(os.read(master, 65536))
            except OSError as exc:
                if exc.errno != errno.EIO:
                    raise

    def wait_text(text, since=0):
        deadline = time.monotonic() + 30
        while text not in normal(raw[since:]):
            if (child.poll() is not None or time.monotonic() > deadline):
                raise AssertionError(f"Missing {text!r}; exit={child.poll()}; output={normal(raw)[-1800:]!r}")
            drain()

    try:
        resize(34, 82)
        before = termios.tcgetattr(slave)
        child = subprocess.Popen(command, env=env, stdin=slave, stdout=slave, stderr=slave)
        exercise(child, lambda key: os.write(master, key), wait_text, resize, raw)
        deadline = time.monotonic() + 5
        while child.poll() is None and time.monotonic() < deadline:
            drain()
        assert child.wait(timeout=3) == 0
        drain()
        assert termios.tcgetattr(slave) == before, "terminal attributes were not restored"
        assert b"\x1b[?1049h" in raw and b"\x1b[?1049l" in raw and b"\x1b[?25h" in raw
        assert b"48;2;9;15;19" in raw, "monitor did not paint the dark teal background"
    finally:
        if child is not None and child.poll() is None:
            child.kill()
            child.wait(timeout=3)
        os.close(slave)
        os.close(master)


def main_smoke(child, key, wait_text, resize, raw):
    wait_text(b"Liverepositorymonitor")
    wait_text(b"fixture-repository")
    wait_text(b"agedspools")
    wait_text(b"QUEUED")
    wait_text(b"PAST")
    wait_text(b"Repository")
    wait_text(b"Updated")
    wait_text(b"Legend")
    wait_text(b"CLEANaligned")
    offset = len(raw)
    key(b"\r")
    wait_text(b"Modified", offset)
    offset = len(raw)
    key(b"?")
    wait_text(b"Read-onlymonitor", offset)
    offset = len(raw)
    resize(38, 118)
    wait_text(b"Read-onlymonitor", offset)
    wait_text(b"Legend", offset)
    offset = len(raw)
    key(b"\x1b")
    wait_text(b"Modified", offset)
    wait_text(b"Ahead/Behind", offset)
    key(b"q")


def signal_smoke(child, key, wait_text, resize, raw):
    wait_text(b"Liverepositorymonitor")
    child.send_signal(signal.SIGTERM)


def run(binary):
    with tempfile.TemporaryDirectory(prefix="dracon-tui-") as root:
        root = Path(root)
        home, watched, state = (root / name for name in ("home", "watched", "state"))
        for path in (home, watched, state):
            path.mkdir()
        env = dict(os.environ)
        env.pop("NO_COLOR", None)  # This fixture asserts truecolor output.
        for name in list(env):
            if name.startswith(("GIT_", "DRACON_SYNC_")):
                env.pop(name)
        env.update(HOME=str(home), XDG_STATE_HOME=str(state), TERM="xterm-256color", GIT_CONFIG_GLOBAL=os.devnull,
                   GIT_CONFIG_NOSYSTEM="1", GIT_AUTHOR_NAME="Fixture", GIT_AUTHOR_EMAIL="fixture@example.invalid",
                   GIT_COMMITTER_NAME="Fixture", GIT_COMMITTER_EMAIL="fixture@example.invalid")
        repo = watched / "fixture-repository"
        def git(*args):
            return subprocess.check_output(["git", *args], cwd=root, env=env, timeout=10)
        git("init", "-q", "-b", "main", str(repo))
        (repo / ".gitattributes").write_text("book.txt filter=monitor-tripwire\n")
        (repo / "book.txt").write_text("tracked\n")
        git("-C", str(repo), "add", "--", ".gitattributes", "book.txt")
        git("-C", str(repo), "commit", "-qm", "fixture baseline")
        marker = root / "filter-ran"
        git("-C", str(repo), "config", "filter.monitor-tripwire.clean", f"touch '{marker}'; cat")
        git("-C", str(repo), "config", "core.fsmonitor", f"{root}/nonexistent-fsmonitor")
        (repo / "book.txt").write_text("pending content\n")
        (repo / "new.txt").write_text("untracked\n")
        policy = root / "policy.toml"
        policy.write_text(f"watch_roots = [{json.dumps(str(watched))}]\n")
        env["DRACON_SYNC_POLICY"] = str(policy)
        # The monitor must ignore caller Git overrides and inspect the
        # discovered checkout itself rather than an unrelated repository.
        env["GIT_DIR"] = str(root / "unrelated.git")
        env["GIT_INDEX_FILE"] = str(root / "unrelated-index")
        freeze = home / ".dracon/dracon-sync.freeze"
        freeze.parent.mkdir()
        freeze.write_text("expired marker must be left in place\n")
        old = time.time() - 7200
        os.utime(freeze, (old, old))
        scheduler = state / "dracon/dracon-sync-scheduler-evidence.json"
        scheduler.parent.mkdir()
        scheduler.write_text(json.dumps(dict(version=1, written_at=int(time.time()), mode="running",
             memory_admission_held=False, repos={str(repo): dict(phase="queued", execution_secs=None,
             retry_secs=None, dirty_secs=24, eligible=True, admitted_secs=10, publication_phase="queued", publication_secs=9)})))
        history = scheduler.parent / "push-history" / (hashlib.sha256(os.fsencode(repo)).hexdigest() + ".json")
        history.parent.mkdir()
        history.write_text(json.dumps(dict(version=1, repo=str(repo), attempted_at=int(time.time()) - 60, succeeded=True)))
        before = {p: p.read_bytes() for p in [freeze, history, scheduler, repo / ".git/index", repo / ".git/refs/heads/main", repo / "book.txt", repo / "new.txt"]}
        command = [binary, "repos"]

        def exercise(child, key, wait_text, resize, raw):
            # Refresh must actually re-observe state, not just change a timer.
            wait_text(b"fixture-repository")
            offset = len(raw)
            key(b"r")
            wait_text(b"refreshing", offset)
            main_smoke(child, key, wait_text, resize, raw)

        terminal(command, env, exercise)
        terminal(command, env, signal_smoke)
        assert all(p.read_bytes() == data for p, data in before.items()), "monitor modified isolated state"
        assert not marker.exists(), "monitor executed a clean filter"
        assert not list(root.rglob("repos-size-cache.json")), "monitor wrote the legacy cache"
        no_tty = subprocess.run(command, env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=10)
        assert no_tty.returncode != 0 and b"--table" in no_tty.stderr and b"--json" in no_tty.stderr
        assert b"\x1b[?1049h" not in no_tty.stdout
        # Explicit report modes retain their historical ambient Git behavior;
        # test them with the fixture's normal environment separately.
        env.pop("GIT_DIR", None)
        env.pop("GIT_INDEX_FILE", None)
        table = subprocess.check_output([*command, "--table"], env=env, timeout=30)
        assert b"fixture-repository" in table and b"\x1b[?1049h" not in table
        report = json.loads(subprocess.check_output([*command, "--json"], env=env, timeout=30))
        assert report["rows"] and all("repo" in row and "health" in row for row in report["rows"])
        print("PASS: PTY full-width dark teal table, legend, detail, refresh, help, resize, quit, SIGTERM, restoration, read-only fixture, non-TTY guidance, table, JSON")


if __name__ == "__main__":
    run(str(Path(sys.argv[1]).resolve()))
