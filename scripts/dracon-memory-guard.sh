#!/usr/bin/env bash
# Dracon memory-pressure guard (user-level, no root required).
#
# WHY THIS EXISTS
#   2026-11-11: the host collapsed to 182 MiB free RAM with ~1.6 GB/s of swap
#   traffic. The dracon-sync daemon was the load source (1.4 GiB RAM + 1.2 GiB
#   swap, 4.6 TB read I/O, a hung `git push` keeping repos in-flight). The
#   consequence was NOT a slow daemon -- it was a dead desktop: KWin's amdgpu
#   pageflip path timed out once per second for 10.5 minutes
#   ("Pageflip timed out! This is a bug in the amdgpu kernel driver"), the
#   screens blacked out, and every window stopped repainting while the apps
#   underneath stayed alive.
#
#   The existing dracon-system guard can only ADVISORY this (renice +
#   oom_score_adj), which a git-churning daemon simply ignores. This guard
#   does the one thing that actually stops the load: it freezes the sync
#   daemon via the daemon's own supported freeze marker, before the host
#   reaches the cliff.
#
# The guard samples memory every 30 seconds. Sustained stalls in the sync
# cgroup can pause sync and request a graceful restart. Manual pauses are
# protected. The guard also requests KWin recovery after new pageflip timeouts.

set -u

STATE_DIR="${MEMORY_GUARD_STATE_DIR:-$HOME/.dracon/memory}"
STATE_FILE="$STATE_DIR/memory-guard.state"
MARKER="${MEMORY_GUARD_MARKER:-$HOME/.dracon/dracon-sync.freeze}"
ALTERNATE_MARKER="$HOME/.dracon/freeze/dracon-sync"
SYNC_BIN="${MEMORY_GUARD_SYNC_BIN:-$HOME/.local/bin/dracon-sync}"
KWIN_UNIT="${MEMORY_GUARD_KWIN_UNIT:-plasma-kwin_wayland.service}"
# Explicit fixture roots also make the pressure decisions testable without
# changing host memory, signalling the real daemon or touching manual markers.
PROC_ROOT="${MEMORY_GUARD_PROC_ROOT:-/proc}"
CGROUP_ROOT="${MEMORY_GUARD_CGROUP_ROOT:-/sys/fs/cgroup}"
RECOVERY_HELPER="${MEMORY_GUARD_RECOVERY_HELPER:-$HOME/.dracon/scripts/recover-sync-memory.py}"
RECOVER_AFTER_SECS="${MEMORY_GUARD_RECOVER_AFTER_SECS:-120}"
RECOVERY_COOLDOWN_SECS="${MEMORY_GUARD_RECOVERY_COOLDOWN_SECS:-1800}"

# Host headroom and swap activity can corroborate stalls below memory.high.
FREEZE_HEADROOM_PCT="${MEMORY_GUARD_FREEZE_HEADROOM_PCT:-8}"
FREEZE_PSI="${MEMORY_GUARD_FREEZE_PSI:-15.0}"
FREEZE_SWAPIN_PAGES="${MEMORY_GUARD_FREEZE_SWAPIN_PAGES:-150000}"
FREEZE_STREAK="${MEMORY_GUARD_FREEZE_STREAK:-2}"
UNFREEZE_PSI="${MEMORY_GUARD_UNFREEZE_PSI:-5.0}"
UNFREEZE_STREAK="${MEMORY_GUARD_UNFREEZE_STREAK:-3}"
DAEMON_UNIT="${MEMORY_GUARD_DAEMON_UNIT:-dracon-sync-operator.service}"

mkdir -p "$STATE_DIR" 2>/dev/null || true
touch "$STATE_FILE" 2>/dev/null || true

read_state() {
    # shellcheck disable=SC1090
    . "$STATE_FILE" 2>/dev/null || true
    LAST_PSWPIN="${LAST_PSWPIN:-0}"
    LAST_CHECK_ISO="${LAST_CHECK_ISO:-1970-01-01T00:00:00}"
    HEALTHY_STREAK="${HEALTHY_STREAK:-0}"
    BAD_STREAK="${BAD_STREAK:-0}"
    MARKER_INODE="${MARKER_INODE:-0}"
    MARKER_MTIME="${MARKER_MTIME:-0}"
    FROZEN_BY_US="${FROZEN_BY_US:-0}"
    LAST_RECOVERY_EPOCH="${LAST_RECOVERY_EPOCH:-0}"
}

write_state() {
    cat > "$STATE_FILE" <<EOF
LAST_PSWPIN=$LAST_PSWPIN
LAST_CHECK_ISO=$LAST_CHECK_ISO
HEALTHY_STREAK=$HEALTHY_STREAK
BAD_STREAK=$BAD_STREAK
MARKER_INODE=$MARKER_INODE
MARKER_MTIME=$MARKER_MTIME
FROZEN_BY_US=$FROZEN_BY_US
LAST_RECOVERY_EPOCH=$LAST_RECOVERY_EPOCH
EOF
}

meminfo_kb() { awk -v k="$1:" '$1 == k {print $2; exit}' "$PROC_ROOT/meminfo"; }

read_state

TOTAL_KB=$(meminfo_kb MemTotal)
[ -n "${TOTAL_KB:-}" ] && [ "$TOTAL_KB" -gt 0 ] || { echo "guard: cannot read MemTotal"; exit 0; }
HEADROOM_KB=$(awk '
    $1=="MemFree:"{f=$2} $1=="Buffers:"{b=$2} $1=="Cached:"{c=$2}
    $1=="SReclaimable:"{r=$2} END{print f+b+c+r}' "$PROC_ROOT/meminfo")
HEADROOM_PCT=$((HEADROOM_KB * 100 / TOTAL_KB))

read_full_psi() {
    awk '$1 == "full" { for (i = 2; i <= NF; i++) if ($i ~ /^avg10=[0-9]+(\.[0-9]+)?$/) { sub(/^avg10=/, "", $i); print $i; exit } }' "$1" 2>/dev/null
}

DAEMON_CGROUP=$(systemctl show -p ControlGroup --value "$DAEMON_UNIT" 2>/dev/null || true)
DAEMON_PSI=""
DAEMON_OVER_HIGH=0
if [[ "$DAEMON_CGROUP" == /* && "$DAEMON_CGROUP" != / ]]; then
    DAEMON_MEMORY_DIR="${CGROUP_ROOT}${DAEMON_CGROUP}"
    DAEMON_PSI=$(read_full_psi "$DAEMON_MEMORY_DIR/memory.pressure" || true)
    DAEMON_HIGH=$(cat "$DAEMON_MEMORY_DIR/memory.high" 2>/dev/null || true)
    DAEMON_CURRENT=$(cat "$DAEMON_MEMORY_DIR/memory.current" 2>/dev/null || true)
    if [[ "$DAEMON_HIGH" =~ ^[0-9]+$ && "$DAEMON_CURRENT" =~ ^[0-9]+$ ]] &&
       [ "$DAEMON_CURRENT" -ge "$DAEMON_HIGH" ]; then
        DAEMON_OVER_HIGH=1
    fi
fi

PSWPIN=$(awk '$1 == "pswpin" {print $2; exit}' "$PROC_ROOT/vmstat")
[ -n "${PSWPIN:-}" ] || PSWPIN=0
DT=30
if [ "$LAST_PSWPIN" -gt 0 ] && [ "$PSWPIN" -ge "$LAST_PSWPIN" ]; then
    SWAPIN_PAGES=$(( (PSWPIN - LAST_PSWPIN) / DT ))
else
    SWAPIN_PAGES=0
fi

# ── 1. compositor recovery ───────────────────────────────────────────────────
# KWin's amdgpu pageflip path wedges the whole desktop when it stalls. If new
# timeouts appeared since the last check, ask KWin to rebuild the scenegraph.
PAGEFLIP_NEW=$(journalctl --user -u "$KWIN_UNIT" --since "$LAST_CHECK_ISO" --no-pager 2>/dev/null | grep -c 'Pageflip timed out' || true)
if [ "${PAGEFLIP_NEW:-0}" -gt 0 ]; then
    if command -v qdbus >/dev/null 2>&1; then
        if qdbus org.kde.KWin /KWin reconfigure >/dev/null 2>&1; then
            echo "guard: ${PAGEFLIP_NEW} new KWin pageflip timeout(s) -> compositor reconfigured"
        else
            echo "guard: ${PAGEFLIP_NEW} new KWin pageflip timeout(s); reconfigure failed"
        fi
    else
        echo "guard: ${PAGEFLIP_NEW} new KWin pageflip timeout(s); qdbus unavailable"
    fi
fi

# ── 2. freeze / unfreeze the sync daemon ────────────────────────────────────
REASON=""
if [ -n "$DAEMON_PSI" ] &&
   awk -v p="$DAEMON_PSI" -v t="$FREEZE_PSI" 'BEGIN {exit !(p+0 >= t+0)}'; then
    if [ "$DAEMON_OVER_HIGH" -eq 1 ]; then
        REASON="sync cgroup full stall avg10 ${DAEMON_PSI} at memory.high with host headroom ${HEADROOM_PCT}%"
    elif [ "$HEADROOM_PCT" -lt "$FREEZE_HEADROOM_PCT" ] ||
         [ "$SWAPIN_PAGES" -ge "$FREEZE_SWAPIN_PAGES" ]; then
        REASON="sync cgroup full stall avg10 ${DAEMON_PSI} with host headroom ${HEADROOM_PCT}% and swap-in ${SWAPIN_PAGES} pages/s"
    fi
fi

# A marker deleted by the watchdog or replaced by an operator is no longer
# ours, even while pressure persists. Never resume somebody else's pause.
if [ "$FROZEN_BY_US" -eq 1 ]; then
    CUR_INODE=$(stat -c %i "$MARKER" 2>/dev/null || echo 0)
    CUR_MTIME=$(stat -c %Y "$MARKER" 2>/dev/null || echo 0)
    if [ "$CUR_INODE" != "$MARKER_INODE" ] || [ "$CUR_MTIME" != "$MARKER_MTIME" ]; then
        FROZEN_BY_US=0
        HEALTHY_STREAK=0
        echo "guard: owned freeze marker was removed or replaced; relinquishing ownership"
    fi
fi

# A second supported marker represents an independent pause. The CLI's resume
# removes both, so neither automatic recovery nor resume may touch this state.
MANUAL_HOLD=0
if [ -e "$ALTERNATE_MARKER" ]; then
    MANUAL_HOLD=1
fi

if [ -n "$REASON" ]; then
    BAD_STREAK=$((BAD_STREAK + 1))
    HEALTHY_STREAK=0
    if [ "$BAD_STREAK" -ge "$FREEZE_STREAK" ]; then
        if [ "$FROZEN_BY_US" -eq 0 ]; then
            if [ ! -e "$MARKER" ] && [ "$MANUAL_HOLD" -eq 0 ]; then
                if "$SYNC_BIN" pause >/dev/null 2>&1; then
                    FROZEN_BY_US=1
                    MARKER_INODE=$(stat -c %i "$MARKER" 2>/dev/null || echo 0)
                    MARKER_MTIME=$(stat -c %Y "$MARKER" 2>/dev/null || echo 0)
                    echo "guard: FROZE sync daemon -- ${REASON}"
                else
                    echo "guard: freeze failed -- ${REASON}"
                fi
            else
                echo "guard: sync already frozen by another actor -- ${REASON}"
            fi
        else
            now=$(date +%s)
            if [ "$MANUAL_HOLD" -eq 0 ] &&
               [ $((now - MARKER_MTIME)) -ge "$RECOVER_AFTER_SECS" ] &&
               [ $((now - LAST_RECOVERY_EPOCH)) -ge "$RECOVERY_COOLDOWN_SECS" ]; then
                if "$RECOVERY_HELPER" --unit "$DAEMON_UNIT" --executable "$SYNC_BIN"; then
                    LAST_RECOVERY_EPOCH=$now
                    echo "guard: requested graceful memory recovery; owned freeze retained until pressure clears"
                else
                    echo "guard: graceful recovery unavailable; owned freeze remains protected by the watchdog"
                fi
            else
                echo "guard: sync stays frozen -- ${REASON} (waiting for recovery delay/cooldown)"
            fi
        fi
    fi
else
    BAD_STREAK=0
    if [ "$FROZEN_BY_US" -eq 1 ] && [ "$MANUAL_HOLD" -eq 0 ]; then
        if [ -n "$DAEMON_PSI" ] && [ "$HEADROOM_PCT" -ge "$FREEZE_HEADROOM_PCT" ] &&
           awk -v p="$DAEMON_PSI" -v t="$UNFREEZE_PSI" 'BEGIN {exit !(p+0 < t+0)}'; then
            HEALTHY_STREAK=$((HEALTHY_STREAK + 1))
        else
            HEALTHY_STREAK=0
        fi
        if [ "$HEALTHY_STREAK" -ge "$UNFREEZE_STREAK" ]; then
            if "$SYNC_BIN" resume >/dev/null 2>&1; then
                echo "guard: released sync freeze -- headroom ${HEADROOM_PCT}%, sync cgroup full stall avg10 ${DAEMON_PSI}"
                FROZEN_BY_US=0
                HEALTHY_STREAK=0
            else
                echo "guard: resume failed; retaining ownership for retry"
            fi
        fi
    fi
fi

LAST_PSWPIN=$PSWPIN
LAST_CHECK_ISO=$(date -u +%Y-%m-%dT%H:%M:%S)
write_state
exit 0
