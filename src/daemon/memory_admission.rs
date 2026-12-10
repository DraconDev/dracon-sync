//! A soft brake for expensive daemon work. Existing work owns its deadlines
//! and may drain while admission is held.
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(2);
const CALM_INTERVAL: Duration = Duration::from_secs(30);
const CALM_PSI: f64 = 5.0;
const EARLY_BRAKE_PERCENT: u64 = 80;

#[derive(Default)]
struct Admission {
    held: bool,
    last_sample: Option<Instant>,
    calm_since: Option<Instant>,
}

impl Admission {
    fn observe(
        &mut self,
        now: Instant,
        available: Option<f64>,
        stall: Option<f64>,
        near_memory_high: bool,
    ) {
        if near_memory_high
            || available.is_some_and(|pct| pct <= 8.0)
            || stall.is_some_and(|pct| pct >= 10.0)
        {
            self.held = true;
            self.calm_since = None;
        } else if self.held {
            if available.is_none_or(|pct| pct >= 10.0) && stall.is_none_or(|pct| pct < CALM_PSI) {
                let calm_since = self.calm_since.get_or_insert(now);
                if now.duration_since(*calm_since) >= CALM_INTERVAL {
                    self.held = false;
                }
            } else {
                self.calm_since = None;
            }
        }
    }
}

fn headroom_pct(meminfo: &str) -> Option<f64> {
    let read = |key| -> Option<f64> {
        meminfo.lines().find_map(|line| {
            line.strip_prefix(key)?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
    };
    let total = read("MemTotal:")?;
    let headroom =
        read("MemFree:")? + read("Buffers:")? + read("Cached:")? + read("SReclaimable:")?;
    (total > 0.0).then_some(100.0 * headroom / total)
}

fn stall_avg10(pressure: &str, kind: &str) -> Option<f64> {
    pressure.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        if fields.next()? != kind {
            return None;
        }
        fields.find_map(|field| {
            let pct: f64 = field.strip_prefix("avg10=")?.parse().ok()?;
            (0.0..=100.0).contains(&pct).then_some(pct)
        })
    })
}

fn full_stall(pressure: &str) -> Option<f64> {
    stall_avg10(pressure, "full")
}

fn local_pressure_path() -> Option<&'static Path> {
    static PATH: OnceLock<Option<PathBuf>> = OnceLock::new();
    PATH.get_or_init(|| {
        let groups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let group = groups.lines().find_map(|line| line.strip_prefix("0::/"))?;
        Some(
            Path::new("/sys/fs/cgroup")
                .join(group)
                .join("memory.pressure"),
        )
    })
    .as_deref()
}

fn read_full_stall(path: &Path) -> Option<f64> {
    full_stall(&std::fs::read_to_string(path).ok()?)
}

#[derive(Debug)]
struct CgroupCharge {
    current: u64,
    high: u64,
    cache_credit: u64,
}

impl CgroupCharge {
    /// A cold file cache can keep the raw charge high long after work drains.
    /// Credit only a lower bound on clean, unmapped inactive file pages, and
    /// only with calm PSI from this cgroup. Keep anonymous memory, tmpfs and
    /// kernel allocations charged. Missing or inconsistent counters buy no
    /// credit. The cap ensures raw charge at MemoryHigh always holds work.
    fn from_sample(current: u64, high: u64, stat: &str, pressure: &str) -> Self {
        let calm = ["some", "full"]
            .iter()
            .all(|kind| stall_avg10(pressure, kind).is_some_and(|pct| pct < CALM_PSI));
        let cache_credit = if calm {
            clean_inactive_file(stat, current)
                .unwrap_or_default()
                .min(high / 100 * (100 - EARLY_BRAKE_PERCENT))
        } else {
            0
        };
        Self {
            current,
            high,
            cache_credit,
        }
    }

    fn near_high(&self) -> bool {
        let effective = self.current.saturating_sub(self.cache_credit);
        u128::from(effective) * 100 >= u128::from(self.high) * u128::from(EARLY_BRAKE_PERCENT)
    }
}

fn clean_inactive_file(stat: &str, current: u64) -> Option<u64> {
    let read = |key: &str| -> Option<u64> {
        stat.lines().find_map(|line| {
            let (name, value) = line.split_once(' ')?;
            (name == key).then(|| value.trim().parse().ok()).flatten()
        })
    };
    let file = read("file")?;
    let inactive = read("inactive_file")?;
    if file > current || inactive > file {
        return None;
    }
    // Subtract disqualifying pages from the inactive total even if the
    // kernel reported them on the active list (the counters are totals).
    ["shmem", "file_mapped", "file_dirty", "file_writeback"]
        .into_iter()
        .try_fold(inactive, |left, field| {
            Some(left.saturating_sub(read(field)?))
        })
}

fn cgroup_charge(dir: &Path, pressure: &str) -> Option<CgroupCharge> {
    let read = |name| std::fs::read_to_string(dir.join(name)).ok();
    let current = read("memory.current")?.trim().parse::<u64>().ok()?;
    let high = read("memory.high")?.trim().parse::<u64>().ok()?;
    (high > 0).then(|| {
        CgroupCharge::from_sample(
            current,
            high,
            &read("memory.stat").unwrap_or_default(),
            pressure,
        )
    })
}

static ADMISSION: Mutex<Admission> = Mutex::new(Admission {
    held: false,
    last_sample: None,
    calm_since: None,
});

pub(crate) fn resource_kill() {
    let mut admission = ADMISSION.lock().expect("memory admission poisoned");
    admission.held = true;
    admission.calm_since = None;
    eprintln!(
        "scheduler: isolated push was OOM-killed; waiting for sustained calm before admitting uploads and inspections"
    );
}

pub(crate) fn held() -> bool {
    let mut admission = ADMISSION.lock().expect("memory admission poisoned");
    let now = Instant::now();
    if admission
        .last_sample
        .is_none_or(|at| now.duration_since(at) >= SAMPLE_INTERVAL)
    {
        admission.last_sample = Some(now);
        // Use one local PSI reading for both cache credit and hysteresis.
        // Host PSI/headroom include unrelated tenants, so use those signals
        // only when the daemon cgroup cannot report its own pressure.
        let local_path = local_pressure_path();
        let pressure = local_path.and_then(|path| std::fs::read_to_string(path).ok());
        let charge = local_path
            .and_then(Path::parent)
            .and_then(|dir| cgroup_charge(dir, pressure.as_deref().unwrap_or_default()));
        let near_memory_high = charge.as_ref().is_some_and(CgroupCharge::near_high);
        let (available, stall) = match pressure.as_deref().and_then(full_stall) {
            Some(stall) => (None, Some(stall)),
            None => (
                std::fs::read_to_string("/proc/meminfo")
                    .ok()
                    .as_deref()
                    .and_then(headroom_pct),
                read_full_stall(Path::new("/proc/pressure/memory")),
            ),
        };
        let was_held = admission.held;
        admission.observe(now, available, stall, near_memory_high);
        if was_held != admission.held {
            if admission.held {
                eprintln!(
                    "scheduler: memory pressure holding new uploads and inspections (available={available:?}%, full stall={stall:?}%, near_memory_high={near_memory_high}, charge={charge:?})"
                );
            } else {
                eprintln!(
                    "scheduler: memory pressure cleared; resuming upload and inspection admission (charge={charge:?})"
                );
            }
        }
    }
    admission.held
}

/// Extra publication capacity requires physical host headroom and low
/// host-wide memory stalls, even when the daemon cgroup itself is calm.
pub(crate) fn short_push_headroom() -> bool {
    let Ok(meminfo) = std::fs::read_to_string("/proc/meminfo") else {
        return false;
    };
    let kib = |key: &str| -> Option<u64> {
        meminfo.lines().find_map(|line| {
            line.strip_prefix(key)?
                .split_whitespace()
                .next()?
                .parse()
                .ok()
        })
    };
    matches!((kib("MemAvailable:"), kib("MemTotal:")), (Some(free), Some(total))
        if free >= (2 * 1024 * 1024).max(total / 10))
        && read_full_stall(Path::new("/proc/pressure/memory")).is_some_and(|pct| pct < 5.0)
        && push_slice_headroom()
}

#[cfg(target_os = "linux")]
fn push_slice_headroom() -> bool {
    // Use the same operator-UID systemd slice that owns every isolated
    // push. Missing accounting gives us no basis to overbook the normal slots.
    let uid = unsafe { libc::geteuid() };
    let slice = PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/dracon.slice/dracon-sync.slice/dracon-sync-push.slice"
    ));
    let read = |file| -> Option<u64> {
        std::fs::read_to_string(slice.join(file))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    matches!((read("memory.high"), read("memory.current")), (Some(high), Some(current))
        if high.saturating_sub(current) >= 512 * 1024 * 1024)
}

#[cfg(not(target_os = "linux"))]
fn push_slice_headroom() -> bool {
    false
}

/// Background Git cleanup can wait for host headroom even when the daemon's
/// own cgroup is calm. Keep the host-only check out of commit and push admission.
pub(crate) fn maintenance_held() -> bool {
    held()
        || std::fs::read_to_string("/proc/meminfo")
            .ok()
            .as_deref()
            .and_then(headroom_pct)
            .is_some_and(|pct| pct <= 8.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pressure_enters_immediately_and_requires_continuous_calm_to_release() {
        let mut admission = Admission::default();
        let now = Instant::now();
        admission.observe(now, Some(40.0), Some(10.0), false);
        assert!(admission.held);
        admission.observe(now, Some(12.0), Some(1.0), false);
        admission.observe(now + Duration::from_secs(20), Some(9.0), Some(1.0), false);
        admission.observe(now + Duration::from_secs(30), Some(12.0), Some(1.0), false);
        assert!(admission.held);
        admission.observe(now + Duration::from_secs(60), Some(12.0), Some(1.0), false);
        assert!(!admission.held);
        admission.observe(now + Duration::from_secs(62), Some(7.0), None, false);
        assert!(admission.held);
    }

    #[test]
    fn near_memory_high_requires_finite_high_and_uses_an_early_brake() {
        let now = Instant::now();
        let mut admission = Admission::default();
        admission.observe(now, Some(50.0), Some(0.0), true);
        assert!(admission.held);
        admission.observe(now + Duration::from_secs(60), Some(50.0), Some(0.0), false);
        admission.observe(now + Duration::from_secs(90), Some(50.0), Some(0.0), false);
        assert!(!admission.held);
    }

    const CALM_LOCAL: &str = "some avg10=0.10\nfull avg10=0.00";
    const LIVE_CACHE_STAT: &str = "file 442978304\ninactive_file 204566528\nshmem 0\nfile_mapped 40960\nfile_dirty 233472\nfile_writeback 0";

    #[test]
    fn cold_cache_does_not_perpetuate_a_hold_once_work_drains() {
        let now = Instant::now();
        let mut admission = Admission::default();
        let high = 2_147_483_648;
        let current = 1_729_077_248;
        // Reproduce the live sample above the original raw 80% threshold.
        let raw = CgroupCharge::from_sample(current, high, "", CALM_LOCAL);
        admission.observe(now, None, Some(0.0), raw.near_high());
        assert!(admission.held);
        let drained = CgroupCharge::from_sample(current, high, LIVE_CACHE_STAT, CALM_LOCAL);
        assert!(!drained.near_high());
        let calm = now + SAMPLE_INTERVAL;
        admission.observe(calm, None, Some(0.0), drained.near_high());
        admission.observe(
            calm + Duration::from_secs(29),
            None,
            Some(0.0),
            drained.near_high(),
        );
        assert!(admission.held);
        admission.observe(calm + CALM_INTERVAL, None, Some(0.0), drained.near_high());
        assert!(!admission.held);
    }

    #[test]
    fn credit_never_obscures_pressure_or_unreclaimable_charges() {
        let high = 2_147_483_648;
        assert!(CgroupCharge::from_sample(high, high, LIVE_CACHE_STAT, CALM_LOCAL).near_high());
        let current = 1_729_077_248;
        for (stat, pressure) in [
            (LIVE_CACHE_STAT.into(), "some avg10=7.00\nfull avg10=0.00"),
            (LIVE_CACHE_STAT.into(), "full avg10=0.00"),
            (
                LIVE_CACHE_STAT.replace("file_dirty 233472", "file_dirty 204566528"),
                CALM_LOCAL,
            ),
            (
                LIVE_CACHE_STAT.replace("shmem 0", "shmem 204566528"),
                CALM_LOCAL,
            ),
            (
                LIVE_CACHE_STAT.replace("file_writeback 0", "file_writeback 204566528"),
                CALM_LOCAL,
            ),
            (
                LIVE_CACHE_STAT.replace("file_mapped 40960", "file_mapped 204566528"),
                CALM_LOCAL,
            ),
            (
                LIVE_CACHE_STAT.replace("inactive_file 204566528", "inactive_file 900000000"),
                CALM_LOCAL,
            ),
            (LIVE_CACHE_STAT.replace("file_writeback 0", ""), CALM_LOCAL),
        ] {
            assert!(CgroupCharge::from_sample(current, high, &stat, pressure).near_high());
        }
    }

    #[test]
    fn reads_available_memory_and_full_stalls() {
        assert_eq!(
            headroom_pct(
                "MemTotal: 1000 kB\nMemFree: 50 kB\nBuffers: 25 kB\nCached: 25 kB\nSReclaimable: 25 kB",
            ),
            Some(12.5)
        );
        assert_eq!(
            full_stall("some avg10=15.0\nfull avg10=3.5 avg60=0.0"),
            Some(3.5)
        );
    }
}
