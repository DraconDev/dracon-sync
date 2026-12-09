//! A soft brake for expensive daemon work. Existing work owns its deadlines
//! and may drain while admission is held.
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(2);
const CALM_INTERVAL: Duration = Duration::from_secs(30);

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
            if available.is_none_or(|pct| pct >= 10.0) && stall.is_none_or(|pct| pct < 5.0) {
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

fn full_stall(pressure: &str) -> Option<f64> {
    pressure.lines().find_map(|line| {
        line.strip_prefix("full ")?
            .split_whitespace()
            .find_map(|field| field.strip_prefix("avg10=")?.parse().ok())
    })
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

/// Keep new expensive work out of the daemon cgroup before systemd reaches
/// `MemoryHigh`. The external memory guard is the last-resort circuit breaker;
/// this earlier brake lets existing Git work drain instead of freezing the
/// whole daemon after the limit has already been crossed.
fn memory_near_high(path: Option<&Path>) -> bool {
    let Some(dir) = path.and_then(Path::parent) else {
        return false;
    };
    let parse = |name: &str| {
        std::fs::read_to_string(dir.join(name))
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()
    };
    let (current, high) = match (parse("memory.current"), parse("memory.high")) {
        (Some(current), Some(high)) if high > 0 => (current, high),
        _ => return false,
    };
    current.saturating_mul(100) >= high.saturating_mul(80)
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
    eprintln!("scheduler: isolated push was OOM-killed; waiting for sustained calm before admitting uploads and inspections");
}

pub(crate) fn held() -> bool {
    let mut admission = ADMISSION.lock().expect("memory admission poisoned");
    let now = Instant::now();
    if admission
        .last_sample
        .is_none_or(|at| now.duration_since(at) >= SAMPLE_INTERVAL)
    {
        admission.last_sample = Some(now);
        let host_available = std::fs::read_to_string("/proc/meminfo")
            .ok()
            .as_deref()
            .and_then(headroom_pct);
        // Host PSI includes unrelated tenants such as browser and Vite jobs.
        // The memory guard attributes pressure to this cgroup before braking
        // the daemon. Follow the same rule here. Host PSI is only a fallback
        // when cgroup-local pressure is unavailable.
        let local_pressure = local_pressure_path();
        let near_memory_high = memory_near_high(local_pressure);
        let stall = local_pressure
            .and_then(read_full_stall)
            .or_else(|| read_full_stall(Path::new("/proc/pressure/memory")));
        // A readable daemon-cgroup PSI sample attributes pressure locally.
        // Host headroom belongs only to the fallback path. Applying both
        // signals together reintroduced the fleet-wide freeze whenever an
        // unrelated tenant exhausted reclaimable memory.
        let available = if local_pressure_path().and_then(read_full_stall).is_some() {
            None
        } else {
            host_available
        };
        let was_held = admission.held;
        admission.observe(now, available, stall, near_memory_high);
        if was_held != admission.held {
            if admission.held {
                eprintln!("scheduler: memory pressure holding new uploads and inspections (available={available:?}%, full stall={stall:?}%, near_memory_high={near_memory_high})");
            } else {
                eprintln!(
                    "scheduler: memory pressure cleared; resuming upload and inspection admission"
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
