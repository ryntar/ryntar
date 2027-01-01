//! Under a CPU quota of the cgroup (a container's `--cpus`, a pod's CPU limit) smaller than the CPUs the
//! process may run on, the connection threads are kept to as many CPUs as the quota. Spread over all CPUs, 50
//! busy threads use a period's quota up in its first part and then all wait for the next: half the
//! throughput, and stalls of a period (100 ms) at p99.9. The CPUs are the least busy ones; every 10 seconds
//! the choice is looked at again, with the load of other processes on each CPU and the quota and the CPUs there are then (a
//! running container may get others), and threads move at their next command. `KV_NO_CPU_FIT` turns it off.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Generation of the chosen set; 0: none.
static GEN: AtomicU64 = AtomicU64::new(0);
static SET: Mutex<Vec<usize>> = Mutex::new(Vec::new());

/// Puts this thread on the chosen CPUs when the choice changed since `mine`.
pub fn follow(mine: &mut u64) {
    let g = GEN.load(Ordering::Relaxed);
    if g == *mine {
        return;
    }
    *mine = g;
    let set = SET.lock().unwrap_or_else(|p| p.into_inner()).clone();
    pin(&set);
}

#[cfg(target_os = "linux")]
fn pin(cpus: &[usize]) {
    if cpus.is_empty() {
        return;
    }
    // SAFETY: cpu_set_t is plain data; the call sets the mask of this thread.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        for &c in cpus {
            libc::CPU_SET(c, &mut set);
        }
        if libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) != 0 {
            static TOLD: std::sync::Once = std::sync::Once::new();
            let e = std::io::Error::last_os_error();
            TOLD.call_once(|| crate::rdb_log(&format!("kv: connections cannot be kept to CPUs {cpus:?}: {e}")));
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn pin(_: &[usize]) {}

#[cfg(not(target_os = "linux"))]
pub fn start(_: Arc<crate::Kv>) {}

#[cfg(target_os = "linux")]
pub fn start(kv: Arc<crate::Kv>) {
    if std::env::var_os("KV_NO_CPU_FIT").is_some() {
        return;
    }
    look(&allowed(), std::time::Duration::from_millis(100));
    let _ = rdb_common::thread::Builder::new()
        .name("kv-cpufit".into())
        .spawn(move || {
            let mut mine = 0;
            while !kv.stop.load(Ordering::Relaxed) {
                for _ in 0..100 {
                    if kv.stop.load(Ordering::Relaxed) {
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(100));
                }
                follow(&mut mine);
                look(&allowed(), std::time::Duration::from_secs(1));
            }
        });
}

#[cfg(target_os = "linux")]
fn choose(set: Vec<usize>) {
    *SET.lock().unwrap_or_else(|p| p.into_inner()) = set;
    GEN.fetch_add(1, Ordering::Relaxed);
}

/// The CPUs of the quota, rounded up; None: no quota.
#[cfg(target_os = "linux")]
fn quota() -> Option<usize> {
    // (cgroup v2, then v1)
    let (q, p) = match rdb_common::sysinfo::cpu_quota() {
        Some(q) => (q, 1.0),
        None => {
            let q = std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us").ok()?;
            let p = std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us").ok()?;
            (q.trim().parse::<f64>().ok()?, p.trim().parse::<f64>().ok()?)
        }
    };
    (q > 0.0 && p > 0.0).then(|| ((q / p).ceil() as usize).max(1))
}

/// The CPUs this process may run on now: those of its first thread, which is never put on some of them here.
#[cfg(target_os = "linux")]
fn allowed() -> Vec<usize> {
    // SAFETY: cpu_set_t is plain data; the call reads the mask of this thread.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(libc::getpid(), std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
            return Vec::new();
        }
        (0..libc::CPU_SETSIZE as usize)
            .filter(|&c| libc::CPU_ISSET(c, &set))
            .collect()
    }
}

/// Per CPU (total, idle) ticks of `/proc/stat`, and this process's ticks (last entry, `usize::MAX`).
#[cfg(target_os = "linux")]
fn ticks() -> Option<Vec<(usize, u64, u64)>> {
    let s = std::fs::read_to_string("/proc/stat").ok()?;
    let mut out = Vec::new();
    for l in s.lines() {
        let mut it = l.split_whitespace();
        let Some(name) = it.next() else { continue };
        let Some(c) = name.strip_prefix("cpu").and_then(|x| x.parse::<usize>().ok()) else {
            continue;
        };
        let v: Vec<u64> = it.filter_map(|x| x.parse().ok()).collect();
        // (idle and iowait)
        let idle = v.get(3).copied().unwrap_or(0) + v.get(4).copied().unwrap_or(0);
        out.push((c, v.iter().take(8).sum(), idle));
    }
    // (utime and stime of this process, fields 14 and 15, after the name in parentheses)
    let st = std::fs::read_to_string("/proc/self/stat").ok()?;
    let rest = &st[st.rfind(')')? + 2..];
    let f: Vec<&str> = rest.split_whitespace().collect();
    let own = f.get(11)?.parse::<u64>().ok()? + f.get(12)?.parse::<u64>().ok()?;
    out.push((usize::MAX, own, 0));
    Some(out)
}

#[cfg(target_os = "linux")]
fn busy_of(a: &[(usize, u64, u64)], b: &[(usize, u64, u64)], c: usize) -> u64 {
    let get = |v: &[(usize, u64, u64)]| v.iter().find(|x| x.0 == c).map(|x| (x.1, x.2)).unwrap_or((0, 0));
    let ((ta, ia), (tb, ib)) = (get(a), get(b));
    tb.saturating_sub(ta).saturating_sub(ib.saturating_sub(ia))
}

/// The `n` least busy, in CPU order (ties: the lower CPU).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn least(busy: &[(usize, u64)], n: usize) -> Vec<usize> {
    let mut by: Vec<(u64, usize)> = busy.iter().map(|&(c, b)| (b, c)).collect();
    by.sort_unstable();
    let mut out: Vec<usize> = by.into_iter().take(n).map(|(_, c)| c).collect();
    out.sort_unstable();
    out
}

/// Fits the choice to the quota there is now and to what other processes do in the next `time`.
#[cfg(target_os = "linux")]
fn look(cpus: &[usize], time: std::time::Duration) {
    let set = SET.lock().unwrap_or_else(|p| p.into_inner()).clone();
    let n = quota().unwrap_or(cpus.len());
    let mut other = Vec::new();
    // (without a quota below the CPUs it does not matter who uses them)
    if n < cpus.len() {
        let Some(a) = ticks() else { return };
        std::thread::sleep(time);
        let Some(b) = ticks() else { return };
        // (our own ticks are taken as spread evenly over our CPUs)
        let share = busy_own(&a, &b) / set.len().max(1) as u64;
        other.extend(cpus.iter().map(|&c| {
            let own = if set.contains(&c) { share } else { 0 };
            (c, busy_of(&a, &b, c).saturating_sub(own))
        }));
    }
    if let Some(chosen) = next(&set, cpus, n, &other) {
        crate::rdb_log(&format!(
            "kv: {n} of {} CPUs may be used: connections run on CPUs {chosen:?}",
            cpus.len()
        ));
        choose(chosen);
    }
}

/// Which of `cpus` to run on from now on with a quota of `n`, when that is not `set` (empty: on any); `other`: how busy
/// other processes keep each.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn next(set: &[usize], cpus: &[usize], n: usize, other: &[(usize, u64)]) -> Option<Vec<usize>> {
    if n >= cpus.len() {
        // (the quota that was there is gone)
        return (!set.is_empty() && set != cpus).then(|| cpus.to_vec());
    }
    let better = least(other, n);
    // (some of them may be out of reach now)
    if set.len() != n || set.iter().any(|c| !cpus.contains(c)) {
        return Some(better);
    }
    let load = |s: &[usize]| -> u64 { other.iter().filter(|(c, _)| s.contains(c)).map(|x| x.1).sum() };
    // (a second has about 100 ticks a CPU: move for a gain of at least a third of a CPU)
    (better != set && load(set) > load(&better) + 33).then_some(better)
}

#[cfg(target_os = "linux")]
fn busy_own(a: &[(usize, u64, u64)], b: &[(usize, u64, u64)]) -> u64 {
    let get = |v: &[(usize, u64, u64)]| v.iter().find(|x| x.0 == usize::MAX).map_or(0, |x| x.1);
    get(b).saturating_sub(get(a))
}

#[cfg(test)]
mod tests {
    #[test]
    fn least_takes_the_least_busy_in_cpu_order() {
        assert_eq!(super::least(&[(0, 50), (1, 5), (2, 90), (3, 5)], 2), vec![1, 3]);
        assert_eq!(super::least(&[(0, 0), (1, 0), (2, 0)], 2), vec![0, 1]);
    }

    #[test]
    fn the_choice_follows_the_quota() {
        use super::next;
        let cpus = [0, 1, 2, 3];
        let busy = [(0, 50), (1, 5), (2, 90), (3, 5)];
        // (no quota: nothing is chosen; one comes, another one, and none again)
        assert_eq!(next(&[], &cpus, 4, &[]), None);
        assert_eq!(next(&[], &cpus, 2, &busy), Some(vec![1, 3]));
        assert_eq!(next(&[1, 3], &cpus, 2, &busy), None);
        assert_eq!(next(&[1, 3], &cpus, 3, &busy), Some(vec![0, 1, 3]));
        assert_eq!(next(&[0, 1, 3], &cpus, 1, &busy), Some(vec![1]));
        assert_eq!(next(&[1], &cpus, 8, &[]), Some(cpus.to_vec()));
        assert_eq!(next(&cpus, &cpus, 4, &[]), None);
        // (other CPUs than before)
        assert_eq!(
            next(&[1, 3], &[4, 5, 6], 2, &[(4, 9), (5, 0), (6, 0)]),
            Some(vec![5, 6])
        );
        assert_eq!(next(&[2, 3], &[3, 4], 2, &[]), Some(vec![3, 4]));
        // (other processes: only for a gain that is worth it)
        assert_eq!(next(&[0, 1], &cpus, 2, &busy), Some(vec![1, 3]));
        assert_eq!(next(&[0, 1], &cpus, 2, &[(0, 30), (1, 5), (2, 90), (3, 5)]), None);
    }
}
