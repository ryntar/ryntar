//! Under a CPU quota of the cgroup (a container's `--cpus`, a pod's CPU limit) smaller than the CPUs the
//! process may run on, the connection threads are kept to as many CPUs as the quota. Spread over all CPUs, 50
//! busy threads use a period's quota up in its first part and then all wait for the next: half the
//! throughput, and stalls of a period (100 ms) at p99.9. The CPUs are the least busy ones; every 10 seconds
//! the choice is looked at again, with the load of other processes on each CPU, and threads move at their
//! next command. `KV_NO_CPU_FIT` turns it off.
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
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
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
    let Some(n) = quota() else { return };
    let cpus = allowed();
    if cpus.len() <= n {
        return;
    }
    let Some(a) = ticks() else { return };
    std::thread::sleep(std::time::Duration::from_millis(100));
    let Some(b) = ticks() else { return };
    let busy: Vec<(usize, u64)> = cpus.iter().map(|&c| (c, busy_of(&a, &b, c))).collect();
    let chosen = least(&busy, n);
    eprintln!(
        "kv: a CPU quota of {n} of {} CPUs: connections run on CPUs {chosen:?}",
        cpus.len()
    );
    choose(chosen);
    let _ = cdb_common::thread::Builder::new()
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
                rebalance(&cpus, n);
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
    let (q, p) = match std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        Ok(s) => {
            let mut it = s.split_whitespace();
            (it.next()?.parse::<f64>().ok()?, it.next()?.parse::<f64>().ok()?)
        }
        Err(_) => {
            let q = std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us").ok()?;
            let p = std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us").ok()?;
            (q.trim().parse::<f64>().ok()?, p.trim().parse::<f64>().ok()?)
        }
    };
    (q > 0.0 && p > 0.0).then(|| ((q / p).ceil() as usize).max(1))
}

/// The CPUs this process may run on.
#[cfg(target_os = "linux")]
fn allowed() -> Vec<usize> {
    // SAFETY: cpu_set_t is plain data; the call reads the mask of this thread.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        if libc::sched_getaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &mut set) != 0 {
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

/// Moves to other CPUs when other processes keep ours much busier than the least busy ones.
#[cfg(target_os = "linux")]
fn rebalance(cpus: &[usize], n: usize) {
    let Some(a) = ticks() else { return };
    std::thread::sleep(std::time::Duration::from_secs(1));
    let Some(b) = ticks() else { return };
    let own = busy_own(&a, &b);
    let set = SET.lock().unwrap_or_else(|p| p.into_inner()).clone();
    // (our own ticks are taken as spread evenly over our CPUs)
    let share = own / set.len().max(1) as u64;
    let other: Vec<(usize, u64)> = cpus
        .iter()
        .map(|&c| {
            let busy = busy_of(&a, &b, c);
            (
                c,
                if set.contains(&c) {
                    busy.saturating_sub(share)
                } else {
                    busy
                },
            )
        })
        .collect();
    let load = |s: &[usize]| -> u64 { other.iter().filter(|(c, _)| s.contains(c)).map(|x| x.1).sum() };
    let better = least(&other, n);
    // (a second has about 100 ticks a CPU: move for a gain of at least a third of a CPU)
    if better != set && load(&set) > load(&better) + 33 {
        eprintln!("kv: other processes use CPUs {set:?}: connections move to {better:?}");
        choose(better);
    }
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
}
