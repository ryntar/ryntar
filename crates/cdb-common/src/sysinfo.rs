//! Memory and cores accounting for cgroups (Linux) / sysctl (macOS).

/// Amount of memory available to the process: min(RAM, cgroup limit).
pub fn total_memory() -> u64 {
    let phys = physical_memory();
    match cgroup_memory_limit() {
        Some(l) if l > 0 && l < phys => l,
        _ => phys,
    }
}

#[cfg(target_os = "linux")]
fn physical_memory() -> u64 {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|s| {
            s.lines().find(|l| l.starts_with("MemTotal:")).and_then(|l| {
                l.split_whitespace()
                    .nth(1)
                    .and_then(|kb| kb.parse::<u64>().ok())
                    .map(|kb| kb * 1024)
            })
        })
        .unwrap_or(8 << 30)
}

#[cfg(target_os = "macos")]
fn physical_memory() -> u64 {
    let mut size: u64 = 0;
    let mut len = std::mem::size_of::<u64>();
    // SAFETY: sysctlbyname writes at most `len` bytes into `size`; the name is a valid NUL-terminated C string.
    let rc = unsafe {
        libc::sysctlbyname(
            c"hw.memsize".as_ptr(),
            (&mut size as *mut u64).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc == 0 && size > 0 {
        size
    } else {
        8 << 30
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn physical_memory() -> u64 {
    8 << 30
}

fn cgroup_memory_limit() -> Option<u64> {
    for p in [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ] {
        if let Ok(s) = std::fs::read_to_string(p) {
            if let Ok(v) = s.trim().parse::<u64>() {
                return Some(v);
            }
        }
    }
    None
}

/// Number of cores accounting for cgroup cpu.max and affinity.
pub fn available_cpus() -> usize {
    let n = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        let mut it = s.split_whitespace();
        if let (Some(q), Some(p)) = (it.next(), it.next()) {
            if let (Ok(q), Ok(p)) = (q.parse::<f64>(), p.parse::<f64>()) {
                if p > 0.0 {
                    return n.min((q / p).ceil().max(1.0) as usize);
                }
            }
        }
    }
    n
}

#[cfg(test)]
mod tests {
    #[test]
    fn sane() {
        assert!(super::total_memory() >= 64 << 20);
        assert!(super::available_cpus() >= 1);
    }
}
