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

/// The directories of the control group of the process (v2) up to the root of what is mounted, the own first. A
/// container sees its own at the root; a service of systemd, or a container in the namespace of the host, stands in a
/// directory of its own, and what limits it may be any of those above.
pub fn cgroups() -> Vec<std::path::PathBuf> {
    cgroups_of(
        &std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default(),
        std::path::Path::new("/sys/fs/cgroup"),
    )
}

fn cgroups_of(own: &str, root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let path = own.lines().find_map(|l| l.strip_prefix("0::")).unwrap_or("/");
    let mut at = root.to_path_buf();
    let mut out = vec![at.clone()];
    // (`..`: it is not below what is mounted here)
    for p in path.split('/').filter(|p| !p.is_empty()) {
        at.push(p);
        if p == ".." || !at.is_dir() {
            break;
        }
        out.push(at.clone());
    }
    out.reverse();
    out
}

/// The least number that `file` holds in the directories `of`.
fn least(of: &[std::path::PathBuf], file: &str) -> Option<u64> {
    let read = |d: &std::path::PathBuf| std::fs::read_to_string(d.join(file)).ok()?.trim().parse().ok();
    of.iter().filter_map(read).min()
}

fn cgroup_memory_limit() -> Option<u64> {
    let of = cgroups();
    // (`memory.high` slows the process down before it is ended)
    let new = least(&of, "memory.max")
        .into_iter()
        .chain(least(&of, "memory.high"))
        .min();
    new.or_else(|| {
        let old = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes").ok()?;
        old.trim().parse().ok()
    })
}

/// The CPUs that `cpu.max` of the own control group or one above lets the process use.
pub fn cpu_quota() -> Option<f64> {
    let read = |d: std::path::PathBuf| {
        let s = std::fs::read_to_string(d.join("cpu.max")).ok()?;
        let (q, p) = s.trim().split_once(' ')?;
        let (q, p): (f64, f64) = (q.parse().ok()?, p.parse().ok()?);
        (p > 0.0).then_some(q / p)
    };
    cgroups().into_iter().filter_map(read).min_by(f64::total_cmp)
}

/// Number of cores accounting for cgroup cpu.max and affinity.
pub fn available_cpus() -> usize {
    let n = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    cpu_quota().map_or(n, |q| n.min(q.ceil().max(1.0) as usize))
}

#[cfg(test)]
mod tests {
    #[test]
    fn sane() {
        assert!(super::total_memory() >= 64 << 20);
        assert!(super::available_cpus() >= 1);
    }

    #[test]
    fn the_limits_above_a_service_hold() {
        let root = std::env::temp_dir().join(format!("ryntar-cgroup-{}", std::process::id()));
        let own = root.join("system.slice/ryntar.service");
        std::fs::create_dir_all(&own).unwrap();
        std::fs::write(own.join("memory.max"), "max\n").unwrap();
        std::fs::write(root.join("system.slice/memory.max"), "3000\n").unwrap();
        let of = super::cgroups_of("1:name=systemd:/x\n0::/system.slice/ryntar.service\n", &root);
        assert_eq!(of, [own.clone(), root.join("system.slice"), root.clone()]);
        assert_eq!(super::least(&of, "memory.max"), Some(3000));
        std::fs::write(own.join("memory.max"), "2000\n").unwrap();
        assert_eq!(super::least(&of, "memory.max"), Some(2000));
        assert_eq!(super::least(&of, "memory.high"), None);
        // its own namespace, one that is not mounted here, version 1
        for own in ["0::/\n", "0::/../other\n", "0::/gone\n", "4:memory:/docker/x\n"] {
            assert_eq!(super::cgroups_of(own, &root), std::slice::from_ref(&root), "{own}");
        }
        std::fs::remove_dir_all(&root).unwrap();
    }
}
