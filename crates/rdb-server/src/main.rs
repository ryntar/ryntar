//! ryntar-server: the server of the `rdb_server` library as a program. What belongs to a process rather than to a
//! library is here: the allocator, the limit of open files, the log settings, signals and exit codes.
use rdb_common::log::{Level, Module};
use rdb_server::{Allocator, Config, Error, Server};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[global_allocator]
static GLOBAL: Allocator<mimalloc::MiMalloc> = Allocator(mimalloc::MiMalloc);

/// Keeps freed memory for a second before returning it to the system (mimalloc's default is 10 ms). A
/// request every half second otherwise faulted in its score columns afresh each time: the 90th percentile of a
/// phrase query went from 3 to 7 ms. `MIMALLOC_PURGE_DELAY` still overrides it.
fn tune_allocator() {
    // (a second of freed memory is a fifth of a small container)
    let delay = if small_memory() { 50 } else { 1000 };
    unsafe extern "C" {
        fn mi_option_set(option: i32, value: std::ffi::c_long);
    }
    // `mi_option_purge_delay` in mimalloc.h (v2 and v3)
    const PURGE_DELAY: i32 = 15;
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_none() {
        // SAFETY: sets a numeric option; mimalloc reads it on its next purge
        unsafe { mi_option_set(PURGE_DELAY, delay) };
    }
}

/// Less than 2 GB of memory, of the machine or the container.
fn small_memory() -> bool {
    rdb_common::sysinfo::total_memory() < 2 << 30
}

/// Huge pages off: the kernel charges a huge page whole while any part of it is in use. Each thread has regions of its
/// own in the allocator, so a connection that held 256 KB took 4 MB, which no counter saw: 1,500 of them ended a server
/// with 2.5 GB. (90 to 170 MB of a 512 MB container after a load, too.) To be called before threads start and anything
/// large is allocated.
fn tune_huge_pages() {
    #[cfg(target_os = "linux")]
    // SAFETY: sets an attribute of the process, no pointers involved
    unsafe {
        libc::prctl(libc::PR_SET_THP_DISABLE, 1, 0, 0, 0)
    };
}

/// Returns the freed memory the allocator keeps to the system.
fn release_memory() {
    unsafe extern "C" {
        fn mi_collect(force: bool);
    }
    // SAFETY: may be called from any thread at any time; works on memory that is free already
    unsafe { mi_collect(true) };
}

/// Raises the soft limit of open files to the hard limit (on macOS also capped by `kern.maxfilesperproc`),
/// as search engines need: every open segment holds file descriptors, and a shell or tmux on macOS starts
/// processes with a soft limit of 256. Returns the limit in force.
#[cfg(unix)]
fn raise_open_files_limit() -> u64 {
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes into the struct passed by pointer
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } != 0 {
        return 0;
    }
    let want = rl.rlim_max;
    #[cfg(target_os = "macos")]
    let want = {
        let mut per_proc: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>();
        // SAFETY: reads one int sysctl into a buffer of its size
        let ok = unsafe {
            libc::sysctlbyname(
                c"kern.maxfilesperproc".as_ptr(),
                (&mut per_proc as *mut libc::c_int).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        } == 0;
        if ok && per_proc > 0 {
            want.min(per_proc as libc::rlim_t)
        } else {
            want
        }
    };
    if want > rl.rlim_cur {
        let new = libc::rlimit {
            rlim_cur: want,
            rlim_max: rl.rlim_max,
        };
        // SAFETY: setrlimit reads the struct passed by pointer; raising the soft limit up to the hard one is allowed
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &new) } == 0 {
            return want;
        }
    }
    rl.rlim_cur
}

#[cfg(not(unix))]
fn raise_open_files_limit() -> u64 {
    0
}

fn fail(e: Error) -> ! {
    eprintln!("error: {e}");
    std::process::exit(if matches!(e, Error::Listen(_)) { 1 } else { 2 });
}

fn main() {
    tune_huge_pages();
    tune_allocator();
    let args = std::env::args_os().skip(1).map(std::ffi::OsString::into_string);
    let args: Result<Vec<String>, _> = args.collect();
    let args = args.unwrap_or_else(|a| fail(Error::Config(format!("the argument {a:?} is not UTF-8"))));
    if args.first().is_some_and(|a| a == rdb_server::READ_FILE) {
        std::process::exit(rdb_server::read_file());
    }
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print!("{}", rdb_server::help());
        return;
    }
    if args.iter().any(|a| a == "--version") {
        println!("ryntar-server {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    rdb_server::init_logging(&args).unwrap_or_else(|e| fail(e));
    let open_files = raise_open_files_limit();
    if open_files != 0 && open_files < 32_768 {
        // (Elasticsearch asks for 65535 in production mode; macOS caps a process at kern.maxfilesperproc,
        // 61440 by default, so only a limit well below that is worth a warning)
        rdb_common::log!(Module::Core, Level::Warn,
            "the open files limit is low: segments may fail to open under load; raise it (ulimit -n 65535)";
            limit = open_files.to_string().as_str());
    }
    let mut config = Config::from_args(&args).unwrap_or_else(|e| fail(e));
    config.release_memory = Some(release_memory);
    // (on Linux this program stays there when its file is replaced by a newer one)
    config.read_files_with = match cfg!(target_os = "linux") && std::path::Path::new("/proc/self/exe").exists() {
        true => Some("/proc/self/exe".into()),
        false => std::env::current_exe().ok(),
    };
    // SIGTERM/SIGINT: the server stops only after the node has left the cluster. Registered before the start: a
    // signal that arrives during it stops the server as soon as it has started
    let term = Arc::new(AtomicBool::new(false));
    for sig in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
        let _ = signal_hook::flag::register(sig, term.clone());
    }
    config.stop_waiting = Some(term.clone());
    let server = match Server::builder(config).start() {
        Ok(s) => s,
        Err(e) if term.load(Ordering::Relaxed) => {
            rdb_common::log!(Module::Core, Level::Info, "stopped before the start was done"; reason = e.to_string().as_str());
            std::process::exit(0);
        }
        Err(e) => fail(e),
    };
    let stop = server.stop_handle();
    rdb_common::thread::spawn(move || {
        while !term.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(100));
        }
        stop.stop();
    });
    // (running requests end, and what they wrote after the first flush is written out too)
    if let Err(e) = server.shutdown_at_stop() {
        rdb_common::log!(Module::Core, Level::Error, "shutdown is not clean"; error = e.to_string().as_str());
        std::process::exit(1);
    }
    std::process::exit(0);
}
