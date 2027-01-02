//! Pages of mapped files that cannot be read.
//!
//! A bad sector, an I/O error of a network volume or a file cut short from outside raises SIGBUS at the instruction
//! that touches the page, which by default ends the process. Here such a page is replaced by zeros and its mapping is
//! marked: whoever used it asks [`count`] afterwards and throws its result away, and [`files`] names what is damaged.
//! A file that is not what was written, and is found so as it is opened, is [`note`]d: who opens it has an error.
//! Any other SIGBUS goes to the handler that was there before (that of the standard library reports a stack overflow).
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicPtr, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// The place of a mapping in the list the handler looks through. Never freed, so that the handler needs no lock.
pub(crate) struct Slot {
    /// 0: not taken
    start: AtomicUsize,
    len: AtomicUsize,
    failed: AtomicBool,
    path: Mutex<PathBuf>,
    next: AtomicPtr<Slot>,
}

static SLOTS: AtomicPtr<Slot> = AtomicPtr::new(std::ptr::null_mut());
static FREE: Mutex<Vec<&'static Slot>> = Mutex::new(Vec::new());
static COUNT: AtomicU64 = AtomicU64::new(0);
static PAGE: AtomicUsize = AtomicUsize::new(0);
static BEFORE: OnceLock<libc::sigaction> = OnceLock::new();

/// How many pages of mapped files could not be read since the start.
pub fn count() -> u64 {
    COUNT.load(Ordering::Acquire)
}

/// The damaged files: the mapped ones with such pages, and those that were [`note`]d.
pub fn files() -> Vec<PathBuf> {
    let failed = slots().filter(|s| s.start.load(Ordering::Acquire) != 0 && s.failed.load(Ordering::Acquire));
    let mut all: Vec<PathBuf> = failed
        .map(|s| s.path.lock().unwrap_or_else(|p| p.into_inner()).clone())
        .collect();
    all.extend(NOTED.lock().unwrap_or_else(|p| p.into_inner()).iter().cloned());
    all
}

/// Files that were damaged when somebody opened them. (Few: what they belong to is closed then.)
static NOTED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
static NOTES: AtomicU64 = AtomicU64::new(0);

/// A file is damaged, and who wants to open it gets an error.
pub fn note(path: &Path) {
    let mut noted = NOTED.lock().unwrap_or_else(|p| p.into_inner());
    if !noted.iter().any(|p| p == path) {
        noted.push(path.to_path_buf());
    }
    NOTES.fetch_add(1, Ordering::AcqRel);
}

/// How many times that happened since the start.
pub fn notes() -> u64 {
    NOTES.load(Ordering::Acquire)
}

/// The file is written anew, or gone.
pub(crate) fn forget(path: &Path) {
    if NOTES.load(Ordering::Acquire) > 0 {
        NOTED.lock().unwrap_or_else(|p| p.into_inner()).retain(|p| p != path);
    }
}

fn slots() -> impl Iterator<Item = &'static Slot> {
    let mut at = SLOTS.load(Ordering::Acquire);
    std::iter::from_fn(move || {
        // SAFETY: the list holds only leaked slots, which live as long as the process.
        let s = unsafe { at.cast_const().as_ref() }?;
        at = s.next.load(Ordering::Acquire);
        Some(s)
    })
}

impl Slot {
    /// Registers `len` bytes mapped at `start`.
    pub(crate) fn take(start: usize, len: usize, path: &Path) -> &'static Slot {
        install();
        let free = FREE.lock().unwrap_or_else(|p| p.into_inner()).pop();
        let s = free.unwrap_or_else(|| {
            let s: &'static Slot = Box::leak(Box::new(Slot {
                start: AtomicUsize::new(0),
                len: AtomicUsize::new(0),
                failed: AtomicBool::new(false),
                path: Mutex::new(PathBuf::new()),
                next: AtomicPtr::new(std::ptr::null_mut()),
            }));
            let this = std::ptr::from_ref(s).cast_mut();
            let mut head = SLOTS.load(Ordering::Acquire);
            loop {
                s.next.store(head, Ordering::Release);
                match SLOTS.compare_exchange(head, this, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => break s,
                    Err(h) => head = h,
                }
            }
        });
        *s.path.lock().unwrap_or_else(|p| p.into_inner()) = path.to_path_buf();
        s.failed.store(false, Ordering::Relaxed);
        s.len.store(len, Ordering::Release);
        s.start.store(start, Ordering::Release);
        s
    }

    /// Before the memory is unmapped.
    pub(crate) fn release(&'static self) {
        self.start.store(0, Ordering::Release);
        FREE.lock().unwrap_or_else(|p| p.into_inner()).push(self);
    }

    pub(crate) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }
}

fn install() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // SAFETY: sysconf has no preconditions.
        let page = (unsafe { libc::sysconf(libc::_SC_PAGESIZE) }).max(1) as usize;
        PAGE.store(page, Ordering::Release);
        // SAFETY: a zeroed sigaction is a valid value of the type (plain numbers and a null handler).
        let mut old: libc::sigaction = unsafe { std::mem::zeroed() };
        // SAFETY: only reads the current handler into a valid struct.
        if unsafe { libc::sigaction(libc::SIGBUS, std::ptr::null(), &mut old) } != 0 {
            return;
        }
        let _ = BEFORE.set(old);
        // SAFETY: as above.
        let mut new: libc::sigaction = unsafe { std::mem::zeroed() };
        let handler: extern "C" fn(libc::c_int, *mut libc::siginfo_t, *mut libc::c_void) = on_bus;
        new.sa_sigaction = handler as *const () as usize;
        new.sa_flags = libc::SA_SIGINFO | libc::SA_ONSTACK;
        // SAFETY: `new` is fully set, and the handler only does what is allowed in a signal handler: atomics, mmap
        // (a bare system call) and sigaction.
        unsafe {
            libc::sigemptyset(&mut new.sa_mask);
            libc::sigaction(libc::SIGBUS, &new, std::ptr::null_mut());
        }
    });
}

extern "C" fn on_bus(sig: libc::c_int, info: *mut libc::siginfo_t, context: *mut libc::c_void) {
    // SAFETY: the kernel passes a valid siginfo to a handler set with SA_SIGINFO.
    let at = unsafe { (*info).si_addr() } as usize;
    let page = PAGE.load(Ordering::Acquire).max(1);
    // SAFETY: errno of this thread; the interrupted code finds it as it was.
    let errno = std::io::Error::last_os_error().raw_os_error();
    let ours = slots().find(|s| {
        let start = s.start.load(Ordering::Acquire);
        let len = s.len.load(Ordering::Acquire).div_ceil(page) * page;
        start != 0 && at >= start && at - start < len && s.start.load(Ordering::Acquire) == start
    });
    if let Some(s) = ours {
        // (before the page reads as zeros: who sees them finds the failure told)
        s.failed.store(true, Ordering::Release);
        COUNT.fetch_add(1, Ordering::AcqRel);
        let flags = libc::MAP_PRIVATE | libc::MAP_ANON | libc::MAP_FIXED;
        // SAFETY: the page lies inside a live mapping of ours (the faulting code borrows it, so it is not unmapped
        // meanwhile), whose memory is only ever read.
        let p = unsafe { libc::mmap((at / page * page) as *mut _, page, libc::PROT_READ, flags, -1, 0) };
        if p != libc::MAP_FAILED {
            set_errno(errno);
            return;
        }
    }
    let old = BEFORE.get();
    match old.map(|o| (o.sa_sigaction, o.sa_flags)) {
        Some((f, flags)) if f != libc::SIG_DFL && f != libc::SIG_IGN => {
            if flags & libc::SA_SIGINFO != 0 {
                // SAFETY: the address of a handler installed with SA_SIGINFO, which has this signature.
                let f: extern "C" fn(libc::c_int, *mut libc::siginfo_t, *mut libc::c_void) =
                    unsafe { std::mem::transmute(f) };
                f(sig, info, context);
            } else {
                // SAFETY: the address of a handler installed without SA_SIGINFO, which has this signature.
                let f: extern "C" fn(libc::c_int) = unsafe { std::mem::transmute(f) };
                f(sig);
            }
        }
        // the instruction is run again, and the process ends as it would have
        // SAFETY: a zeroed sigaction with SIG_DFL is a valid one.
        _ => unsafe {
            let mut d: libc::sigaction = std::mem::zeroed();
            d.sa_sigaction = libc::SIG_DFL;
            libc::sigaction(sig, &d, std::ptr::null_mut());
        },
    }
}

fn set_errno(e: Option<i32>) {
    let Some(e) = e else { return };
    #[cfg(target_os = "macos")]
    // SAFETY: the address of errno of this thread is always valid.
    unsafe {
        *libc::__error() = e
    };
    #[cfg(target_os = "linux")]
    // SAFETY: as above.
    unsafe {
        *libc::__errno_location() = e
    };
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    let _ = e;
}
