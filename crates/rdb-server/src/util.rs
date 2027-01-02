//! Small helpers: name patterns, murmur3 (routing as in ES), time, identifiers.
use crate::error::{EsError, EsResult};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};

/// Pattern with `*` (and `?`).
pub fn wildcard(pattern: &str, s: &str) -> bool {
    compare::<true>(pattern.as_bytes(), s.as_bytes()).0
}

/// The same of a pattern in which a `?` is only itself.
pub fn stars(pattern: &str, s: &str) -> bool {
    compare::<false>(pattern.as_bytes(), s.as_bytes()).0
}

/// Whether the pattern `p` matches `t`, and the steps it took; `ONE`: a `?` stands for any character.
#[inline]
fn compare<const ONE: bool>(p: &[u8], t: &[u8]) -> (bool, usize) {
    let mut steps = 0;
    let (mut pi, mut ti, mut star, mut mark) = (0usize, 0usize, usize::MAX, 0usize);
    while ti < t.len() {
        steps += 1;
        if ONE && pi < p.len() && p[pi] == b'?' {
            pi += 1;
            ti = after_char(t, ti);
        } else if pi < p.len() && p[pi] != b'*' && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star = pi;
            mark = ti;
            pi += 1;
        } else if star != usize::MAX {
            pi = star + 1;
            mark = if ONE { after_char(t, mark) } else { mark + 1 };
            ti = mark;
        } else {
            return (false, steps);
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    (pi == p.len(), steps)
}

/// Where the character of the text `t` ends that begins at `i`.
#[inline]
pub(crate) fn after_char(t: &[u8], i: usize) -> usize {
    let rest = t[i + 1..].iter();
    i + 1 + rest.take_while(|b| **b & 0xC0 == 0x80).count()
}

/// The steps that the patterns of one request may take together, each compared with many names: less than a second.
const NAME_STEPS: usize = 200_000_000;

/// What is left of [`NAME_STEPS`] for one request. (Those that a thread is done with serve another one.)
type Steps = &'static std::sync::atomic::AtomicUsize;

/// The counter of a thread for the requests it takes.
struct OwnSteps(Steps);

static FREE_STEPS: std::sync::Mutex<Vec<Steps>> = std::sync::Mutex::new(Vec::new());

impl OwnSteps {
    fn new() -> OwnSteps {
        let free = FREE_STEPS.lock().unwrap_or_else(|p| p.into_inner()).pop();
        OwnSteps(free.unwrap_or_else(|| Box::leak(Box::default())))
    }
}

impl Drop for OwnSteps {
    fn drop(&mut self) {
        FREE_STEPS.lock().unwrap_or_else(|p| p.into_inner()).push(self.0);
    }
}

thread_local! {
    static OWN_STEPS: OwnSteps = OwnSteps::new();
    /// What is left for the request on this thread; `None`: it is none.
    static STEPS: std::cell::Cell<Option<Steps>> = const { std::cell::Cell::new(None) };
    /// The same of the request that this thread does a part of, see [`Clock`]. Only what [`names_of_all`] runs counts there:
    /// a search looks at the fields of each segment, and of ten thousand segments that is no fault of the request.
    static STEPS_OF: std::cell::Cell<Option<Steps>> = const { std::cell::Cell::new(None) };
}

/// A request begins (ends) on this thread, see [`named`].
pub fn count_names(on: bool) {
    STEPS.set(on.then(|| {
        OWN_STEPS.with(|o| {
            o.0.store(NAME_STEPS, std::sync::atomic::Ordering::Relaxed);
            o.0
        })
    }));
}

/// Runs a part of a long request that is as much as a request itself: a batch of a reindex.
pub fn names_anew<T>(f: impl FnOnce() -> T) -> T {
    struct Back(Option<(Steps, usize)>);
    impl Drop for Back {
        fn drop(&mut self) {
            if let Some((s, n)) = self.0 {
                s.store(n, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
    let _back = Back(
        STEPS
            .get()
            .map(|s| (s, s.swap(NAME_STEPS, std::sync::atomic::Ordering::Relaxed))),
    );
    f()
}

/// Runs a part of a request, on whatever thread, whose comparisons of names count for it.
pub fn names_of_all<T>(f: impl FnOnce() -> T) -> T {
    struct Back(Option<Steps>);
    impl Drop for Back {
        fn drop(&mut self) {
            STEPS.set(self.0);
        }
    }
    let _back = Back(STEPS.replace(STEPS.get().or(STEPS_OF.get())));
    f()
}

/// Runs the part of a search that another node asked for: its names are counted here as for a request, those that count for
/// all of it ([`names_of_all`]).
pub fn names_of_part<T>(f: impl FnOnce() -> T) -> T {
    struct Back(Option<Steps>);
    impl Drop for Back {
        fn drop(&mut self) {
            STEPS_OF.set(self.0);
        }
    }
    let own = OWN_STEPS.with(|o| o.0);
    own.store(NAME_STEPS, std::sync::atomic::Ordering::Relaxed);
    let _back = Back(STEPS_OF.replace(Some(own)));
    f()
}

/// Takes `n` of the steps that are left; how many there were.
#[inline]
fn take_steps(n: usize) -> Option<usize> {
    use std::sync::atomic::Ordering::Relaxed;
    let s = STEPS.get()?;
    // (threads of one request may take the same ones: it is a limit, no account)
    let left = s.load(Relaxed);
    s.store(left.saturating_sub(n), Relaxed);
    Some(left)
}

/// `n` steps are taken for a pattern of the request or for what it names; the request ends here where all of them together
/// are too many.
pub fn name_steps(n: usize) {
    let Some(left) = take_steps(n) else { return };
    if left < n && crate::memgov::may_raise() {
        crate::memgov::raise(EsError::illegal(
            "the request has too many or too long patterns to compare with all names",
        ));
    }
}

/// [`name_steps`] where the error is returned: also where a request must not be ended from within.
pub fn try_name_steps(n: usize) -> EsResult<()> {
    let Some(left) = take_steps(n) else { return Ok(()) };
    if left <= n {
        return Err(EsError::illegal(
            "the request has too many or too long patterns to compare with all names",
        ));
    }
    Ok(())
}

/// [`wildcard`] of a pattern of the request with a name that is there: an index, an alias, a field. There may be a hundred
/// thousand of both, and each comparison may take the product of their lengths, so all of a request are counted together,
/// here, where they are made. Only `*` is a wildcard in the names of Elasticsearch: a `?` is a letter no name has. (What is compared for each document or each value has a limit of its own.)
pub fn named(pattern: &str, s: &str) -> bool {
    let (p, t) = (pattern.as_bytes(), s.as_bytes());
    if p == b"*" {
        name_steps(1);
        return true;
    }
    // (it differs before the first `*`: most do)
    let fixed = p.iter().take_while(|b| **b != b'*').count();
    if !t.starts_with(&p[..fixed]) {
        name_steps(2 + fixed / 16);
        return false;
    }
    if fixed == p.len() {
        name_steps(2 + fixed / 16);
        return fixed == t.len();
    }
    // (more letters than the name has never match, however they are looked at)
    let letters = p.iter().filter(|b| **b != b'*').count();
    if letters > t.len() {
        name_steps(2 + p.len() / 4);
        return false;
    }
    let (found, steps) = compare::<false>(p, t);
    name_steps(2 + p.len() / 4 + steps);
    found
}
/// MurmurHash3 x86 32-bit (seed 0), like `StringHelper.murmurhash3_x86_32` in Lucene.
pub fn murmur3_x86_32(data: &[u8], seed: u32) -> i32 {
    let (c1, c2) = (0xcc9e2d51u32, 0x1b873593u32);
    let mut h = seed;
    let n = data.len() / 4;
    for i in 0..n {
        let mut k = u32::from_le_bytes([data[4 * i], data[4 * i + 1], data[4 * i + 2], data[4 * i + 3]]);
        k = k.wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
        h ^= k;
        h = h.rotate_left(13).wrapping_mul(5).wrapping_add(0xe6546b64);
    }
    let tail = &data[n * 4..];
    let mut k = 0u32;
    if tail.len() >= 3 {
        k ^= (tail[2] as u32) << 16;
    }
    if tail.len() >= 2 {
        k ^= (tail[1] as u32) << 8;
    }
    if !tail.is_empty() {
        k ^= tail[0] as u32;
        k = k.wrapping_mul(c1).rotate_left(15).wrapping_mul(c2);
        h ^= k;
    }
    murmur3_mix(h ^ data.len() as u32) as i32
}

/// The last step of MurmurHash3.
pub fn murmur3_mix(mut h: u32) -> u32 {
    h ^= h >> 16;
    h = h.wrapping_mul(0x85ebca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2ae35);
    h ^ h >> 16
}

/// MurmurHash3 x64 128-bit: both halves.
pub fn murmur3_x64_128(data: &[u8], seed: u64) -> (u64, u64) {
    const C1: u64 = 0x87c3_7b91_1142_53d5;
    const C2: u64 = 0x4cf5_ad43_2745_937f;
    let mix1 = |k: u64| k.wrapping_mul(C1).rotate_left(31).wrapping_mul(C2);
    let mix2 = |k: u64| k.wrapping_mul(C2).rotate_left(33).wrapping_mul(C1);
    let word = |b: &[u8]| b.iter().rev().fold(0u64, |w, &x| w << 8 | x as u64);
    let (mut h1, mut h2) = (seed, seed);
    let mut blocks = data.chunks_exact(16);
    for b in &mut blocks {
        h1 ^= mix1(word(&b[..8]));
        h1 = h1
            .rotate_left(27)
            .wrapping_add(h2)
            .wrapping_mul(5)
            .wrapping_add(0x52dc_e729);
        h2 ^= mix2(word(&b[8..]));
        h2 = h2
            .rotate_left(31)
            .wrapping_add(h1)
            .wrapping_mul(5)
            .wrapping_add(0x3849_5ab5);
    }
    let tail = blocks.remainder();
    h2 ^= mix2(word(tail.get(8..).unwrap_or(&[])));
    h1 ^= mix1(word(&tail[..tail.len().min(8)]));
    h1 ^= data.len() as u64;
    h2 ^= data.len() as u64;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    let fin = |mut k: u64| {
        k = (k ^ k >> 33).wrapping_mul(0xff51_afd7_ed55_8ccd);
        k = (k ^ k >> 33).wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        k ^ k >> 33
    };
    (h1, h2) = (fin(h1), fin(h2));
    h1 = h1.wrapping_add(h2);
    (h1, h2.wrapping_add(h1))
}

/// Default number of "routing shards" (like `MetadataCreateIndexService.calculateNumRoutingShards`).
pub fn routing_num_shards(shards: u32) -> u32 {
    // ES 9.5.7 (the test bench reference): index.number_of_routing_shards defaults to number_of_shards
    // (checked via _settings?include_defaults=true), not to the 2^k multiple of 7.x/8.x.
    shards.max(1)
}

/// Shard of a document by `_id`: murmur3 of the UTF-16 string (low byte first), as in ES.
pub fn shard_for_id(id: &str, shards: u32) -> u32 {
    if shards <= 1 {
        return 0;
    }
    let mut bytes = Vec::with_capacity(id.len() * 2);
    for u in id.encode_utf16() {
        bytes.push(u as u8);
        bytes.push((u >> 8) as u8);
    }
    let h = murmur3_x86_32(&bytes, 0);
    let rns = routing_num_shards(shards) as i32;
    let factor = rns / shards as i32;
    (h.rem_euclid(rns) / factor) as u32
}

pub fn now_ms() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

/// An identifier of 20 characters, as those of Elasticsearch: a number drawn once per process, the time in milliseconds
/// and a counter. Identifiers generated one after another differ in their last characters only, so the id file
/// of a segment (front-coded in row order) stores a few bytes for each; a hash of every identifier in its place
/// cost five incompressible bytes per document.
pub fn new_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    static NODE: rdb_common::sync::OnceLock<u128> = rdb_common::sync::OnceLock::new();
    let node = *NODE.get_or_init(|| {
        let ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let here = &SEQ as *const AtomicU64 as u64;
        let h = rdb_common::hash::hash_u64(ns ^ ((std::process::id() as u64) << 32) ^ here.rotate_left(17));
        u128::from(h >> 38)
    });
    let seq = SEQ.fetch_add(1, Ordering::Relaxed) as u32;
    let t = now_ms() as u64 & ((1 << 42) - 1);
    // 26 bits of the process, 42 of the time in milliseconds, 32 of the number; five in a character. Small letters only:
    // indices, snapshots and temporary files are called so, and two names that differ in the case of a letter are one file
    // on a disk of macOS or Windows.
    const A: &[u8; 32] = b"0123456789abcdefghijklmnopqrstuv";
    let all = node << 74 | u128::from(t) << 32 | u128::from(seq);
    (0..20)
        .rev()
        .map(|k| A[(all >> (5 * k)) as usize & 31] as char)
        .collect()
}

pub fn uuid() -> String {
    new_id().chars().take(22).collect()
}

thread_local! {
    static BY: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) };
    /// The connection the work of the thread is for, if it is for nobody else ([`for_client`]).
    static CLIENT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    /// When the thread looked last whether that client is there.
    static LOOKED: std::cell::Cell<Option<std::time::Instant>> = const { std::cell::Cell::new(None) };
    /// A request runs on this thread: what it asks of the server itself is a part of it.
    static WITHIN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Moves on about every [`TICK`] while there is a clock to look at ([`Ticking`]): who compares it with what it was sees
/// without a count of its own work, which may miss some, that it is time to look.
static TICKS: AtomicU32 = AtomicU32::new(0);
const TICK: std::time::Duration = std::time::Duration::from_millis(10);

/// The threads that have a clock.
static CLOCKS: AtomicUsize = AtomicUsize::new(0);
/// The thread that moves [`TICKS`]; `None`: there could be none (then the counts of [`paced`] and [`Pace`] are all).
static TICKER: rdb_common::sync::OnceLock<Option<std::thread::Thread>> = rdb_common::sync::OnceLock::new();
/// It sleeps until it is woken.
static ASLEEP: AtomicBool = AtomicBool::new(false);

/// Held by a thread as long as it has a clock.
struct Ticking;

impl Ticking {
    fn new() -> Ticking {
        CLOCKS.fetch_add(1, Ordering::SeqCst);
        let ticker = TICKER.get_or_init(|| {
            let run = rdb_common::thread::Builder::new().name("ticker".into()).spawn(tick);
            run.ok().map(|t| t.thread().clone())
        });
        // (most of the time it is awake: see [`tick`])
        if let (true, Some(t)) = (ASLEEP.load(Ordering::SeqCst), ticker) {
            t.unpark();
        }
        Ticking
    }
}

impl Drop for Ticking {
    fn drop(&mut self) {
        CLOCKS.fetch_sub(1, Ordering::SeqCst);
    }
}

fn tick() {
    // (one request after the other does not wake it each time)
    const IDLE: u32 = 100;
    let mut idle = 0;
    loop {
        std::thread::sleep(TICK);
        TICKS.fetch_add(1, Ordering::Relaxed);
        idle = match CLOCKS.load(Ordering::SeqCst) {
            0 => idle + 1,
            _ => 0,
        };
        if idle == IDLE {
            idle = 0;
            ASLEEP.store(true, Ordering::SeqCst);
            // (a thread that came before that has not seen it asleep)
            while CLOCKS.load(Ordering::SeqCst) == 0 {
                std::thread::park();
            }
            ASLEEP.store(false, Ordering::SeqCst);
        }
    }
}

/// What the time is for those who only ask whether it went on.
#[inline(always)]
pub fn ticks() -> u32 {
    TICKS.load(Ordering::Relaxed)
}

/// To look asks the system: not more often than this.
const LOOK_AGAIN: std::time::Duration = std::time::Duration::from_millis(50);

struct Expired;

/// When the work of a thread has to be over ([`finished_by`]) and whom it is for ([`for_client`]), for the threads that do
/// a part of it.
#[derive(Clone, Copy, Debug)]
pub struct Clock(Option<std::time::Instant>, Option<Steps>, Option<u64>);

impl Clock {
    pub fn current() -> Clock {
        Clock(
            BY.with(std::cell::Cell::get),
            STEPS.get().or(STEPS_OF.get()),
            CLIENT.get(),
        )
    }

    /// Runs `f`, which is a part of that work.
    pub fn run<T>(self, f: impl FnOnce() -> T) -> T {
        struct Back(Clock);
        impl Drop for Back {
            fn drop(&mut self) {
                BY.with(|u| u.set(self.0 .0));
                STEPS_OF.set(self.0 .1);
                CLIENT.set(self.0 .2);
            }
        }
        let before = Clock(
            BY.with(|u| u.replace(self.0)),
            STEPS_OF.replace(self.1),
            CLIENT.replace(self.2),
        );
        let first = !before.is_on() && self.is_on();
        let _back = Back(before);
        let _ticking = first.then(|| {
            // (it has not worked yet)
            SEEN.set(ticks());
            Ticking::new()
        });
        f()
    }

    fn is_on(&self) -> bool {
        self.0.is_some() || self.2.is_some()
    }

    /// The same work with another end.
    fn until(self, end: Option<std::time::Instant>) -> Clock {
        Clock(end, self.1, self.2)
    }
}

/// Runs a request. If it `only_reads`, nobody but its client has a use for it: its long loops end ([`in_time`]) once the
/// client is gone, or has it cancelled. What a request asks of the server itself goes on as long as the request does.
pub fn for_client<T>(only_reads: bool, f: impl FnOnce() -> T) -> T {
    struct Back;
    impl Drop for Back {
        fn drop(&mut self) {
            WITHIN.set(false);
        }
    }
    if WITHIN.replace(true) {
        return f();
    }
    let _back = Back;
    let mut clock = Clock::current();
    clock.2 = only_reads.then(rdb_common::holders::current).flatten();
    clock.run(f)
}

/// Runs `f`, whose long loops look at the clock ([`in_time`]); `None`: `end` came.
pub fn finished_by<T>(end: std::time::Instant, f: impl FnOnce() -> T) -> Option<T> {
    // (little work is done whatever the time: it does not count what came before it)
    PACED.set(0);
    SEEN.set(ticks());
    // (a part of other work ends with it at the latest)
    let now = Clock::current();
    let end = now.0.map_or(end, |b| b.min(end));
    cut_short(|| now.until(Some(end)).run(f))
}

/// Runs `f`, a part of the work of [`finished_by`] that leaves what it has done so far in order wherever it stops;
/// `None`: the time was over in it.
pub fn cut_short<T>(f: impl FnOnce() -> T) -> Option<T> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(v) => Some(v),
        Err(p) if p.is::<Expired>() => None,
        Err(p) => std::panic::resume_unwind(p),
    }
}

/// Runs `f`, which has no end of its own, whatever the thread was doing. (Without its client it ends all the same.)
pub fn without_end<T>(f: impl FnOnce() -> T) -> T {
    Clock::current().until(None).run(f)
}

/// Runs `f`, the last part of some work, which has `least` of time also when that of the work is over.
pub fn with_time<T>(least: std::time::Duration, f: impl FnOnce() -> T) -> T {
    let clock = Clock::current();
    let least = std::time::Instant::now() + least;
    clock.until(clock.0.map(|by| by.max(least))).run(f)
}

/// Ends the work of [`finished_by`] on this thread when its time is over, and that of [`for_client`] when nobody waits for
/// it any more.
#[inline]
pub fn in_time() {
    let (by, client) = (BY.with(|u| u.get()), CLIENT.get());
    if by.is_some() || client.is_some() {
        look(by, client);
    }
}

/// (apart from the loops that call it: they are to stay small)
#[cold]
#[inline(never)]
fn look(by: Option<std::time::Instant>, client: Option<u64>) {
    let now = std::time::Instant::now();
    if by.is_some_and(|u| now >= u) {
        std::panic::resume_unwind(Box::new(Expired));
    }
    let Some(client) = client else { return };
    if LOOKED.get().is_some_and(|t| now < t + LOOK_AGAIN) {
        return;
    }
    LOOKED.set(Some(now));
    if crate::memgov::may_raise() && rdb_common::holders::is_over_at(client) {
        // (whoever keeps the error of one row and goes on to the next one gets it there at once)
        LOOKED.set(None);
        crate::memgov::raise(EsError::new(
            400,
            crate::memgov::CANCELLED,
            "task cancelled [the client is gone or has cancelled it]",
        ));
    }
}

thread_local! {
    static PACED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// [`TICKS`] when this thread looked last.
    static SEEN: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

/// Counts the steps of work done in small pieces on this thread, and looks at the clock ([`in_time`]) once in a while:
/// when it went on, and after so many steps.
#[inline]
pub fn paced(n: usize) {
    let (n, now) = (PACED.get().saturating_add(n), ticks());
    let look = n >= 1 << 14 || SEEN.get() != now;
    PACED.set(if look { 0 } else { n });
    if look {
        SEEN.set(now);
        in_time();
    }
}

/// Counts the steps of a loop that looks at the clock ([`in_time`]) once in a while, as [`paced`] does.
pub struct Pace(usize, u32);

impl Default for Pace {
    fn default() -> Self {
        Pace(0, ticks())
    }
}

impl Pace {
    #[inline]
    pub fn step(&mut self, n: usize) {
        self.0 += n;
        if self.0 >= 1 << 14 || self.1 != ticks() {
            *self = Pace::default();
            in_time();
        }
    }
}

/// (counted as if each expression had been searched with until its tables were full, which few are)
const COMPILED: usize = 96 << 20;

/// Compiled patterns by their text, up to `MOST` bytes of them.
pub struct Compiled<T, const MOST: usize = COMPILED> {
    map: std::collections::HashMap<std::sync::Arc<str>, (T, usize)>,
    /// the oldest first
    order: std::collections::VecDeque<std::sync::Arc<str>>,
    bytes: usize,
}

impl<T, const MOST: usize> Default for Compiled<T, MOST> {
    fn default() -> Self {
        Compiled {
            map: Default::default(),
            order: Default::default(),
            bytes: 0,
        }
    }
}

impl<T, const MOST: usize> Compiled<T, MOST> {
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// What they keep.
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Forgets those whose text begins so.
    pub fn forget(&mut self, front: &str) {
        self.map.retain(|k, v| {
            let stays = !k.starts_with(front);
            self.bytes -= if stays { 0 } else { v.1 };
            stays
        });
        self.order.retain(|k| !k.starts_with(front));
    }

    /// Forgets the oldest until about `bytes` are free or nothing is left; how many are.
    pub fn shrink(&mut self, bytes: usize) -> usize {
        let mut free = 0;
        while free < bytes {
            let Some(old) = self.order.pop_front() else { break };
            let n = self.map.remove(&old).map_or(0, |v| v.1);
            self.bytes -= n;
            free += n;
        }
        free
    }
}

impl<T: Clone, const MOST: usize> Compiled<T, MOST> {
    pub fn get(&self, key: &str) -> Option<T> {
        self.map.get(key).map(|v| v.0.clone())
    }

    /// `bytes`: what `v` keeps. The oldest patterns go for it.
    pub fn insert(&mut self, key: String, v: T, bytes: usize) {
        let key: std::sync::Arc<str> = key.into();
        let bytes = bytes + key.len();
        while self.bytes + bytes > MOST {
            let Some(old) = self.order.pop_front() else { break };
            self.bytes -= self.map.remove(&old).map_or(0, |v| v.1);
        }
        match self.map.insert(key.clone(), (v, bytes)) {
            // (another thread was as fast)
            Some(old) => self.bytes -= old.1,
            None => self.order.push_back(key),
        }
        self.bytes += bytes;
    }
}

/// A value put into a thread-local until this goes, also when the work between is ended: then the old one is back.
pub struct Lent<T: 'static> {
    place: &'static std::thread::LocalKey<std::cell::RefCell<T>>,
    old: Option<T>,
}

pub fn lend<T>(place: &'static std::thread::LocalKey<std::cell::RefCell<T>>, value: T) -> Lent<T> {
    let old = Some(place.replace(value));
    Lent { place, old }
}

impl<T> Lent<T> {
    /// Puts the old value back; what is there now.
    pub fn end(mut self) -> Option<T> {
        self.old.take().map(|old| self.place.replace(old))
    }
}

impl<T> Drop for Lent<T> {
    fn drop(&mut self) {
        if let Some(old) = self.old.take() {
            self.place.set(old);
        }
    }
}

/// A regular expression and the smallest limit it compiles under (10 MB, the limit of the library, at last).
///
/// That limit is about the compiled program. The syntax tree before it has none, and holds some kilobytes for each
/// class such as `\w`: a pattern whose tree would take too much is refused here, before it is read.
pub fn regex_and_size(pattern: &str) -> Result<(regex::Regex, usize), regex::Error> {
    const MOST: usize = 64 << 20;
    let tree = tree_of_regex(pattern);
    if tree > MOST {
        return Err(regex::Error::CompiledTooBig(MOST));
    }
    crate::memgov::made(tree, "regex");
    let build = |limit: usize| {
        let mut b = regex::RegexBuilder::new(pattern);
        b.size_limit(limit).dfa_size_limit(tables_of(limit)).build()
    };
    for limit in [32 << 10, 256 << 10, 2 << 20] {
        match build(limit) {
            Err(regex::Error::CompiledTooBig(_)) => {}
            done => return Ok((done?, limit)),
        }
    }
    Ok((build(10 << 20)?, 10 << 20))
}

/// How large the automaton may get that the library makes of an expression while it is searched with (one that goes
/// forwards, one that goes back, for each thread; it begins again when that is full): it stays with the expression.
fn tables_of(limit: usize) -> usize {
    (limit / 4).clamp(128 << 10, 2 << 20)
}

/// What the syntax tree of a pattern may take: nodes for each character, a list of ranges for each class.
fn tree_of_regex(pattern: &str) -> usize {
    const NODE: usize = 256;
    const CLASS: usize = 8 << 10;
    let escapes = pattern.bytes().filter(|b| *b == b'\\').count();
    // (without regard to case a single letter is a class, and a range of them has more parts)
    let sets = pattern.bytes().filter(|b| *b == b'[').count();
    pattern.len() * NODE + (escapes + sets) * CLASS
}

/// A regular expression a client wrote.
///
/// To search with it the library may keep the place of every group for every state of its program: tables that have
/// nothing to do with the limit on the program, that are made whether the groups are asked for or not, and that stay
/// with the expression for each thread that used it. So there is no way to it but [`Groups::get`], which counts them.
#[derive(Debug)]
pub struct Groups {
    re: regex::Regex,
    /// bytes it keeps at most: the program, the automaton of one thread and the tables, of which those in [`SPARE`] are counted there
    pub bytes: usize,
    /// the bytes of the tables of one thread
    table: usize,
    /// states of its program: about as many, and the number itself once it was asked for
    about: usize,
    states: std::sync::OnceLock<usize>,
    /// copies that are not in use, with large tables
    spare: rdb_common::sync::Mutex<Vec<regex::Regex>>,
}

/// Bytes of all the copies that are kept for the next search.
static SPARE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// An expression with large tables of its own: some of those in use stay for the next search.
pub struct Borrowed<'a> {
    of: &'a Groups,
    re: Option<regex::Regex>,
}

/// The library takes the tables of a search from a pool and gives them back when it is over, or when it is unwound: with
/// half a state in them, for the next one that searches. So nothing ends a search; the memory is looked at before each,
/// and it takes no more than the tables, which have a limit.
pub(crate) fn search<T>(f: impl FnOnce() -> T) -> T {
    crate::memgov::tick("regex");
    rdb_common::sync::firm(f)
}

/// An iterator over the matches of an expression, each found by a [`search`].
struct Searches<I>(std::mem::ManuallyDrop<I>, usize);

impl<I: Iterator> Searches<I> {
    /// The matches in a text of `len` bytes.
    fn new(len: usize, make: impl FnOnce() -> I) -> Searches<I> {
        Searches(std::mem::ManuallyDrop::new(search(make)), len)
    }
}

impl<I: Iterator> Iterator for Searches<I> {
    type Item = I::Item;
    fn next(&mut self) -> Option<I::Item> {
        // (each search may look at all of the rest)
        paced(1 + self.1 / 64);
        search(|| self.0.next())
    }
}

impl<I> Drop for Searches<I> {
    fn drop(&mut self) {
        // SAFETY: it is dropped here only, and not used after
        rdb_common::sync::firm(|| unsafe { std::mem::ManuallyDrop::drop(&mut self.0) });
    }
}

/// Whether `re`, which others search with too, matches (see [`search`]).
#[inline]
pub fn regex_matches(re: &regex::Regex, text: &str) -> bool {
    search(|| re.is_match(text))
}

impl Borrowed<'_> {
    fn re(&self) -> &regex::Regex {
        self.re.as_ref().unwrap_or(&self.of.re)
    }

    pub fn is_match(&self, text: &str) -> bool {
        self.of.check_work(text.len());
        regex_matches(self.re(), text)
    }

    pub fn captures<'t>(&self, text: &'t str) -> Option<regex::Captures<'t>> {
        self.of.check_work(text.len());
        search(|| self.re().captures(text))
    }

    /// The first match that begins at byte `from` or later.
    pub fn captures_at<'t>(&self, text: &'t str, from: usize) -> Option<regex::Captures<'t>> {
        self.of.check_work(text.len().saturating_sub(from));
        search(|| self.re().captures_at(text, from))
    }

    pub fn find_iter<'s, 't: 's>(&'s self, text: &'t str) -> impl Iterator<Item = regex::Match<'t>> + 's {
        self.of.check_work(text.len());
        Searches::new(text.len(), move || self.re().find_iter(text))
    }
}

impl Drop for Borrowed<'_> {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering::Relaxed;
        let Some(re) = self.re.take().filter(|_| !std::thread::panicking()) else {
            return;
        };
        if SPARE.fetch_add(self.of.table, Relaxed) + self.of.table <= Groups::SPARES {
            if let Ok(mut spare) = self.of.spare.lock() {
                spare.push(re);
                return;
            }
        }
        SPARE.fetch_sub(self.of.table, Relaxed);
    }
}

impl Drop for Groups {
    fn drop(&mut self) {
        let n = self.spare.get_mut().map_or(0, |s| s.len());
        SPARE.fetch_sub(n * self.table, std::sync::atomic::Ordering::Relaxed);
    }
}

impl Groups {
    /// Tables of this size stay with the expression for every thread that used it.
    const KEPT: usize = 32 << 10;
    /// Larger ones are copies, as many as are in use at once. This much of them stays, of all expressions.
    const SPARES: usize = 64 << 20;
    /// Threads that are counted for them: more than that are seldom at one expression at once.
    const THREADS: usize = 8;

    pub fn new(pattern: &str) -> Result<Groups, regex::Error> {
        const MOST: usize = 64 << 20;
        let (re, bytes) = regex_and_size(pattern)?;
        // (one table for the states at hand, one for the next)
        let row = 2 * 2 * re.captures_len() * std::mem::size_of::<usize>();
        // (a state takes 24 bytes and more; counted only where that estimate says much)
        let mut states = bytes / 24;
        let mut table = states * row;
        if table > Groups::KEPT {
            use regex_automata::nfa::thompson::NFA;
            states = NFA::compiler().build(pattern).map_or(states, |n| n.states().len());
            table = states * row;
        }
        if table > MOST {
            return Err(regex::Error::CompiledTooBig(MOST));
        }
        let kept = match table > Groups::KEPT {
            true => 0,
            false => table * Groups::THREADS,
        };
        Ok(Groups {
            re,
            bytes: bytes + 2 * tables_of(bytes) + kept,
            table,
            about: states,
            states: Default::default(),
            spare: Default::default(),
        })
    }

    /// The expression, to search with.
    pub fn get(&self) -> Borrowed<'_> {
        let re = (self.table > Groups::KEPT).then(|| {
            let spare = self.spare.lock().ok().and_then(|mut s| s.pop());
            if spare.is_some() {
                SPARE.fetch_sub(self.table, std::sync::atomic::Ordering::Relaxed);
            }
            spare.unwrap_or_else(|| {
                crate::memgov::made(self.table, "regex");
                crate::memgov::granted(self.table);
                // (a clone has tables of its own)
                rdb_common::sync::firm(|| self.re.clone())
            })
        });
        Borrowed { of: self, re }
    }

    /// Nothing ends a search (see [`search`]), and one may look at every state of the program for every byte of the text:
    /// what could take minutes is refused before it begins.
    fn check_work(&self, len: usize) {
        /// Steps, some seconds of them.
        const MOST: usize = 4_000_000_000;
        /// An expression of so few states is none of those.
        const FEW: usize = 64;
        if len.saturating_mul(self.about) <= MOST {
            return;
        }
        let count = || {
            use regex_automata::nfa::thompson::NFA;
            NFA::compiler()
                .build(self.re.as_str())
                .map_or(self.about, |n| n.states().len())
        };
        let states = *self.states.get_or_init(count);
        if states > FEW && len.saturating_mul(states) > MOST {
            crate::memgov::raise(EsError::illegal(format!(
                "a regular expression of [{states}] states is too complex for a text of [{len}] bytes"
            )));
        }
    }

    /// The names of the groups that have one, in order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.re.capture_names().flatten()
    }

    /// Whether the replacement may name the group.
    pub fn has_group(&self, name: &str) -> bool {
        self.re.capture_names().flatten().any(|n| n == name)
    }

    /// Groups it has, the whole match included.
    pub fn groups(&self) -> usize {
        self.re.captures_len()
    }
}

/// The time a parameter of a request gives (`-1` gives none).
pub fn time_param(req: &crate::http::Request, name: &str) -> crate::error::EsResult<Option<std::time::Duration>> {
    Ok(req.param(name).map(|t| time_value(name, t)).transpose()?.flatten())
}

/// A time as Elasticsearch reads one (`1s`, `500ms`, `1 D`, `0`); "-1" and garbage → None.
pub fn parse_duration(s: &str) -> Option<std::time::Duration> {
    time_value("", s).ok().flatten()
}

/// The time that `setting` is given; `None` for -1, which stands for no limit.
pub fn time_value(setting: &str, text: &str) -> crate::error::EsResult<Option<std::time::Duration>> {
    use std::time::Duration;
    let wrong = |why: &str| {
        Err(crate::error::EsError::illegal(format!(
            "failed to parse setting [{setting}] with value [{text}] as a time value: {why}"
        )))
    };
    let trimmed = text.trim();
    let lower = trimmed.to_ascii_lowercase();
    let units = [
        ("nanos", 1),
        ("micros", 1_000),
        ("ms", 1_000_000),
        ("s", 1_000_000_000),
        ("m", 60 * 1_000_000_000),
        ("h", 3600 * 1_000_000_000),
        ("d", 86_400 * 1_000_000_000u128),
    ];
    // (`M` is none: it is told apart from a month)
    let unit = units
        .iter()
        .find(|(u, _)| lower.ends_with(u) && (*u != "m" || trimmed.ends_with('m')));
    let Some((unit, nanos)) = unit else {
        let digits = lower.trim_start_matches('-');
        return match digits.trim_start_matches('0') {
            "" if !digits.is_empty() && digits.len() == lower.len() => Ok(Some(Duration::ZERO)),
            "1" if lower.starts_with('-') => Ok(None),
            _ => wrong("unit is missing or unrecognized"),
        };
    };
    match lower[..lower.len() - unit.len()].trim().parse::<i64>() {
        Ok(-1) => Ok(None),
        Ok(n) if n < 0 => wrong("negative durations are not supported"),
        Ok(n) => {
            let all = n as u128 * nanos;
            let secs = u64::try_from(all / 1_000_000_000).unwrap_or(u64::MAX);
            // (what does not fit in the numbers of Java is as good as for ever)
            let secs = secs.min(i64::MAX as u64 / 1_000_000_000);
            Ok(Some(Duration::new(secs, (all % 1_000_000_000) as u32)))
        }
        Err(_) => {
            let number = lower[..lower.len() - unit.len()].trim().parse::<f64>();
            let why = number.map_or("", |_| ", fractional time values are not supported");
            Err(crate::error::EsError::illegal(format!("failed to parse [{text}]{why}")))
        }
    }
}

/// `retry_on_conflict` of an update.
pub fn retries(v: Option<&serde_json::Value>) -> crate::error::EsResult<u32> {
    let text = match v {
        None | Some(serde_json::Value::Null) => return Ok(0),
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(x) => x.to_string(),
    };
    let n: i32 = text.parse().map_err(|_| {
        crate::error::EsError::illegal(format!(
            "Failed to parse int parameter [retry_on_conflict] with value [{text}]"
        ))
    })?;
    Ok(n.max(0) as u32)
}

/// Longest life of a scroll or point-in-time context (ES `search.max_keep_alive`).
pub const MAX_KEEP_ALIVE: std::time::Duration = std::time::Duration::from_secs(24 * 3600);
/// Open scroll contexts per node (ES `search.max_open_scroll_context`).
pub const MAX_OPEN_SCROLLS: usize = 500;
/// Open point-in-time contexts per node. Each pins the segments of its shards, like a scroll.
pub const MAX_OPEN_PITS: usize = 500;
/// Shard-level search contexts a data node keeps for coordinators (fetch phase, scrolls and PITs of all
/// coordinators together).
pub const MAX_SHARD_CONTEXTS: usize = 20_000;

/// Parses a `keep_alive` / `scroll` duration and enforces [`MAX_KEEP_ALIVE`].
pub fn parse_keep_alive(s: &str) -> crate::error::EsResult<std::time::Duration> {
    let d = parse_duration(s).filter(|d| !d.is_zero()).ok_or_else(|| {
        crate::error::EsError::illegal(format!(
            "failed to parse setting [keep_alive] with value [{s}] as a time value: unit is missing or unrecognized"
        ))
    })?;
    if d > MAX_KEEP_ALIVE {
        return Err(crate::error::EsError::illegal(format!(
            "Keep alive for request ({s}) is too large. It must be less than (1d). This limit can be set by \
             changing the [search.max_keep_alive] cluster level setting."
        )));
    }
    Ok(d)
}

/// The error for a full scroll / point-in-time table.
pub fn too_many_contexts(kind: &str, max: usize) -> crate::error::EsError {
    crate::error::EsError::new(
        429,
        "too_many_scroll_contexts_exception",
        format!(
            "Trying to create too many {kind} contexts. Must be less than or equal to: [{max}]. \
             Close contexts that are no longer needed or use a shorter keep_alive."
        ),
    )
}

/// `action.destructive_requires_name` (default true, as in Elasticsearch 8+): deleting indices by wildcard
/// or `_all` is refused. Set RYNTAR_DESTRUCTIVE_REQUIRES_NAME=false to allow it.
pub fn destructive_requires_name() -> bool {
    static V: rdb_common::sync::LazyLock<bool> =
        rdb_common::sync::LazyLock::new(|| std::env::var("RYNTAR_DESTRUCTIVE_REQUIRES_NAME").as_deref() != Ok("false"));
    *V
}

/// Whether `expr` may stand for any number of indices, none too.
pub fn names_many(expr: &str) -> bool {
    expr.split(',').any(|p| p == "_all" || p.contains('*'))
}

/// Whether an expression that nothing answers to is no error: it has a wildcard, or the request takes names that are not
/// there (`ignore_unavailable`).
pub fn may_name_nothing(expr: &str) -> bool {
    names_many(expr) || crate::ixopts::now().ignore_unavailable
}

/// Refuses a destructive index expression that does not name its targets explicitly.
pub fn check_destructive(expr: &str) -> crate::error::EsResult<()> {
    let wild = expr
        .split(',')
        .any(|p| p == "_all" || p.contains('*') || p.starts_with('-'));
    if wild && destructive_requires_name() {
        return Err(crate::error::EsError::illegal(
            "Wildcard expressions or all indices are not allowed",
        ));
    }
    Ok(())
}

/// "Raw JSON" marker: a string under the `_source` key with this prefix is written into the response as is,
/// without quotes or re-parsing (the stored document bytes are already valid JSON).
///
/// The marker is an in-band capability, so it must be impossible to forge from user data: besides control
/// characters it carries 128 random bits drawn at process start. It never leaves the process — serialization
/// strips it — so a document cannot contain it, and a string that merely looks similar is serialized as a string.
pub fn raw_mark() -> &'static str {
    static MARK: rdb_common::sync::LazyLock<String> = rdb_common::sync::LazyLock::new(|| {
        use std::hash::{BuildHasher, Hasher};
        // RandomState is seeded from the OS entropy source; each instance yields independent keys
        let word = || std::collections::hash_map::RandomState::new().build_hasher().finish();
        format!("\u{1}\u{2}RAW{:016x}{:016x}\u{3}", word(), word())
    });
    &MARK
}

/// JSON text to be written into a response under `_source` as it is ([`raw_mark`]).
pub fn raw_json(text: &str) -> serde_json::Value {
    serde_json::Value::String(format!("{}{text}", raw_mark()))
}

/// The text behind [`raw_json`].
pub fn raw_text(v: &serde_json::Value) -> Option<&str> {
    v.as_str()?.strip_prefix(raw_mark())
}

/// A string Elasticsearch holds as UTF-8 bytes (a `Text` made of them): written without the surrogate escapes
/// a Java string gets. For a value under the `text` key ([`to_json_bytes`]).
pub fn utf8_json(s: &str) -> serde_json::Value {
    if s.chars().all(|c| c as u32 <= 0xffff) {
        return serde_json::Value::String(s.to_string());
    }
    let mut out = String::from("\"");
    for part in s.split_inclusive(|c: char| c as u32 > 0xffff) {
        let wide = part.chars().next_back().filter(|c| *c as u32 > 0xffff);
        let plain = &part[..part.len() - wide.map_or(0, |c| c.len_utf8())];
        let quoted = String::from_utf8(crate::util_fmt::to_vec(plain)).unwrap_or_default();
        out.push_str(quoted.trim_start_matches('"').strip_suffix('"').unwrap_or_default());
        out.extend(wide);
    }
    out.push('"');
    raw_json(&out)
}

/// An object of these values. (`json!` copies the values it is given, a whole answer with all that is in it.)
pub fn object<const N: usize>(fields: [(&str, serde_json::Value); N]) -> serde_json::Value {
    serde_json::Value::Object(fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

/// Bytes that are looked at in the memory of the process each time they need more room: an answer is written while
/// all it is written from is still there.
#[derive(Default)]
pub struct Counted(Vec<u8>);

impl Counted {
    /// Room for `n` more bytes.
    pub fn room(&mut self, n: usize) {
        let need = self.0.len() + n;
        if need <= self.0.capacity() {
            return;
        }
        let new = need.max(self.0.capacity() * 2).max(256);
        // (the old bytes stay until they are copied)
        if new > 1 << 20 {
            crate::memgov::take(new, "<http_response>");
        }
        self.0.reserve_exact(new - self.0.len());
    }

    fn byte(&mut self, b: u8) {
        self.room(1);
        self.0.push(b);
    }

    pub fn bytes(&mut self, b: &[u8]) {
        self.room(b.len());
        self.0.extend_from_slice(b);
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.0
    }
}

impl std::io::Write for Counted {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.bytes(b);
        Ok(b.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Response serialization: like serde_json (with the doubles of `util_fmt::java_double`), but a string carrying the [`raw_mark`] marker under the `_source` key
/// (a stored document) or the `text` key (a suggestion, [`utf8_json`]) or as an element of an array (a hit serialized by `search::fetch_serialized`) is
/// inserted as the bytes after the marker.
pub fn to_json_bytes(v: &serde_json::Value) -> Vec<u8> {
    fn walk(v: &serde_json::Value, mark: &str, out: &mut Counted) {
        use serde_json::Value as J;
        match v {
            J::Object(m) => {
                out.byte(b'{');
                for (i, (k, x)) in m.iter().enumerate() {
                    if i > 0 {
                        out.byte(b',');
                    }
                    let _ = crate::util_fmt::to_writer(&mut *out, k);
                    out.byte(b':');
                    match x {
                        J::String(s)
                            if (k == "_source" || k == "text" || k.starts_with(crate::percolate::SLOT))
                                && s.starts_with(mark) =>
                        {
                            out.bytes(&s.as_bytes()[mark.len()..])
                        }
                        other => walk(other, mark, out),
                    }
                }
                out.byte(b'}');
            }
            J::Array(a) => {
                // (an array of serialized hits: their bytes are known)
                if a.first()
                    .is_some_and(|x| matches!(x, J::String(s) if s.starts_with(mark)))
                {
                    out.room(a.iter().map(|x| x.as_str().map_or(0, |s| s.len() + 1)).sum());
                }
                out.byte(b'[');
                for (i, x) in a.iter().enumerate() {
                    if i > 0 {
                        out.byte(b',');
                    }
                    match x {
                        J::String(s) if s.starts_with(mark) => out.bytes(&s.as_bytes()[mark.len()..]),
                        other => walk(other, mark, out),
                    }
                }
                out.byte(b']');
            }
            // (a double as Elasticsearch prints it: `1.0E7`, not `10000000.0`)
            other => {
                let _ = crate::util_fmt::to_writer(&mut *out, other);
            }
        }
    }
    let mut out = Counted(Vec::with_capacity(1024));
    walk(v, raw_mark(), &mut out);
    out.into_vec()
}

/// Memory limit for concurrent indexing (analogous to ES indexing pressure): bytes of `_bulk` requests
/// in flight. A request over the budget waits up to 30 s for room, then — 429 es_rejected_execution_exception.
/// A single request larger than the budget is admitted if there are no others in flight.
/// Who waits for room and is the next to have it: others, who would fit beside it again and again, wait for it.
pub(crate) struct Line(std::sync::atomic::AtomicU64);

/// A place in a [`Line`], left when this goes.
pub(crate) struct Place<'a> {
    line: &'a Line,
    me: u64,
    since: std::time::Instant,
}

impl Line {
    pub(crate) const fn new() -> Line {
        Line(std::sync::atomic::AtomicU64::new(0))
    }

    pub(crate) fn place(&self) -> Place<'_> {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Place {
            line: self,
            me: NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            since: std::time::Instant::now(),
        }
    }
}

impl Place<'_> {
    /// Whether nobody else is the next.
    pub(crate) fn may_pass(&self) -> bool {
        [0, self.me].contains(&self.line.0.load(std::sync::atomic::Ordering::SeqCst))
    }

    /// Who has waited long enough is the next, unless another is.
    pub(crate) fn waits(&self) {
        const LONG: std::time::Duration = std::time::Duration::from_millis(500);
        if self.since.elapsed() >= LONG {
            self.swap(0, self.me);
        }
    }

    fn swap(&self, from: u64, to: u64) {
        let order = std::sync::atomic::Ordering::SeqCst;
        let _ = self.line.0.compare_exchange(from, to, order, order);
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.swap(self.me, 0);
    }
}

pub struct Pressure {
    line: Line,
    used: rdb_common::sync::Mutex<usize>,
    cv: rdb_common::sync::Condvar,
    pub limit: std::sync::atomic::AtomicUsize,
    pub rejected: std::sync::atomic::AtomicU64,
}

pub static PRESSURE: rdb_common::sync::LazyLock<Pressure> = rdb_common::sync::LazyLock::new(|| Pressure {
    line: Line::new(),
    used: rdb_common::sync::Mutex::new(0),
    cv: rdb_common::sync::Condvar::new(),
    limit: std::sync::atomic::AtomicUsize::new(512 << 20),
    rejected: std::sync::atomic::AtomicU64::new(0),
});

/// Bytes counted for a request, and what its documents became longer by in pipelines ([`PressureGuard::longer`]).
pub struct PressureGuard(usize, usize);

impl PressureGuard {
    /// Counts a document of `from` bytes that a pipeline made `to` bytes long. All documents of a request are there before
    /// the first is written, and a pipeline can make each a thousand times as long: what has no room is refused, as the
    /// operation it is, and may come again. It does not wait: this request has what others would wait for. As much as was
    /// counted for the request itself is let in however little room there is: one that was let in though it is larger than
    /// the limit has none, and a pipeline that adds a field to each document is no flood. (So has the first that grows,
    /// or it would never have.)
    pub fn longer(&mut self, from: usize, to: usize) -> Result<(), crate::error::EsError> {
        let more = to.saturating_sub(from);
        let mut u = PRESSURE.used.lock().unwrap_or_else(|p| p.into_inner());
        let limit = PRESSURE.limit.load(std::sync::atomic::Ordering::Relaxed);
        if more > 0 && self.1 > 0 && self.1 + more > self.0 && *u + more > limit {
            drop(u);
            return Err(PRESSURE.refused(more, limit));
        }
        *u += more;
        self.1 += more;
        Ok(())
    }
}

impl Drop for PressureGuard {
    fn drop(&mut self) {
        let mut u = PRESSURE.used.lock().unwrap_or_else(|p| p.into_inner());
        *u = u.saturating_sub(self.0 + self.1);
        PRESSURE.cv.notify_all();
    }
}

impl Pressure {
    pub fn acquire(&self, bytes: usize) -> Result<PressureGuard, crate::error::EsError> {
        let limit = self.limit.load(std::sync::atomic::Ordering::Relaxed);
        let end = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let place = self.line.place();
        let mut u = self.used.lock().unwrap_or_else(|p| p.into_inner());
        while !place.may_pass() || (*u > 0 && *u + bytes > limit) {
            place.waits();
            let now = std::time::Instant::now();
            if now >= end {
                let all = *u + bytes;
                drop(u);
                return Err(self.refused(all, limit));
            }
            u = self
                .cv
                .wait_timeout(u, (end - now).min(std::time::Duration::from_millis(50)))
                .map(|r| r.0)
                .unwrap_or_else(|p| p.into_inner().0);
        }
        *u += bytes;
        Ok(PressureGuard(bytes, 0))
    }

    fn refused(&self, bytes: usize, limit: usize) -> crate::error::EsError {
        self.rejected.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        crate::error::EsError::new(
            429,
            "es_rejected_execution_exception",
            format!("rejected execution of coordinating operation [coordinating_and_primary_bytes={bytes}, max_coordinating_and_primary_bytes={limit}]"),
        )
    }

    pub fn used(&self) -> usize {
        *self.used.lock().unwrap_or_else(|p| p.into_inner())
    }
}

/// A value as one segment of an internal request path: only the slash and the percent sign are escaped
/// (see `http::Request::path`).
pub fn url_encode(s: &str) -> String {
    if s.contains(['/', '%']) {
        s.replace('%', "%25").replace('/', "%2F")
    } else {
        s.to_string()
    }
}

/// Levels of objects and arrays in a value (0: a plain one).
pub fn depth(v: &serde_json::Value) -> usize {
    use serde_json::Value as J;
    let mut most = 0;
    let mut todo = vec![(v, 0)];
    while let Some((v, at)) = todo.pop() {
        most = most.max(at);
        match v {
            J::Array(a) if !a.is_empty() => {
                most = most.max(at + 1);
                todo.extend(a.iter().filter(|x| x.is_array() || x.is_object()).map(|x| (x, at + 1)));
            }
            J::Object(o) => {
                most = most.max(at + 1);
                todo.extend(
                    o.values()
                        .filter(|x| x.is_array() || x.is_object())
                        .map(|x| (x, at + 1)),
                );
            }
            J::Array(_) => most = most.max(at + 1),
            _ => {}
        }
    }
    most
}

/// The most levels a body that is kept (settings, mappings, templates, pipelines) may have: it is written a few
/// levels deeper than it came, into the catalog or the log of the masters, and has to be read from there again
/// (`serde_json` reads 127).
pub const MAX_KEPT_DEPTH: usize = 100;

/// Reads JSON of this server itself (its files, the messages of the nodes): what clients sent, up to 127 levels, is
/// a few levels deeper in it.
pub fn read_deep<T: serde::de::DeserializeOwned>(b: &[u8]) -> serde_json::Result<T> {
    const MOST: usize = 500;
    if deeper_than(b, MOST) {
        return Err(serde::de::Error::custom(format!("nested deeper than {MOST} levels")));
    }
    let b = crate::jsonin::whole_zeros(b);
    let mut d = crate::jsonin::reader(&b);
    d.disable_recursion_limit();
    let v = T::deserialize(&mut d)?;
    d.end()?;
    Ok(v)
}

/// About how many bytes the tree of the JSON text `b` takes.
pub fn tree_bytes(b: &[u8]) -> usize {
    let mut t = TreeBytes::default();
    t.add(b);
    t.total()
}

/// [`tree_bytes`] of a text that comes in parts.
#[derive(Default)]
pub struct TreeBytes {
    n: usize,
    /// within a string, and behind a backslash there
    text: bool,
    escaped: bool,
}

impl TreeBytes {
    pub fn add(&mut self, b: &[u8]) {
        const ONE: usize = std::mem::size_of::<serde_json::Value>();
        self.n += b.len();
        let mut i = 0;
        while i < b.len() {
            if self.escaped {
                self.escaped = false;
            } else if self.text {
                match b[i] {
                    b'"' => self.text = false,
                    b'\\' => self.escaped = true,
                    _ => {}
                }
            } else {
                match b[i] {
                    b'"' => self.text = true,
                    // (a value of an object has a name and its place in the table)
                    b':' => self.n += ONE + 32,
                    b',' | b'{' | b'[' => self.n += ONE,
                    _ => {}
                }
            }
            i += 1;
        }
    }

    pub fn total(&self) -> usize {
        self.n
    }
}

/// How long all full names (`a.b.c`) of the JSON text `b` are together.
pub fn names_bytes(b: &[u8]) -> usize {
    // of every open object or array: the length of the name that leads to it, and whether it is an object
    let mut open: Vec<(usize, bool)> = Vec::new();
    let (mut total, mut name, mut key, mut i) = (0usize, 0usize, false, 0);
    while i < b.len() {
        match b[i] {
            b'"' => {
                let start = i + 1;
                i = start;
                while i < b.len() && b[i] != b'"' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
                if key {
                    name = open.last().map_or(0, |o| o.0) + 1 + i.saturating_sub(start);
                    total = total.saturating_add(name);
                    key = false;
                }
            }
            c @ (b'{' | b'[') => {
                open.push((name, c == b'{'));
                key = c == b'{';
            }
            b'}' | b']' => {
                // (what follows is beside this object, not in it)
                if let Some(o) = open.pop() {
                    name = o.0;
                }
                key = false;
            }
            b',' => key = open.last().is_some_and(|o| o.1),
            _ => {}
        }
        i += 1;
    }
    total
}

/// Whether the JSON text `b` has more than `most` levels of objects and arrays.
pub fn deeper_than(b: &[u8], most: usize) -> bool {
    let (mut at, mut i) = (0usize, 0);
    while i < b.len() {
        match b[i] {
            b'"' => {
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    i += if b[i] == b'\\' { 2 } else { 1 };
                }
            }
            b'{' | b'[' => {
                at += 1;
                if at > most {
                    return true;
                }
            }
            b'}' | b']' => at = at.saturating_sub(1),
            _ => {}
        }
        i += 1;
    }
    false
}

/// Whether the first part of a path says which indices are meant: a name does not start with `_`, but `_all` may stand there.
pub fn names_indices(first: &str) -> bool {
    !first.starts_with('_') || first.split(',').next() == Some("_all")
}

/// `s` as an error message shows it: a name may be megabytes long, and a message is copied several times.
pub fn shortened(s: &str) -> std::borrow::Cow<'_, str> {
    shortened_to(s, 256)
}

/// [`shortened`] to about `most` bytes.
pub fn shortened_to(s: &str, most: usize) -> std::borrow::Cow<'_, str> {
    if s.len() <= most {
        return s.into();
    }
    let end = (0..=most).rev().find(|&i| s.is_char_boundary(i)).unwrap_or(0);
    format!("{}... ({} bytes)", &s[..end], s.len()).into()
}

/// The bytes of `s` as a string of JSON, without the quotes: a control character is six of them.
pub fn escaped(s: &str) -> usize {
    let more = |b: u8| match b {
        b'"' | b'\\' => 1,
        0..0x20 => 5,
        // (a sign beyond the BMP is written as two escapes)
        0xF0.. => 8,
        _ => 0,
    };
    s.len() + s.bytes().map(more).sum::<usize>()
}

/// The bytes of `v` as JSON, or a few more.
pub fn json_text(v: &serde_json::Value) -> usize {
    use serde_json::Value as J;
    match v {
        J::String(s) => 2 + escaped(s),
        J::Array(a) => 2 + a.iter().map(|x| 1 + json_text(x)).sum::<usize>(),
        J::Object(o) => 2 + o.iter().map(|(k, x)| 4 + escaped(k) + json_text(x)).sum::<usize>(),
        _ => 24,
    }
}

/// Where the dots of `path` are that may end a key of `o`. None after the longest key: a key is hashed whole, and a path
/// that a request gives may have any number of dots.
pub fn dots<'p>(
    path: &'p str,
    o: &serde_json::Map<String, serde_json::Value>,
) -> impl Iterator<Item = usize> + use<'p> {
    let most = match path.len() {
        0..=256 => usize::MAX,
        _ => {
            paced(path.len());
            o.keys().map(String::len).max().unwrap_or(0)
        }
    };
    path.match_indices('.').map(|(i, _)| i).take_while(move |i| *i <= most)
}

/// About what `v` holds in memory besides itself.
pub fn json_heap(v: &serde_json::Value) -> usize {
    use serde_json::Value as J;
    const ONE: usize = std::mem::size_of::<J>();
    match v {
        J::String(s) => s.len(),
        J::Array(a) => a.iter().map(|x| ONE + json_heap(x)).sum(),
        J::Object(o) => o.iter().map(|(k, x)| 2 * ONE + 32 + k.len() + json_heap(x)).sum(),
        _ => 0,
    }
}

/// What the server wrote itself (the source of a document, an answer of its own), read again. That it cannot be read is
/// an error of the request: nothing in its place would look like a document without fields, or an answer without hits.
pub fn read_back<T: serde::de::DeserializeOwned>(b: &[u8], what: &str) -> crate::error::EsResult<T> {
    read_deep(b)
        .map_err(|e| crate::error::EsError::new(500, "parsing_exception", format!("{what} cannot be read: {e}")))
}

/// The source of a hit of a search of the server's own, which it may still have as text ([`raw_mark`]).
pub fn source_of(hit: &serde_json::Value) -> serde_json::Value {
    match &hit["_source"] {
        serde_json::Value::String(s) if s.starts_with(raw_mark()) => {
            match read_back(&s.as_bytes()[raw_mark().len()..], "the source of a document") {
                Ok(v) => v,
                Err(e) => crate::memgov::raise(e),
            }
        }
        v => v.clone(),
    }
}

/// The most levels of a document: what a client may send, as `serde_json` reads it.
pub const MAX_SOURCE_DEPTH: usize = 127;

/// Refuses a document a script made that a client could not have sent: it would be there and could not be read.
pub fn check_source(source: &serde_json::Value) -> crate::error::EsResult<()> {
    let n = depth(source);
    match n > MAX_SOURCE_DEPTH {
        true => Err(crate::error::EsError::document_parsing(format!(
            "failed to parse: Document nesting depth ({n}) exceeds the maximum allowed ({MAX_SOURCE_DEPTH})"
        ))),
        false => Ok(()),
    }
}

/// The matches in `s` as Java finds them: it takes an empty one right after another match too. `at`: the first one from a
/// place on.
pub(crate) fn java_matches<'s>(
    s: &'s str,
    at: impl Fn(usize) -> Option<regex::Captures<'s>>,
) -> impl Iterator<Item = regex::Captures<'s>> {
    let mut from = Some(0);
    std::iter::from_fn(move || {
        let start = from?;
        // (each search may look at all of the rest)
        paced(1 + (s.len() - start) / 64);
        let c = search(|| at(start))?;
        let m = c.get(0)?;
        from = match s[m.end()..].chars().next() {
            _ if !m.is_empty() => Some(m.end()),
            next => next.map(|c| m.end() + c.len_utf8()),
        };
        Some(c)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Names made of them are of files: they differ on a disk that does not tell small letters from capital ones.
    #[test]
    fn ids_differ_whatever_their_case() {
        let ids: Vec<String> = (0..20_000).map(|_| new_id()).collect();
        let all: std::collections::HashSet<String> = ids.iter().map(|i| i.to_lowercase()).collect();
        assert_eq!(all.len(), ids.len());
        assert!(ids.iter().all(|i| i.len() == 20), "{}", ids[0]);
    }

    #[test]
    fn the_text_of_json_is_measured() {
        let v = serde_json::json!({"a\u{1}\"\\\n": ["я\u{1f}", 1, null, true, {}, []], "b": -1.5});
        assert_eq!(escaped("a\u{1}\"\\я"), 1 + 6 + 2 + 2 + 2);
        assert!(json_text(&v) >= v.to_string().len(), "{v}");
    }

    #[test]
    fn a_question_mark_is_a_character() {
        for (p, t, is) in [
            ("x-?", "x-ж", true),
            ("x-?", "x-", false),
            ("x-??", "x-ж", false),
            ("?*ж", "日本ж", true),
            ("*?б", "аб", true),
            ("*?б", "б", false),
            ("?", "😀", true),
        ] {
            assert_eq!(wildcard(p, t), is, "{p} {t}");
        }
        assert!(stars("a?*", "a?b") && !stars("a?*", "axb"));
    }

    #[test]
    fn the_threads_of_a_request_compare_names_for_it() {
        count_names(true);
        let mode = Clock::current();
        let all = |n: usize| {
            rdb_common::thread::scope(|s| {
                s.spawn(move || mode.run(|| names_of_all(|| try_name_steps(n)).is_ok()))
                    .join()
                    .unwrap()
            })
        };
        assert!(all(NAME_STEPS / 4) && all(NAME_STEPS / 2) && all(NAME_STEPS / 4 - 1));
        assert!(!all(1_000_000), "each thread has as much as the request");
        assert!(try_name_steps(1_000_000).is_err());
        // a batch of a long request is one of its own, and leaves the rest as it was
        assert!(names_anew(|| try_name_steps(1_000_000).is_ok()));
        assert!(try_name_steps(1_000_000).is_err());
        count_names(false);
        assert!(try_name_steps(NAME_STEPS * 2).is_ok());
    }

    #[test]
    fn what_pipelines_add_to_a_bulk_has_a_limit() {
        // (other tests write meanwhile: what is asked for is more than any limit)
        let limit = PRESSURE.limit.load(std::sync::atomic::Ordering::Relaxed);
        let mut press = PressureGuard(0, 0);
        assert!(press.longer(10, 10).is_ok() && press.longer(10, 5).is_ok());
        assert!(press.longer(10, limit).is_ok(), "the first always has room");
        assert_eq!(press.longer(0, limit).unwrap_err().status, 429);
        assert!(press.longer(limit, limit).is_ok(), "it is no longer than it was");
        drop(press);
        // a request above the limit, each document of which gets a field
        let mut press = PressureGuard(limit * 2, 0);
        *PRESSURE.used.lock().unwrap() += limit * 2;
        for _ in 0..1000 {
            assert!(press.longer(1000, 1100).is_ok());
        }
        assert_eq!(press.longer(0, limit * 2).unwrap_err().status, 429);
        drop(press);
        assert!(PRESSURE.used() < limit, "it is given back");
    }

    #[test]
    fn a_field_is_compared_with_the_patterns_once_for_a_shard() {
        use crate::query::{Named, ShardCtx};
        let s = crate::oracle::server();
        let fields: serde_json::Map<String, serde_json::Value> = (0..200)
            .map(|i| (format!("f{i}_en"), serde_json::json!({"type": "text"})))
            .chain([("other".to_string(), serde_json::json!({"type": "text"}))])
            .chain([(
                "short".to_string(),
                serde_json::json!({"type": "alias", "path": "other"}),
            )])
            .collect();
        let body = serde_json::json!({"mappings": {"properties": fields}});
        assert_eq!(s.dispatch("PUT", "/i", vec![], &body).unwrap()["acknowledged"], true);
        let index = s.cat().indices["i"].clone();
        let (snap, mapping) = (index.shards[0].snapshot(), index.mapping());
        let named: std::sync::Arc<Named> = Default::default();
        let fields = std::sync::Arc::new(vec![("*_de".to_string(), 1.0), ("*_en".to_string(), 1.0)]);
        count_names(true);
        // (as many hits as a page has, a context for each)
        for hit in 0..10_000 {
            let ctx = ShardCtx::new(&index, &snap, &mapping, false).with_names(&named);
            assert!(ctx.multi_match_names(&fields, &format!("f{}_en", hit % 200)));
            assert!(!ctx.multi_match_names(&fields, "other"));
        }
        // (what the mapping does not have is compared, and a name is no pattern)
        let ctx = ShardCtx::new(&index, &snap, &mapping, false).with_names(&named);
        assert!(ctx.multi_match_names(&fields, "x_en") && !ctx.multi_match_names(&fields, "f1"));
        let one = std::sync::Arc::new(vec![("other".to_string(), 1.0)]);
        assert!(ctx.multi_match_names(&one, "other") && !ctx.multi_match_names(&one, "f1_en"));
        // (by another name of a field, too)
        let names = (0..20_000).map(|n| (format!("x{n}"), 1.0));
        let many = std::sync::Arc::new(names.chain([("short".to_string(), 1.0)]).collect::<Vec<_>>());
        for hit in 0..10_000 {
            let ctx = ShardCtx::new(&index, &snap, &mapping, false).with_names(&named);
            assert!(!ctx.multi_match_means(&many, &format!("f{}_en", hit % 200)));
            assert!(ctx.multi_match_means(&many, "other") && ctx.multi_match_means(&many, "short"));
        }
        let left = NAME_STEPS - 200 * 200;
        assert!(try_name_steps(left).is_ok(), "counted for each hit");
        count_names(false);
    }

    #[test]
    fn names_are_compared_as_patterns_are() {
        let names = ["", "a", "ab", "aab", "abab", "ba", "a*b", "xaybz"];
        let patterns = [
            "",
            "*",
            "**",
            "a",
            "a*",
            "*b",
            "a?b",
            "*a*b*",
            "?",
            "a**b",
            "*ab",
            "abababab*",
        ];
        for p in patterns {
            for n in names {
                // (a `?` in the pattern of a name is a letter)
                assert_eq!(named(p, n), !p.contains('?') && wildcard(p, n), "{p} {n}");
            }
        }
        assert!(named("a?*", "a?b"));
        // (outside of a request nothing is counted, and in it only this much)
        assert!(try_name_steps(usize::MAX).is_ok());
        count_names(true);
        let (p, n) = (format!("*{}b", "a".repeat(100)), "a".repeat(250));
        let mut times = 0;
        while try_name_steps(0).is_ok() {
            assert!(!named(&p, &n));
            times += 1;
        }
        assert!((5_000..50_000).contains(&times), "{times}");
        count_names(false);
        assert!(try_name_steps(1).is_ok());
    }

    #[test]
    fn the_parts_of_work_end_with_it() {
        use rayon::prelude::*;
        let end = std::time::Instant::now() + std::time::Duration::from_millis(100);
        let done = finished_by(end, || {
            let mode = crate::exec::Mode::current();
            (0..64).into_par_iter().for_each(|_| {
                mode.run(|| {
                    for _ in 0..500 {
                        in_time();
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                })
            })
        });
        assert!(done.is_none() && end.elapsed() < std::time::Duration::from_secs(3));
        // (the threads have nothing of it left)
        (0..64).into_par_iter().for_each(|_| in_time());
    }

    /// However little is counted for what takes long.
    #[test]
    fn the_clock_is_looked_at_as_time_goes_on() {
        use std::time::{Duration, Instant};
        for pace in [false, true] {
            let from = Instant::now();
            let done = finished_by(from + Duration::from_millis(40), || {
                let mut p = Pace::default();
                for _ in 0..3000 {
                    std::thread::sleep(Duration::from_millis(1));
                    match pace {
                        true => p.step(1),
                        false => paced(1),
                    }
                }
            });
            assert!(done.is_none() && from.elapsed() < Duration::from_secs(2), "{pace}");
            // (it goes to sleep when there is nothing to look at, and is woken)
            std::thread::sleep(Duration::from_millis(1500));
        }
    }

    #[test]
    fn full_names_of_a_text() {
        // .a .a.bc .d .d.e .f
        assert_eq!(
            names_bytes(br#"{"a": {"bc": "x,{"}, "d": [1, {"e": "\"}"}], "f": 2}"#),
            2 + 5 + 2 + 4 + 2
        );
        assert_eq!(names_bytes(b"[1, 2, \"abc\"]"), 0);
        // (what follows an object is beside it, not in it)
        let many = format!("[{}]", vec![r#"{"a":{"b":1}}"#; 100].join(","));
        assert_eq!(names_bytes(many.as_bytes()), 100 * (2 + 4));
        let deep = format!(
            "{}1{}",
            format!("{{\"{}\":", "k".repeat(1000)).repeat(100),
            "}".repeat(100)
        );
        assert_eq!(names_bytes(deep.as_bytes()), (1..=100).map(|n| n * 1001).sum::<usize>());
    }

    #[test]
    fn murmur_matches_reference() {
        // reference: Lucene StringHelper.murmurhash3_x86_32 for "hello" (seed 0) = 0x248bfa47
        assert_eq!(murmur3_x86_32(b"hello", 0) as u32, 0x248bfa47);
        assert_eq!(murmur3_x86_32(b"", 0), 0);
        // placement observed in ES 9.5.7 (preference=_shards:N) for an index with 3 shards
        for (id, shard) in [
            ("qo24-000000", 2),
            ("qo24-000001", 1),
            ("qo24-000002", 1),
            ("qo24-000004", 2),
            ("qo24-000007", 0),
            ("qo24-000013", 0),
        ] {
            assert_eq!(shard_for_id(id, 3), shard, "{id}");
        }
        assert!(wildcard("hedis_*", "hedis_scorecard_2024"));
        assert!(wildcard("*_2024", "hedis_scorecard_2024"));
        assert!(!wildcard("*_2024", "hedis_scorecard_2024_x"));
        assert!(wildcard("desc_*", "desc_en"));
        assert!(wildcard("*", ""));
    }
}
