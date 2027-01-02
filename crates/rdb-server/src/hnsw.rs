//! HNSW graphs over the vectors of one field of a segment (plan task 11.1).
//!
//! A graph is built from a similarity between stored vectors ([`Space`]; larger is closer) and searched with
//! a similarity of a query to stored vectors. Nodes are vector ordinals of the field (not rows). The layout
//! follows Lucene's HNSW: a node gets a random level (`-ln(U) / ln(m)`), level 0 holds up to `2m` neighbours
//! and the upper levels `m`; neighbours are chosen with the diversity heuristic (a candidate is kept when it is
//! closer to the new node than to every neighbour already kept), and a list that overflows drops its worst
//! non-diverse entry.
//!
//! Build: the node of the highest level is the entry point and is inserted first; the others are inserted in
//! ordinal order, by several threads for large graphs (each node's list behind its own lock). Levels come from
//! a generator seeded by the node count, so a graph built by one thread is reproducible.
//!
//! Search: greedy descent on the upper levels, then a beam of `ef` candidates on level 0. A filter is checked
//! while collecting results (non-matching nodes are still traversed); a visit limit lets the caller fall back
//! to an exact scan when the filter is so selective that the beam would wander.
//!
//! File form (inside `{base}.vgr`, see `vectors.rs`): the number of nodes, the entry point, that of levels, then per level
//! (level 0 first) — for the upper levels the count and the nodes (delta varints) — and per node its degree
//! and its sorted neighbours (delta varints).

use rdb_common::sync::Mutex;
use std::cell::RefCell;
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

/// Similarity between two stored vectors of a field (larger — closer).
pub trait Space: Sync {
    fn len(&self) -> usize;
    fn sim(&self, a: u32, b: u32) -> f32;
    /// Asks for the vector of a node to be brought into the cache (it is scored soon).
    fn prefetch(&self, _a: u32) {}
}

/// Brings the cache line at `p` into the cache: a hint, without effect on the program's results.
#[inline(always)]
pub fn prefetch(p: *const u8) {
    #[cfg(target_arch = "aarch64")]
    // SAFETY: `prfm` is a hint; it never faults, whatever the address, and reads nothing into registers.
    unsafe {
        std::arch::asm!("prfm pldl1keep, [{0}]", in(reg) p, options(nostack, readonly, preserves_flags));
    }
    #[cfg(target_arch = "x86_64")]
    // SAFETY: as above, `prefetcht0` is a hint that never faults.
    unsafe {
        std::arch::x86_64::_mm_prefetch(p as *const i8, std::arch::x86_64::_MM_HINT_T0);
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = p;
}

/// Graph parameters of the mapping (`index_options`).
#[derive(Clone, Copy, Debug)]
pub struct Params {
    pub m: usize,
    pub ef_construction: usize,
}

impl Default for Params {
    fn default() -> Self {
        Params {
            m: 16,
            ef_construction: 100,
        }
    }
}

/// A node with its similarity to the vector being searched for or inserted.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Scored {
    pub score: f32,
    pub node: u32,
}

impl Eq for Scored {}
impl PartialOrd for Scored {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Scored {
    /// Greater — better: a higher similarity, then a lower ordinal.
    fn cmp(&self, o: &Self) -> Ordering {
        self.score.total_cmp(&o.score).then(o.node.cmp(&self.node))
    }
}

/// Nodes visited by one search: a bit per node (small enough to stay in the core's cache); a reset clears only
/// the words the search touched.
struct Visited {
    bits: Vec<u64>,
    touched: Vec<u32>,
}

impl Visited {
    fn reset(&mut self, n: usize) {
        for w in self.touched.drain(..) {
            self.bits[w as usize] = 0;
        }
        let words = n.div_ceil(64);
        if self.bits.len() < words {
            self.bits.resize(words, 0);
        }
    }

    /// Marks a node; `false` — it was visited already.
    #[inline]
    fn insert(&mut self, node: u32) -> bool {
        let (w, bit) = ((node >> 6) as usize, 1u64 << (node & 63));
        let word = &mut self.bits[w];
        if *word & bit != 0 {
            return false;
        }
        if *word == 0 {
            self.touched.push(w as u32);
        }
        *word |= bit;
        true
    }
}

thread_local! {
    static VISITED: RefCell<Visited> = const { RefCell::new(Visited { bits: Vec::new(), touched: Vec::new() }) };
}

/// The least similarity a result must have, shared by the searches of one request over several graphs (the
/// segments of a shard): when one search holds `ef` results, a node below its worst cannot be among the best
/// `ef` of all of them, so the others stop following such nodes (as Lucene's multi-leaf collector does).
pub struct Floor(std::sync::atomic::AtomicU32);

impl Default for Floor {
    fn default() -> Self {
        Floor(std::sync::atomic::AtomicU32::new(Floor::key(f32::NEG_INFINITY)))
    }
}

impl Floor {
    /// The bits of a float in an order that agrees with the float's.
    fn key(x: f32) -> u32 {
        let b = x.to_bits();
        if b >> 31 == 1 {
            !b
        } else {
            b | 1 << 31
        }
    }

    #[inline]
    pub fn get(&self) -> f32 {
        let k = self.0.load(AtomicOrdering::Relaxed);
        f32::from_bits(if k >> 31 == 1 { k & !(1 << 31) } else { !k })
    }

    #[inline]
    pub fn raise(&self, x: f32) {
        self.0.fetch_max(Floor::key(x), AtomicOrdering::Relaxed);
    }
}

/// Where [`search_level`] finds the neighbours of a node: the level of a built graph (read in place), or a
/// function that copies them out (a graph under construction, whose lists are behind locks).
enum Nbrs<'a> {
    Level(&'a Level),
    Copy(&'a mut dyn FnMut(u32, &mut Vec<u32>)),
}

/// The beam search of one level from the scored nodes `entry`: the best `ef` nodes that `accept` lets in, best first;
/// `None` when `limit` nodes were scored before the end.
#[allow(clippy::too_many_arguments)]
fn search_level(
    sim: &dyn Fn(u32) -> f32,
    fetch: &dyn Fn(u32),
    mut neighbours: Nbrs<'_>,
    entry: &[Scored],
    ef: usize,
    accept: Option<&dyn Fn(u32) -> bool>,
    limit: usize,
    floor: Option<&Floor>,
    vis: &mut Visited,
    scored: &mut usize,
) -> Option<Vec<Scored>> {
    let mut cand: BinaryHeap<Scored> = BinaryHeap::with_capacity(ef * 2);
    let mut res: BinaryHeap<Reverse<Scored>> = BinaryHeap::with_capacity(ef + 1);
    let ok = |n: u32| accept.is_none_or(|a| a(n));
    for e in entry {
        if vis.insert(e.node) {
            cand.push(*e);
            if ok(e.node) {
                res.push(Reverse(*e));
                if res.len() > ef {
                    res.pop();
                }
            }
        }
    }
    let (mut buf, mut fresh) = (Vec::with_capacity(64), Vec::with_capacity(64));
    // the floor of other searches counts only once this one holds `ef` results of its own: before that the
    // search would stop where it entered the graph, far from the query
    let bar = |full: bool| {
        if full {
            floor.map_or(f32::NEG_INFINITY, |f| f.get())
        } else {
            f32::NEG_INFINITY
        }
    };
    while let Some(c) = cand.pop() {
        if res.len() >= ef && res.peek().is_some_and(|w| c.score < w.0.score) {
            break;
        }
        // other searches of the same request already hold `ef` better results
        if c.score < bar(res.len() >= ef) {
            break;
        }
        let list: &[u32] = match &mut neighbours {
            Nbrs::Level(lv) => lv.of(c.node),
            Nbrs::Copy(f) => {
                f(c.node, &mut buf);
                &buf
            }
        };
        // the vectors of the unvisited neighbours are fetched together before any is scored
        fresh.clear();
        for &n in list {
            if vis.insert(n) {
                fetch(n);
                fresh.push(n);
            }
        }
        // the neighbours of the candidate likely followed next are fetched while these are scored
        let mut ahead = None;
        if let (Nbrs::Level(lv), Some(nx)) = (&neighbours, cand.peek()) {
            lv.prefetch_list(nx.node);
            ahead = Some(nx.node);
        }
        if fresh.len() + *scored % 1024 >= 1024 {
            crate::util::in_time();
        }
        for &n in &fresh {
            *scored += 1;
            if *scored > limit {
                return None;
            }
            let s = Scored { score: sim(n), node: n };
            let full = res.len() >= ef;
            if (!full || res.peek().is_some_and(|w| s > w.0)) && s.score >= bar(full) {
                // (where its neighbour list lies is fetched now, in case the node is followed later)
                if let Nbrs::Level(lv) = &neighbours {
                    lv.prefetch_off(n);
                }
                cand.push(s);
                if ok(n) {
                    res.push(Reverse(s));
                    if res.len() > ef {
                        res.pop();
                    }
                    if let (Some(f), true) = (floor, res.len() >= ef) {
                        if let Some(w) = res.peek() {
                            f.raise(w.0.score);
                        }
                    }
                }
            }
        }
        // (a neighbour scored better than that candidate is followed next instead)
        if let (Nbrs::Level(lv), Some(nx)) = (&neighbours, cand.peek()) {
            if ahead != Some(nx.node) {
                lv.prefetch_list(nx.node);
            }
        }
    }
    let mut out: Vec<Scored> = res.into_iter().map(|r| r.0).collect();
    out.sort_unstable_by(|a, b| b.cmp(a));
    Some(out)
}

// ------------------------------------------------------------------ build

/// A graph under construction: per node and level its neighbours with their similarity to the node.
struct Building {
    levels: Vec<u8>,
    /// level 0 lists, by node
    l0: Vec<Mutex<Vec<(u32, f32)>>>,
    /// lists of the upper levels: node `n` at level `l ≥ 1` is `upper[up_at[n] + l - 1]`
    upper: Vec<Mutex<Vec<(u32, f32)>>>,
    up_at: Vec<u32>,
    entry: u32,
    top: usize,
    m: usize,
    ef: usize,
}

impl Building {
    fn list(&self, node: u32, level: usize) -> &Mutex<Vec<(u32, f32)>> {
        if level == 0 {
            &self.l0[node as usize]
        } else {
            &self.upper[self.up_at[node as usize] as usize + level - 1]
        }
    }

    fn max_conn(&self, level: usize) -> usize {
        if level == 0 {
            self.m * 2
        } else {
            self.m
        }
    }

    fn insert<S: Space>(&self, space: &S, node: u32, vis: &mut Visited) {
        let level = self.levels[node as usize] as usize;
        let sim = |x: u32| space.sim(node, x);
        let fetch = |x: u32| space.prefetch(x);
        let mut ep = vec![Scored {
            score: sim(self.entry),
            node: self.entry,
        }];
        let mut scored = 0usize;
        for l in (level + 1..=self.top).rev() {
            vis.reset(self.levels.len());
            let mut nb = |n: u32, out: &mut Vec<u32>| {
                out.clear();
                if let Ok(g) = self.list(n, l).lock() {
                    out.extend(g.iter().map(of));
                }
            };
            let nbrs = Nbrs::Copy(&mut nb);
            if let Some(best) = search_level(&sim, &fetch, nbrs, &ep, 1, None, usize::MAX, None, vis, &mut scored) {
                if !best.is_empty() {
                    ep = best;
                }
            }
        }
        for l in (0..=level.min(self.top)).rev() {
            vis.reset(self.levels.len());
            let mut nb = |n: u32, out: &mut Vec<u32>| {
                out.clear();
                if let Ok(g) = self.list(n, l).lock() {
                    out.extend(g.iter().map(of));
                }
            };
            let nbrs = Nbrs::Copy(&mut nb);
            let Some(found) = search_level(
                &sim,
                &fetch,
                nbrs,
                &ep,
                self.ef,
                None,
                usize::MAX,
                None,
                vis,
                &mut scored,
            ) else {
                continue;
            };
            let max = self.max_conn(l);
            let chosen = diverse(space, found.iter().filter(|c| c.node != node).copied(), max);
            if let Ok(mut own) = self.list(node, l).lock() {
                own.extend(chosen.iter().map(|c| (c.node | APART, c.score)));
                if own.len() > max {
                    shrink(space, &mut own, max);
                }
            }
            for c in &chosen {
                if let Ok(mut other) = self.list(c.node, l).lock() {
                    other.push((node, c.score));
                    if other.len() > max {
                        shrink(space, &mut other, max);
                    }
                }
            }
            if !found.is_empty() {
                ep = found;
            }
        }
    }

    /// Gives every node a way to it from the entry on level 0. The lists keep the nearest neighbours that differ, so
    /// of many equal vectors all but a few end up in no list, or in one far away: they are joined to each other here,
    /// and then every part of the graph that is still apart to the rest (Lucene connects its components as well).
    fn connect<S: Space>(&self, space: &S) {
        let n = self.levels.len();
        if n == 0 {
            return;
        }
        let first = |node: u32, pick: &dyn Fn(u32, f32) -> bool| -> Option<u32> {
            let list = self.l0[node as usize].lock().ok()?;
            list.iter().find(|x| pick(of(x), x.1)).map(of)
        };
        // where the next one that is put behind a node goes: the lists stay short, so what belongs to a full one goes to
        // the last one that was put there
        let mut place: std::collections::HashMap<u32, u32> = Default::default();
        let mut put = |behind: u32, node: u32| {
            let at = place.entry(behind).or_insert(behind);
            if let Ok(mut list) = self.l0[*at as usize].lock() {
                if list.iter().all(|x| of(x) != node) {
                    list.push((node, space.sim(*at, node)));
                }
                // (a node that is full already takes one more, which leads on)
                if list.len() >= self.max_conn(0) {
                    *at = node;
                }
            }
        };
        // the vector each one is equal to, through those it knows of: `of[x]` is `x` for the first of them
        let mut of: Vec<u32> = (0..n as u32).collect();
        fn root(of: &mut [u32], mut x: u32) -> u32 {
            while of[x as usize] != x {
                of[x as usize] = of[of[x as usize] as usize];
                x = of[x as usize];
            }
            x
        }
        for node in 0..n as u32 {
            if node % 1024 == 0 {
                crate::util::in_time();
            }
            let own = space.sim(node, node);
            if let Some(twin) = first(node, &|x, s| s == own && space.sim(x, x) == own) {
                let (a, b) = (root(&mut of, node), root(&mut of, twin));
                of[a.max(b) as usize] = a.min(b);
            }
        }
        for node in 0..n as u32 {
            let one = root(&mut of, node);
            if one != node {
                put(one, node);
            }
        }
        let mut found = vec![false; n];
        let mut next: Vec<u32> = Vec::new();
        let mut reach = |from: u32, found: &mut Vec<bool>| {
            found[from as usize] = true;
            next.push(from);
            while let Some(x) = next.pop() {
                if let Ok(list) = self.l0[x as usize].lock() {
                    for y in list.iter().map(|e| e.0 & !APART) {
                        if !std::mem::replace(&mut found[y as usize], true) {
                            next.push(y);
                        }
                    }
                }
            }
        };
        reach(self.entry, &mut found);
        for node in 0..n as u32 {
            if !found[node as usize] {
                put(first(node, &|x, _| found[x as usize]).unwrap_or(self.entry), node);
                reach(node, &mut found);
            }
        }
    }

    fn freeze(self) -> Graph {
        let n = self.levels.len();
        let take = |m: &Mutex<Vec<(u32, f32)>>| -> Vec<u32> {
            let mut v: Vec<u32> = m.lock().map(|g| g.iter().map(of).collect()).unwrap_or_default();
            v.sort_unstable();
            v
        };
        let mut levels = Vec::with_capacity(self.top + 1);
        let mut l0 = Level {
            nodes: None,
            off: Vec::with_capacity(n + 1),
            nbrs: Vec::new(),
        };
        l0.off.push(0);
        for m in &self.l0 {
            l0.nbrs.extend(take(m));
            l0.off.push(l0.nbrs.len() as u32);
        }
        levels.push(l0);
        for l in 1..=self.top {
            let mut lv = Level {
                nodes: Some(Vec::new()),
                off: vec![0],
                nbrs: Vec::new(),
            };
            for node in 0..n {
                if self.levels[node] as usize >= l {
                    if let Some(nodes) = lv.nodes.as_mut() {
                        nodes.push(node as u32);
                    }
                    lv.nbrs.extend(take(self.list(node as u32, l)));
                    lv.off.push(lv.nbrs.len() as u32);
                }
            }
            levels.push(lv);
        }
        Graph {
            entry: self.entry,
            levels,
        }
    }
}

/// Picks up to `max` neighbours from candidates (best first) with the diversity heuristic.
fn diverse<S: Space>(space: &S, cands: impl Iterator<Item = Scored>, max: usize) -> Vec<Scored> {
    let mut out: Vec<Scored> = Vec::with_capacity(max);
    for c in cands {
        if out.len() >= max {
            break;
        }
        if out.iter().all(|r| space.sim(c.node, r.node) < c.score) {
            out.push(c);
        }
    }
    out
}

/// In the lists of a graph that is built: this neighbour is known to differ from the others that have the mark, too.
const APART: u32 = 1 << 31;

/// The neighbour of an entry of such a list.
#[inline]
fn of(entry: &(u32, f32)) -> u32 {
    entry.0 & !APART
}

/// Brings an overflowing list back to `max` entries: drops the worst entry that is closer to a better
/// neighbour than to the node, or the worst entry when every one is diverse. Two entries found to differ once are not
/// compared again.
fn shrink<S: Space>(space: &S, list: &mut Vec<(u32, f32)>, max: usize) {
    list.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(of(a).cmp(&of(b))));
    while list.len() > max {
        let mut drop = list.len() - 1;
        let mut from = 0;
        'find: for i in (1..list.len()).rev() {
            let (ni, si) = (of(&list[i]), list[i].1);
            let known = list[i].0 & APART != 0;
            for e in &list[..i] {
                if known && e.0 & APART != 0 {
                    continue;
                }
                if space.sim(ni, of(e)) >= si {
                    (drop, from) = (i, i);
                    break 'find;
                }
            }
        }
        list.remove(drop);
        // (the entries behind the one that was dropped were compared with all before them)
        list[from..].iter_mut().for_each(|e| e.0 |= APART);
    }
}

/// Level of every node: `floor(-ln(U) / ln(m))`, from a generator seeded by the node count.
fn random_levels(n: usize, m: usize) -> Vec<u8> {
    let ml = 1.0 / (m.max(2) as f64).ln();
    let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ n as u64;
    (0..n)
        .map(|_| {
            // splitmix64
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            let u = ((z >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
            ((-u.ln() * ml).floor() as usize).min(15) as u8
        })
        .collect()
}

/// Builds the graph of a field. `threads` — insertion threads (small graphs are built by one).
/// Whether the links of a graph of `n` nodes can be counted in 32 bits, as its levels do.
pub fn fits(n: usize, m: usize) -> bool {
    n.saturating_mul(m.max(2) * 2) <= u32::MAX as usize
}

pub fn build<S: Space>(space: &S, params: Params, threads: usize) -> Graph {
    let wanted = WANTED.with_borrow(|w| w.clone());
    let n = space.len();
    assert!(n <= APART as usize, "a segment has fewer rows");
    let levels = random_levels(n, params.m);
    let mut up_at = vec![u32::MAX; n];
    let mut slots = 0usize;
    for (node, &l) in levels.iter().enumerate() {
        if l > 0 {
            up_at[node] = slots as u32;
            slots += l as usize;
        }
    }
    let entry = (0..n).max_by_key(|&i| (levels[i], Reverse(i))).unwrap_or(0);
    let b = Building {
        top: levels.get(entry).copied().unwrap_or(0) as usize,
        l0: (0..n).map(|_| Mutex::new(Vec::new())).collect(),
        upper: (0..slots).map(|_| Mutex::new(Vec::new())).collect(),
        up_at,
        levels,
        entry: entry as u32,
        m: params.m.max(2),
        ef: params.ef_construction.max(params.m),
    };
    let next = AtomicUsize::new(0);
    // (the insertion threads run at the scheduling class of the caller: a background build stays one)
    let low = is_utility();
    let work = || {
        if low {
            utility_qos();
        }
        VISITED.with(|v| {
            let mut vis = v.borrow_mut();
            loop {
                let start = next.fetch_add(64, AtomicOrdering::Relaxed);
                if start >= n {
                    break;
                }
                if wanted.as_ref().is_some_and(|w| !w()) {
                    crate::memgov::raise(crate::error::EsError::new(
                        404,
                        "index_not_found_exception",
                        "the segment of the graph is gone",
                    ));
                }
                for node in start..(start + 64).min(n) {
                    if node != entry {
                        b.insert(space, node as u32, &mut vis);
                    }
                }
            }
        })
    };
    if threads <= 1 || n < 20_000 {
        work();
    } else {
        // (each may be ended for want of memory where the caller may: then the build is)
        use crate::memgov;
        let ended = {
            let all: Vec<_> = (0..threads)
                .map(|_| {
                    memgov::along(|| {
                        let r = memgov::guarded(|| {
                            work();
                            Ok(())
                        });
                        if r.is_err() {
                            // (nothing is left for the others: what they build is of no use)
                            next.store(n, AtomicOrdering::Relaxed);
                        }
                        r
                    })
                })
                .collect();
            // (all of them are waited for; where there are no more threads, by those there are)
            let all = rdb_common::thread::at_most(threads, all, |work| work());
            all.into_iter().find_map(|r| match r {
                Ok(r) => r.err(),
                Err(p) => std::panic::resume_unwind(p),
            })
        };
        if let Some(e) = ended {
            memgov::raise(e);
        }
    }
    b.connect(space);
    b.freeze()
}

type Wanted = std::sync::Arc<dyn Fn() -> bool + Send + Sync>;

thread_local! {
    /// Whether anybody still wants the graph that is built, see [`while_wanted`].
    static WANTED: std::cell::RefCell<Option<Wanted>> = const { std::cell::RefCell::new(None) };
}

/// Runs `f`, in which [`build`] ends with an error as soon as `wanted` says no.
pub fn while_wanted<R>(wanted: Wanted, f: impl FnOnce() -> R) -> R {
    struct Back(Option<Wanted>);
    impl Drop for Back {
        fn drop(&mut self) {
            WANTED.set(self.0.take());
        }
    }
    let _back = Back(WANTED.replace(Some(wanted)));
    f()
}

/// Lowers the calling thread to the `utility` QoS class (macOS; elsewhere nothing): the scheduler then
/// prefers threads of a higher class, such as those answering searches, when cores are short.
fn utility_qos() {
    #[cfg(target_os = "macos")]
    // SAFETY: changes the scheduling class of the calling thread only
    unsafe {
        libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_UTILITY, 0);
    }
}

#[cfg(target_os = "macos")]
thread_local! {
    /// The QoS class a thread had before [`set_utility_qos`] first lowered it.
    static OWN_QOS: std::cell::Cell<Option<libc::qos_class_t>> = const { std::cell::Cell::new(None) };
}

/// Puts the calling thread in the `utility` QoS class (`true`) or back in the class it had (`false`).
pub fn set_utility_qos(low: bool) {
    #[cfg(target_os = "macos")]
    {
        let own = OWN_QOS.with(|c| match c.get() {
            Some(q) => q,
            None => {
                let mut class = libc::qos_class_t::QOS_CLASS_UNSPECIFIED;
                let mut prio = 0;
                // SAFETY: reads the class of the calling thread into the two locals
                unsafe { libc::pthread_get_qos_class_np(libc::pthread_self(), &mut class, &mut prio) };
                c.set(Some(class));
                class
            }
        });
        if low {
            utility_qos();
        } else if !matches!(own, libc::qos_class_t::QOS_CLASS_UNSPECIFIED) {
            // SAFETY: changes the scheduling class of the calling thread only
            unsafe { libc::pthread_set_qos_class_self_np(own, 0) };
        } else if is_utility() {
            // SAFETY: as above
            unsafe { libc::pthread_set_qos_class_self_np(libc::qos_class_t::QOS_CLASS_DEFAULT, 0) };
        }
    }
    #[cfg(not(target_os = "macos"))]
    let _ = low;
}

/// Whether the calling thread runs at the `utility` QoS class (see [`utility_qos`]).
fn is_utility() -> bool {
    #[cfg(target_os = "macos")]
    {
        let mut class = libc::qos_class_t::QOS_CLASS_UNSPECIFIED;
        let mut prio = 0;
        // SAFETY: reads the class of the calling thread into the two locals
        let ok = unsafe { libc::pthread_get_qos_class_np(libc::pthread_self(), &mut class, &mut prio) } == 0;
        ok && matches!(class, libc::qos_class_t::QOS_CLASS_UTILITY)
    }
    #[cfg(not(target_os = "macos"))]
    false
}

// ------------------------------------------------------------------ search

/// One level of a built graph: per node (level 0: every node; above: `nodes`, ascending) its neighbours.
struct Level {
    nodes: Option<Vec<u32>>,
    off: Vec<u32>,
    nbrs: Vec<u32>,
}

impl Level {
    /// Fetches the offset of a node's list of level 0 into the cache (a hint; upper levels: nothing).
    #[inline]
    fn prefetch_off(&self, node: u32) {
        if self.nodes.is_none() {
            if let Some(o) = self.off.get(node as usize) {
                prefetch(o as *const u32 as *const u8);
            }
        }
    }

    /// Fetches a node's list of level 0 into the cache (a hint; upper levels: nothing).
    #[inline]
    fn prefetch_list(&self, node: u32) {
        if self.nodes.is_some() {
            return;
        }
        let i = node as usize;
        if let (Some(&a), Some(&b)) = (self.off.get(i), self.off.get(i + 1)) {
            if let Some(list) = self.nbrs.get(a as usize..b as usize) {
                let p = list.as_ptr() as *const u8;
                for at in (0..list.len() * 4).step_by(64) {
                    prefetch(p.wrapping_add(at));
                }
            }
        }
    }

    #[inline]
    fn of(&self, node: u32) -> &[u32] {
        let i = match &self.nodes {
            None => node as usize,
            Some(nodes) => match nodes.binary_search(&node) {
                Ok(i) => i,
                Err(_) => return &[],
            },
        };
        match (self.off.get(i), self.off.get(i + 1)) {
            (Some(&a), Some(&b)) => self.nbrs.get(a as usize..b as usize).unwrap_or(&[]),
            _ => &[],
        }
    }
}

/// A built graph.
pub struct Graph {
    entry: u32,
    levels: Vec<Level>,
}

impl Graph {
    /// Nodes of the graph.
    pub fn len(&self) -> usize {
        self.levels.first().map_or(0, |l| l.off.len().saturating_sub(1))
    }

    /// Memory the graph occupies (its weight in the cache).
    pub fn bytes(&self) -> usize {
        self.levels
            .iter()
            .map(|l| (l.off.len() + l.nbrs.len() + l.nodes.as_ref().map_or(0, |n| n.len())) * 4)
            .sum::<usize>()
            + 64
    }

    /// The best `ef` accepted nodes to the query, best first; `None` — more than `limit` nodes would have to
    /// be scored (the caller scans instead). `scored` counts the similarities computed.
    #[allow(clippy::too_many_arguments)]
    pub fn search(
        &self,
        sim: &dyn Fn(u32) -> f32,
        fetch: &dyn Fn(u32),
        ef: usize,
        accept: Option<&dyn Fn(u32) -> bool>,
        limit: usize,
        floor: Option<&Floor>,
        scored: &mut usize,
    ) -> Option<Vec<Scored>> {
        let n = self.len();
        if n == 0 {
            return Some(Vec::new());
        }
        VISITED.with(|v| {
            let mut vis = v.borrow_mut();
            let mut ep = vec![Scored {
                score: sim(self.entry),
                node: self.entry,
            }];
            *scored += 1;
            for l in (1..self.levels.len()).rev() {
                vis.reset(n);
                let lv = &self.levels[l];
                let best = search_level(
                    sim,
                    fetch,
                    Nbrs::Level(lv),
                    &ep,
                    1,
                    None,
                    usize::MAX,
                    None,
                    &mut vis,
                    scored,
                )?;
                if !best.is_empty() {
                    ep = best;
                }
            }
            vis.reset(n);
            let l0 = &self.levels[0];
            search_level(
                sim,
                fetch,
                Nbrs::Level(l0),
                &ep,
                ef.max(1),
                accept,
                limit,
                floor,
                &mut vis,
                scored,
            )
        })
    }

    // -------------------------------------------------------------- file form

    pub fn encode(&self, out: &mut Vec<u8>) {
        put_var(out, self.len() as u64);
        put_var(out, self.entry as u64);
        put_var(out, self.levels.len() as u64);
        for lv in &self.levels {
            let count = lv.off.len() - 1;
            if let Some(nodes) = &lv.nodes {
                put_var(out, count as u64);
                put_sorted(out, nodes);
            }
            for i in 0..count {
                let nb = &lv.nbrs[lv.off[i] as usize..lv.off[i + 1] as usize];
                put_var(out, nb.len() as u64);
                put_sorted(out, nb);
            }
        }
    }

    pub fn decode(b: &[u8]) -> Option<Graph> {
        let mut at = 0usize;
        let n = get_var(b, &mut at)? as usize;
        let entry = u32::try_from(get_var(b, &mut at)?).ok()?;
        let count = get_var(b, &mut at)? as usize;
        if count > 64 || n > b.len() || (n > 0 && entry as usize >= n) {
            return None;
        }
        let mut levels = Vec::with_capacity(count);
        for l in 0..count {
            let (nodes, len) = if l == 0 {
                (None, n)
            } else {
                let len = get_var(b, &mut at)? as usize;
                if len > n {
                    return None;
                }
                (Some(get_sorted(b, &mut at, len, n)?), len)
            };
            let mut off = Vec::with_capacity(len + 1);
            off.push(0u32);
            let mut nbrs = Vec::new();
            for _ in 0..len {
                let d = get_var(b, &mut at)? as usize;
                if d > n {
                    return None;
                }
                nbrs.extend(get_sorted(b, &mut at, d, n)?);
                off.push(u32::try_from(nbrs.len()).ok()?);
            }
            levels.push(Level { nodes, off, nbrs });
        }
        (at == b.len()).then_some(Graph { entry, levels })
    }
}

fn put_var(out: &mut Vec<u8>, mut x: u64) {
    while x >= 0x80 {
        out.push((x as u8) | 0x80);
        x >>= 7;
    }
    out.push(x as u8);
}

fn get_var(b: &[u8], at: &mut usize) -> Option<u64> {
    let mut x = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *b.get(*at)?;
        *at += 1;
        x |= ((byte & 0x7f) as u64) << shift;
        if byte < 0x80 {
            return Some(x);
        }
    }
    None
}

/// Ascending values as delta varints.
fn put_sorted(out: &mut Vec<u8>, v: &[u32]) {
    let mut prev = 0u32;
    for &x in v {
        put_var(out, (x - prev) as u64);
        prev = x;
    }
}

fn get_sorted(b: &[u8], at: &mut usize, len: usize, n: usize) -> Option<Vec<u32>> {
    let mut out = Vec::with_capacity(len);
    let mut prev = 0u64;
    for _ in 0..len {
        prev = prev.checked_add(get_var(b, at)?)?;
        if prev >= n as u64 {
            return None;
        }
        out.push(prev as u32);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Points(Vec<[f32; 4]>);

    impl Space for Points {
        fn len(&self) -> usize {
            self.0.len()
        }
        fn sim(&self, a: u32, b: u32) -> f32 {
            let (x, y) = (&self.0[a as usize], &self.0[b as usize]);
            -x.iter().zip(y).map(|(p, q)| (p - q) * (p - q)).sum::<f32>()
        }
    }

    fn points(n: usize) -> Points {
        let mut s = 12345u64;
        let mut r = || {
            s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((s >> 33) as f32) / (1u64 << 31) as f32
        };
        Points((0..n).map(|_| [r(), r(), r(), r()]).collect())
    }

    /// A list keeps the entries it keeps when every pair is compared each time.
    #[test]
    fn lists_shrink_as_if_every_pair_was_compared() {
        fn all_pairs(p: &Points, list: &mut Vec<(u32, f32)>, max: usize) {
            list.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            while list.len() > max {
                let close = |i: &usize| list[..*i].iter().any(|e| p.sim(list[*i].0, e.0) >= list[*i].1);
                let drop = (1..list.len()).rev().find(close).unwrap_or(list.len() - 1);
                list.remove(drop);
            }
        }
        let p = points(900);
        for node in 0..30u32 {
            let (mut a, mut b): (Vec<(u32, f32)>, Vec<(u32, f32)>) = Default::default();
            for x in (30..900u32).filter(|x| x % 3 == node % 3) {
                a.push((x, p.sim(node, x)));
                b.push((x, p.sim(node, x)));
                if a.len() > 16 {
                    shrink(&p, &mut a, 16);
                    all_pairs(&p, &mut b, 16);
                    let plain: Vec<(u32, f32)> = a.iter().map(|e| (of(e), e.1)).collect();
                    assert_eq!(plain, b);
                }
            }
        }
    }

    #[test]
    fn finds_the_nearest_and_round_trips() {
        let p = points(3000);
        let g = build(
            &p,
            Params {
                m: 8,
                ef_construction: 64,
            },
            1,
        );
        let mut bytes = Vec::new();
        g.encode(&mut bytes);
        let g = Graph::decode(&bytes).unwrap();
        assert_eq!(g.len(), 3000);
        let mut hits = 0;
        for q in 0..100u32 {
            let target = [0.01 * q as f32, 0.5, 0.3, 0.9];
            let sim = |x: u32| {
                -p.0[x as usize]
                    .iter()
                    .zip(&target)
                    .map(|(a, b)| (a - b) * (a - b))
                    .sum::<f32>()
            };
            let mut exact: Vec<Scored> = (0..3000).map(|x| Scored { score: sim(x), node: x }).collect();
            exact.sort_unstable_by(|a, b| b.cmp(a));
            let mut scored = 0;
            let found = g
                .search(&sim, &|_| {}, 20, None, usize::MAX, None, &mut scored)
                .unwrap();
            assert!(scored < 3000);
            let top: Vec<u32> = found.iter().take(10).map(|s| s.node).collect();
            hits += exact[..10].iter().filter(|e| top.contains(&e.node)).count();
        }
        assert!(hits >= 950, "recall@10 {hits}/1000");
        // a filter keeps only accepted nodes; a low limit gives up
        let sim = |x: u32| -(x as f32);
        let even = |x: u32| x.is_multiple_of(2);
        let mut scored = 0;
        let found = g
            .search(&sim, &|_| {}, 5, Some(&even), usize::MAX, None, &mut scored)
            .unwrap();
        assert_eq!(found.len(), 5);
        assert!(found.iter().all(|s| s.node % 2 == 0));
        assert!(g.search(&sim, &|_| {}, 5, None, 3, None, &mut scored).is_none());
        assert!(Graph::decode(&bytes[..bytes.len() - 1]).is_none());
    }

    #[test]
    fn equal_vectors_are_all_found() {
        // (among others: every third one is the same)
        let mut p = points(6000);
        p.0.iter_mut().step_by(3).for_each(|v| *v = [0.5; 4]);
        let params = Params {
            m: 16,
            ef_construction: 100,
        };
        let g = build(&p, params, 1);
        let sim = |x: u32| -p.0[x as usize].iter().map(|a| (a - 0.5) * (a - 0.5)).sum::<f32>();
        let find = |ef: usize, accept: Option<&dyn Fn(u32) -> bool>| {
            g.search(&sim, &|_| {}, ef, accept, usize::MAX, None, &mut 0).unwrap()
        };
        assert_eq!(find(1000, None).len(), 1000);
        assert!(find(1000, None).iter().all(|s| s.score == 0.0));
        assert_eq!(find(10, Some(&|x| x % 3 == 0 && x > 5900)).len(), 10);
        // (and the lists stay as short as they were)
        let lists = &g.levels[0].off;
        assert!(lists.windows(2).all(|w| w[1] - w[0] <= 34));
    }

    #[test]
    fn a_graph_whose_links_cannot_be_counted_is_not_built() {
        assert!(fits(1_000_000, 16) && fits(0, 16) && fits(4_194_303, 512));
        assert!(!fits(4_194_305, 512) && !fits(usize::MAX, 16));
    }

    #[test]
    fn floor_orders_like_floats() {
        let f = Floor::default();
        assert_eq!(f.get(), f32::NEG_INFINITY);
        for x in [-3.5f32, -0.0, 0.25, 7.0, 2.0] {
            f.raise(x);
        }
        assert_eq!(f.get(), 7.0);
        let g = Floor::default();
        g.raise(-2.0);
        g.raise(-5.0);
        assert_eq!(g.get(), -2.0);
    }

    #[test]
    fn parallel_build_has_the_same_quality() {
        let p = points(30_000);
        let g = build(
            &p,
            Params {
                m: 8,
                ef_construction: 48,
            },
            4,
        );
        let mut hits = 0;
        for q in 0..50u32 {
            let target = p.0[(q * 597) as usize];
            let sim = |x: u32| {
                -p.0[x as usize]
                    .iter()
                    .zip(&target)
                    .map(|(a, b)| (a - b) * (a - b))
                    .sum::<f32>()
            };
            let mut scored = 0;
            let found = g
                .search(&sim, &|_| {}, 32, None, usize::MAX, None, &mut scored)
                .unwrap();
            hits += found.first().is_some_and(|s| s.node == q * 597) as usize;
        }
        assert!(hits >= 49, "{hits}/50");
    }
}
