//! The word lattice shared by the dictionary tokenizers (`kuromoji`, `nori`), as Lucene's `Viterbi` walks it.
//!
//! Arcs are words; an arc ending at a position remembers the cheapest path that reaches it. The best path is
//! committed piece by piece: at a position where a single arc ends and no word reaches further, every path
//! goes through that arc, so the words before it are final. When no such position shows up for
//! `MAX_BACKTRACE_GAP` characters the cheapest live arc is taken and the others are dropped — a heuristic, kept
//! because it decides what the reference returns on long unbroken text.

/// The distance after which a path is committed without waiting for a position every path goes through.
const MAX_BACKTRACE_GAP: usize = 1024;

/// What the lattice needs to know of an arc.
pub(crate) trait Link: Copy {
    fn cost(&self) -> i32;
    fn set_cost(&mut self, cost: i32);
    /// the position the path came from and the index of the arc that ends there
    fn from(&self) -> (usize, usize);
}

pub(crate) struct Lattice<A> {
    /// the arcs that end at each position
    pub arcs: Vec<Vec<A>>,
    /// the position up to which the path is committed
    committed: usize,
    /// the furthest position an arc ends at
    reach: usize,
}

/// Commits a piece of the path: called with the arcs, the position the path is committed up to, and the
/// position and index of the arc the piece ends with. It may rewrite the arcs of the piece.
pub(crate) trait Trace<A>: FnMut(&mut [Vec<A>], usize, usize, usize) {}
impl<A, F: FnMut(&mut [Vec<A>], usize, usize, usize)> Trace<A> for F {}

/// The plain trace: the arcs of the piece as (end position, arc), appended to `path` in text order.
pub(crate) fn trace<A: Link>(arcs: &[Vec<A>], committed: usize, end: usize, index: usize, path: &mut Vec<(usize, A)>) {
    let first = path.len();
    let (mut pos, mut i) = (end, index);
    while pos > committed {
        let arc = arcs[pos][i];
        path.push((pos, arc));
        (pos, i) = arc.from();
    }
    path[first..].reverse();
}

impl<A: Link> Lattice<A> {
    pub fn new(len: usize, start: A) -> Self {
        crate::analysis::charge((len + 1) * std::mem::size_of::<Vec<A>>());
        let mut arcs = vec![Vec::new(); len + 1];
        arcs[0].push(start);
        Self {
            arcs,
            committed: 0,
            reach: 0,
        }
    }

    #[inline]
    pub fn push(&mut self, end: usize, arc: A) {
        self.arcs[end].push(arc);
        self.reach = self.reach.max(end);
    }

    /// To be called at each position where arcs end, before the words starting there are added: commits what
    /// can be committed. Returns the position to go on from (further ahead when the path was forced).
    #[inline]
    pub fn settle(&mut self, pos: usize, trace: &mut impl Trace<A>) -> usize {
        if pos > self.committed && self.arcs[pos].len() == 1 && self.reach <= pos {
            trace(&mut self.arcs, self.committed, pos, 0);
            self.commit(pos);
            // costs restart, so a long text does not overflow them
            self.arcs[pos][0].set_cost(0);
        }
        if pos - self.committed >= MAX_BACKTRACE_GAP {
            return self.force(pos, trace);
        }
        pos
    }

    #[cold]
    #[inline(never)]
    fn force(&mut self, pos: usize, trace: &mut impl Trace<A>) -> usize {
        let last = self.reach.max(pos);
        let mut least: Option<(i32, usize, usize)> = None;
        for at in pos..=last {
            for (i, a) in self.arcs[at].iter().enumerate() {
                if least.is_none_or(|l| a.cost() < l.0) {
                    least = Some((a.cost(), at, i));
                }
            }
        }
        let Some((_, at, i)) = least else { return pos };
        for other in pos..=last {
            if other != at {
                self.arcs[other].clear();
            }
        }
        crate::util::paced(last - pos + 1);
        // (there are no others any more)
        self.reach = at;
        let arc = self.arcs[at][i];
        self.arcs[at].clear();
        self.arcs[at].push(arc);
        trace(&mut self.arcs, self.committed, at, 0);
        self.commit(at);
        for a in &mut self.arcs[at] {
            a.set_cost(0);
        }
        at
    }

    /// Commits the path that ends with arc `index` at the end of the text.
    pub fn finish(&mut self, index: usize, trace: &mut impl Trace<A>) {
        let end = self.arcs.len() - 1;
        trace(&mut self.arcs, self.committed, end, index);
        self.commit(end);
    }

    /// The path is final up to `to`: no arc before it is looked at again (a long text would keep them all).
    fn commit(&mut self, to: usize) {
        for arcs in &mut self.arcs[self.committed..to] {
            *arcs = Vec::new();
        }
        self.committed = to;
    }
}

/// How many of the indexes `lo..hi` come before the first one for which `before` is false (binary search over
/// a partitioned range).
#[inline]
pub(crate) fn partition(lo: usize, hi: usize, before: impl Fn(usize) -> bool) -> usize {
    let (mut a, mut b) = (lo, hi);
    while a < b {
        let mid = (a + b) / 2;
        if before(mid) {
            a = mid + 1;
        } else {
            b = mid;
        }
    }
    a - lo
}
