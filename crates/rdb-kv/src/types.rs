//! The values a key holds. Small hashes and sets keep the order Redis gives them in its compact encodings
//! (insertion order, integers sorted), so that replies match byte for byte where Redis's order is fixed.
use crate::num::parse_i64;
use indexmap::{IndexMap, IndexSet};
use std::cmp::Ordering;
use std::collections::{HashMap, VecDeque};

pub type Bytes = Vec<u8>;

/// A list, and whether Redis would hold it as a quicklist now (it converts back only below half the limit).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct List {
    v: VecDeque<Bytes>,
    /// The lengths of the elements, added up.
    bytes: usize,
    /// What they take in the listpack of Redis, see [`List::lp_bytes`].
    packed: usize,
    pub quick: bool,
}

impl std::ops::Deref for List {
    type Target = VecDeque<Bytes>;
    fn deref(&self) -> &VecDeque<Bytes> {
        &self.v
    }
}

impl From<VecDeque<Bytes>> for List {
    fn from(v: VecDeque<Bytes>) -> List {
        let bytes = v.iter().map(Vec::len).sum();
        let packed = v.iter().map(List::lp_entry).sum();
        List {
            v,
            bytes,
            packed,
            quick: false,
        }
    }
}

impl List {
    /// The lengths of the elements, added up.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn push(&mut self, x: Bytes, left: bool) {
        self.bytes += x.len();
        self.packed += Self::lp_entry(&x);
        if left {
            self.v.push_front(x);
        } else {
            self.v.push_back(x);
        }
    }
    pub fn pop(&mut self, left: bool) -> Option<Bytes> {
        let x = if left { self.v.pop_front() } else { self.v.pop_back() }?;
        self.bytes -= x.len();
        self.packed -= Self::lp_entry(&x);
        Some(x)
    }
    /// Puts `x` in the place of the element `i`, which is there.
    pub fn set(&mut self, i: usize, x: Bytes) {
        self.bytes = self.bytes + x.len() - self.v[i].len();
        self.packed = self.packed + Self::lp_entry(&x) - Self::lp_entry(&self.v[i]);
        self.v[i] = x;
    }
    pub fn insert(&mut self, i: usize, x: Bytes) {
        self.bytes += x.len();
        self.packed += Self::lp_entry(&x);
        self.v.insert(i, x);
    }
    /// Keeps the elements `from..to`.
    pub fn trim(&mut self, from: usize, to: usize) {
        for x in self.v.range(..from).chain(self.v.range(to..)) {
            self.bytes -= x.len();
            self.packed -= Self::lp_entry(x);
        }
        self.v.truncate(to);
        self.v.drain(..from);
    }
    /// Removes the elements equal to `x`, at most `limit`, from the first or from the last; how many there were.
    pub fn remove(&mut self, x: &[u8], limit: usize, from_last: bool) -> usize {
        // (each of a few is taken out by itself: what is past the last of them is not looked at)
        const FEW: usize = 8;
        if limit <= FEW {
            let mut at = if from_last { self.v.len() } else { 0 };
            let mut removed = 0;
            while removed < limit {
                let next = if from_last {
                    self.v.range(..at).rposition(|y| y == x)
                } else {
                    self.v.range(at..).position(|y| y == x).map(|i| at + i)
                };
                let Some(i) = next else { break };
                if let Some(old) = self.v.remove(i) {
                    self.bytes -= old.len();
                    self.packed -= Self::lp_entry(&old);
                }
                at = i;
                removed += 1;
            }
            return removed;
        }
        let skip = if from_last {
            self.v.iter().filter(|y| *y == x).count().saturating_sub(limit)
        } else {
            0
        };
        let (mut seen, mut removed) = (0, 0);
        self.v.retain(|y| {
            if y != x {
                return true;
            }
            seen += 1;
            let go = seen > skip && removed < limit;
            removed += go as usize;
            !go
        });
        self.bytes -= removed * x.len();
        self.packed -= removed * Self::lp_entry(x);
        removed
    }
    /// The bytes of the listpack Redis would hold this in (`lpBytes`): 7 of header and end, and per entry
    /// its encoding, the data and the length of the entry written backwards.
    pub fn lp_bytes(&self) -> usize {
        7 + self.packed
    }

    fn lp_entry(b: impl AsRef<[u8]>) -> usize {
        let b = b.as_ref();
        let n = match crate::num::parse_i64(b).filter(|_| b.len() <= 20) {
            Some(i) if (0..=127).contains(&i) => 1,
            Some(i) if (-4096..4096).contains(&i) => 2,
            Some(i) if (-32768..32768).contains(&i) => 3,
            Some(i) if (-8_388_608..8_388_608).contains(&i) => 4,
            Some(i) if (i32::MIN as i64..=i32::MAX as i64).contains(&i) => 5,
            Some(_) => 9,
            None if b.len() < 64 => 1 + b.len(),
            None if b.len() < 4096 => 2 + b.len(),
            None => 5 + b.len(),
        };
        let back = match n {
            0..=127 => 1,
            128..=16382 => 2,
            16383..=2_097_150 => 3,
            2_097_151..=268_435_454 => 4,
            _ => 5,
        };
        n + back
    }

    /// Moves `quick` as Redis converts after a write: to a quicklist past the limit of one node, back to a
    /// listpack below half of it. `fresh`: the list was made by this command (it gets the encoding that fits).
    pub fn reencode(&mut self, fresh: bool) {
        self.quick = self.quick_after(fresh);
    }

    /// The bytes of the listpack are past `max`.
    fn lp_over(&self, max: usize) -> bool {
        self.lp_bytes() > max
    }

    /// What [`List::reencode`] makes of `quick`.
    pub fn quick_after(&self, fresh: bool) -> bool {
        let (sz, count) = limits::list_node_limit();
        if !self.quick {
            return match sz {
                Some(s) => self.lp_over(s),
                // (a node of a counted size still has a safety limit of 8 KB)
                None => self.v.len() > count || self.lp_over(8192),
            };
        }
        let (s, c) = if fresh {
            (sz, count)
        } else {
            (sz.map(|s| s / 2), count / 2)
        };
        match s {
            Some(s) => self.lp_over(s),
            None => self.v.len() > c || self.lp_over(8192),
        }
    }
}

/// Limits of the compact encodings of Redis 7.2+, set with `CONFIG SET` (process-wide; defaults of Redis).
pub mod limits {
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    pub static HASH_ENTRIES: AtomicUsize = AtomicUsize::new(128);
    pub static HASH_VALUE: AtomicUsize = AtomicUsize::new(64);
    pub static SET_INTSET: AtomicUsize = AtomicUsize::new(512);
    pub static SET_ENTRIES: AtomicUsize = AtomicUsize::new(128);
    pub static SET_VALUE: AtomicUsize = AtomicUsize::new(64);
    pub static ZSET_ENTRIES: AtomicUsize = AtomicUsize::new(128);
    pub static ZSET_VALUE: AtomicUsize = AtomicUsize::new(64);
    /// `list-max-listpack-size`: entries when positive, -1..-5 for 4..64 KB.
    pub static LIST_SIZE: AtomicI64 = AtomicI64::new(-2);
    pub fn get(a: &AtomicUsize) -> usize {
        a.load(Ordering::Relaxed)
    }
    /// The settings by their Redis names (old `ziplist` names too).
    pub fn by_name(name: &str) -> Option<&'static AtomicUsize> {
        Some(match name {
            "hash-max-listpack-entries" | "hash-max-ziplist-entries" => &HASH_ENTRIES,
            "hash-max-listpack-value" | "hash-max-ziplist-value" => &HASH_VALUE,
            "set-max-intset-entries" => &SET_INTSET,
            "set-max-listpack-entries" => &SET_ENTRIES,
            "set-max-listpack-value" => &SET_VALUE,
            "zset-max-listpack-entries" | "zset-max-ziplist-entries" => &ZSET_ENTRIES,
            "zset-max-listpack-value" | "zset-max-ziplist-value" => &ZSET_VALUE,
            _ => return None,
        })
    }
    pub const NAMES: [&str; 7] = [
        "hash-max-listpack-entries",
        "hash-max-listpack-value",
        "set-max-intset-entries",
        "set-max-listpack-entries",
        "set-max-listpack-value",
        "zset-max-listpack-entries",
        "zset-max-listpack-value",
    ];
    /// The limit of one node of a quicklist: bytes when the setting is negative, else entries
    /// (`quicklistNodeLimit`: 0 counts as 1, below -5 as -5).
    pub fn list_node_limit() -> (Option<usize>, usize) {
        let l = LIST_SIZE.load(Ordering::Relaxed);
        if l >= 0 {
            (None, l.max(1) as usize)
        } else {
            (Some(4096usize << (-l.max(-5) - 1)), usize::MAX)
        }
    }
}
use limits::{get as lim, HASH_ENTRIES, HASH_VALUE, SET_ENTRIES, SET_INTSET, SET_VALUE, ZSET_ENTRIES, ZSET_VALUE};

/// Whether a container has room for far more than the `len` things it holds: what grew to `cap` places by itself has no more
/// than twice as many.
pub(crate) fn roomy(len: usize, cap: usize) -> bool {
    cap > 4 * len.max(FEW)
}

/// The places that are counted beside the things themselves: those past what a container takes as it grows.
pub(crate) fn spare(len: usize, cap: usize) -> usize {
    cap.saturating_sub(2 * len.max(FEW))
}

/// The places that one with `len` things is made anew with, or a table with up to twice as many.
pub(crate) fn kept(len: usize) -> usize {
    len.max(FEW)
}

/// Notes the places of a table as it grows. It does not tell them later: a place that something left is not free until the
/// table is made anew, and is missing from its `capacity`.
pub(crate) fn most(places: &mut usize, capacity: usize) {
    *places = capacity.max(*places);
}

/// Things that are not worth it.
const FEW: usize = 16;

/// The most things of a compact hash or set that are moved up when one before them goes. The settings may call a far larger
/// one compact: there the last takes the place, as in a large one.
const IN_ORDER: usize = 4096;

#[derive(Clone, Debug)]
pub enum Value {
    Str(Bytes),
    List(List),
    Hash(Hash),
    Set(Set),
    ZSet(ZSet),
    Stream(Box<crate::stream::Stream>),
    /// A document of `JSON.*` (the type of the RedisJSON module).
    Json(Box<crate::json::Doc>),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Str(_) => "string",
            Value::List(_) => "list",
            Value::Hash(_) => "hash",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
            Value::Stream(_) => "stream",
            Value::Json(_) => "ReJSON-RL",
        }
    }

    /// The encoding Redis would report (`OBJECT ENCODING`).
    pub fn encoding(&self) -> &'static str {
        match self {
            // (a string grown in place, by APPEND or SETRANGE, has room to spare: Redis keeps those raw)
            Value::Str(b) if b.capacity() > b.len() => "raw",
            Value::Str(b) => {
                if b.len() <= 20 && parse_i64(b).is_some() {
                    "int"
                } else if b.len() <= 44 {
                    "embstr"
                } else {
                    "raw"
                }
            }
            Value::List(l) => {
                if l.quick {
                    "quicklist"
                } else {
                    "listpack"
                }
            }
            Value::Hash(h) => {
                if h.packed {
                    "listpack"
                } else {
                    "hashtable"
                }
            }
            Value::Set(s) => {
                if s.ints {
                    "intset"
                } else if s.packed {
                    "listpack"
                } else {
                    "hashtable"
                }
            }
            Value::ZSet(z) => {
                if z.big {
                    "skiplist"
                } else {
                    "listpack"
                }
            }
            Value::Stream(_) => "stream",
            Value::Json(_) => "raw",
        }
    }

    /// An aggregate with nothing in it: Redis removes the key.
    pub fn is_empty_aggregate(&self) -> bool {
        match self {
            Value::Str(_) | Value::Stream(_) | Value::Json(_) => false,
            Value::List(l) => l.is_empty(),
            Value::Hash(h) => h.m.is_empty(),
            Value::Set(s) => s.m.is_empty(),
            Value::ZSet(z) => z.is_empty(),
        }
    }

    /// Makes room for the arguments of a command, `n` of them.
    pub fn reserve(&mut self, n: usize) {
        match self {
            Value::List(l) => l.v.reserve(n),
            Value::Set(s) => {
                s.m.reserve(n);
                most(&mut s.places, s.m.capacity());
            }
            // (a member and its score, a field and its value)
            Value::Hash(h) => {
                h.m.reserve(n / 2);
                most(&mut h.places, h.m.capacity());
            }
            Value::ZSet(z) => {
                z.by_member.reserve(n / 2);
                most(&mut z.places, z.by_member.capacity());
            }
            Value::Str(_) | Value::Stream(_) | Value::Json(_) => {}
        }
    }

    /// Things, and places for them.
    fn places(&self) -> (usize, usize) {
        match self {
            Value::List(l) => (l.v.len(), l.v.capacity()),
            Value::Hash(h) => (h.m.len(), h.places),
            Value::Set(s) => (s.m.len(), s.places),
            Value::ZSet(z) => (z.by_member.len(), z.places),
            // (they see to it themselves)
            Value::Str(_) | Value::Stream(_) | Value::Json(_) => (0, 0),
        }
    }

    /// Whether [`Value::fit`] has something to do.
    pub fn roomy(&self) -> bool {
        let (n, cap) = self.places();
        roomy(n, cap)
    }

    /// Gives back the places that most things have left, or that a command asked for in vain.
    pub fn fit(&mut self) {
        let keep = kept(self.places().0);
        match self {
            Value::List(l) => l.v.shrink_to(keep),
            Value::Hash(h) => {
                h.m.shrink_to(keep);
                h.places = h.m.capacity();
            }
            Value::Set(s) => {
                s.m.shrink_to(keep);
                s.places = s.m.capacity();
            }
            Value::ZSet(z) => {
                z.by_member.shrink_to(keep);
                z.places = z.by_member.capacity();
            }
            Value::Str(_) | Value::Stream(_) | Value::Json(_) => {}
        }
    }

    /// Memory of the value. O(1), so that each write can update it: the collections count the bytes of what they
    /// hold (a few elements would say little about a list with one large one), and places far past that.
    pub fn mem(&self) -> usize {
        let spare = {
            let (n, cap) = self.places();
            spare(n, cap)
        };
        48 + match self {
            Value::Str(b) => b.capacity(),
            Value::List(l) => l.bytes + 32 * l.len() + 24 * spare,
            Value::Hash(h) => h.bytes + 64 * h.m.len() + 64 * spare,
            Value::Set(s) => s.bytes + 40 * s.m.len() + 40 * spare,
            Value::ZSet(z) => 2 * z.bytes + 96 * z.len() + 33 * spare,
            Value::Stream(st) => st.mem(),
            Value::Json(j) => j.bytes(),
        }
    }
}

/// A hash: insertion order while it fits the compact encoding (deletes keep the order there too).
#[derive(Clone, Debug, Default)]
pub struct Hash {
    m: IndexMap<Bytes, Bytes>,
    /// The lengths of the fields and values, added up.
    bytes: usize,
    /// The places of the table, see [`most`].
    places: usize,
    pub packed: bool,
}

impl Hash {
    pub fn new() -> Hash {
        Hash {
            m: IndexMap::new(),
            bytes: 0,
            places: 0,
            packed: true,
        }
    }
    pub fn map(&self) -> &IndexMap<Bytes, Bytes> {
        &self.m
    }
    /// The lengths of the fields and values, added up.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn insert(&mut self, k: Bytes, v: Bytes) -> bool {
        if k.len() > lim(&HASH_VALUE) || v.len() > lim(&HASH_VALUE) {
            self.packed = false;
        }
        let (kl, vl) = (k.len(), v.len());
        let old = self.m.insert(k, v);
        most(&mut self.places, self.m.capacity());
        self.bytes = self.bytes + vl + old.as_ref().map_or(kl, |_| 0) - old.as_ref().map_or(0, Vec::len);
        let new = old.is_none();
        if self.m.len() > lim(&HASH_ENTRIES) {
            self.packed = false;
        }
        new
    }
    pub fn remove(&mut self, k: &[u8]) -> bool {
        let old = if self.packed && self.m.len() <= IN_ORDER {
            self.m.shift_remove(k)
        } else {
            self.m.swap_remove(k)
        };
        self.bytes -= old.as_ref().map_or(0, |v| k.len() + v.len());
        old.is_some()
    }
}

/// A set: integers sorted while all members are integers (intset), else insertion order while small (listpack).
#[derive(Clone, Debug, Default)]
pub struct Set {
    m: IndexSet<Bytes>,
    /// The lengths of the members, added up.
    bytes: usize,
    /// The places of the table, see [`most`].
    places: usize,
    pub ints: bool,
    pub packed: bool,
}

impl Set {
    pub fn new() -> Set {
        Set {
            m: IndexSet::new(),
            bytes: 0,
            places: 0,
            ints: true,
            packed: true,
        }
    }
    pub fn all(&self) -> &IndexSet<Bytes> {
        &self.m
    }
    /// The lengths of the members, added up.
    pub fn bytes(&self) -> usize {
        self.bytes
    }
    pub fn insert(&mut self, k: Bytes) -> bool {
        if self.m.contains(&k) {
            return false;
        }
        self.bytes += k.len();
        if self.ints && parse_i64(&k).is_none() {
            // an intset turns into a listpack in its sorted order, or into a hash table
            self.ints = false;
            if self.m.len() < lim(&SET_ENTRIES) && k.len() <= lim(&SET_VALUE) {
                let mut v: Vec<Bytes> = self.m.drain(..).collect();
                v.sort_by_key(|x| parse_i64(x).unwrap_or(0));
                self.m = v.into_iter().collect();
            } else {
                self.packed = false;
            }
        }
        if !self.ints && k.len() > lim(&SET_VALUE) {
            self.packed = false;
        }
        self.m.insert(k);
        most(&mut self.places, self.m.capacity());
        if self.ints && self.m.len() > lim(&SET_INTSET) {
            self.ints = false;
            self.packed = false;
        }
        if !self.ints && self.m.len() > lim(&SET_ENTRIES) {
            self.packed = false;
        }
        true
    }
    pub fn remove(&mut self, k: &[u8]) -> bool {
        let gone = if (self.packed || self.ints) && self.m.len() <= IN_ORDER {
            self.m.shift_remove(k)
        } else {
            self.m.swap_remove(k)
        };
        self.bytes -= if gone { k.len() } else { 0 };
        gone
    }
    pub fn contains(&self, k: &[u8]) -> bool {
        self.m.contains(k)
    }
    /// Members in the order Redis gives them.
    pub fn members(&self) -> Vec<Bytes> {
        let mut v: Vec<Bytes> = self.m.iter().cloned().collect();
        if self.ints {
            v.sort_by_key(|x| parse_i64(x).unwrap_or(0));
        }
        v
    }
}

/// A score that orders like Redis's: by value, -0 equal to 0 (NaN never gets in).
#[derive(Clone, Copy, Debug)]
pub struct Score(pub f64);

impl PartialEq for Score {
    fn eq(&self, o: &Score) -> bool {
        self.0 == o.0
    }
}
impl Eq for Score {}
impl PartialOrd for Score {
    fn partial_cmp(&self, o: &Score) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Score {
    fn cmp(&self, o: &Score) -> Ordering {
        self.0.partial_cmp(&o.0).unwrap_or(Ordering::Equal)
    }
}

/// A sorted set: members by (score, member), and the score of each member.
#[derive(Clone, Debug, Default)]
pub struct ZSet {
    by_member: HashMap<Bytes, f64>,
    pub by_score: crate::ranked::Ranked,
    /// The lengths of the members, added up.
    bytes: usize,
    /// The places of the table, see [`most`].
    places: usize,
    /// Redis would keep it as a skiplist (it has been past the listpack limits); for OBJECT ENCODING only.
    pub big: bool,
}

impl ZSet {
    pub fn len(&self) -> usize {
        self.by_member.len()
    }
    pub fn is_empty(&self) -> bool {
        self.by_member.is_empty()
    }
    pub fn score(&self, m: &[u8]) -> Option<f64> {
        self.by_member.get(m).copied()
    }
    /// Sets the score of `m`; true when `m` is new.
    pub fn insert(&mut self, m: Bytes, s: f64) -> bool {
        if m.len() > lim(&ZSET_VALUE) || self.by_member.len() >= lim(&ZSET_ENTRIES) && !self.by_member.contains_key(&m)
        {
            self.big = true;
        }
        // (a listpack holds a whole number as an integer, which has no -0)
        let s = if s == 0.0 && !self.big { 0.0 } else { s };
        match self.by_member.insert(m.clone(), s) {
            Some(old) => {
                if Score(old) != Score(s) {
                    self.by_score.remove(Score(old), &m);
                    self.by_score.insert(Score(s), m);
                } else {
                    // (-0 does not replace 0)
                    self.by_member.insert(m, old);
                }
                false
            }
            None => {
                self.bytes += m.len();
                self.by_score.insert(Score(s), m);
                most(&mut self.places, self.by_member.capacity());
                true
            }
        }
    }
    pub fn remove(&mut self, m: &[u8]) -> bool {
        match self.by_member.remove(m) {
            Some(s) => {
                self.bytes -= m.len();
                self.by_score.remove(Score(s), m);
                true
            }
            None => false,
        }
    }
    /// The rank of `m` from the lowest score.
    pub fn rank(&self, m: &[u8]) -> Option<usize> {
        let s = self.score(m)?;
        Some(self.by_score.rank(Score(s), m))
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Bytes, f64)> {
        self.by_score.iter().map(|(s, m)| (m, s.0))
    }
}

#[cfg(test)]
mod memory_tests {
    use super::*;

    /// Against a plain list, and the sum of its elements.
    #[test]
    fn a_list_removes_from_the_end_it_is_told_and_knows_its_size() {
        for limit in [1, 2, 7, 8, 9, 100] {
            for from_last in [false, true] {
                let all: Vec<Bytes> = (0..60u32).map(|i| (i % 4 * 300).to_string().into_bytes()).collect();
                let mut l = List::from(VecDeque::from(all.clone()));
                let mut want = all;
                let mut n = 0;
                while let Some(i) = match from_last {
                    _ if n == limit => None,
                    true => want.iter().rposition(|x| x == b"300"),
                    false => want.iter().position(|x| x == b"300"),
                } {
                    want.remove(i);
                    n += 1;
                }
                assert_eq!(l.remove(b"300", limit, from_last), n);
                assert!(l.iter().eq(&want), "{limit} {from_last}");
                l.trim(3, l.len() - 2);
                l.set(1, vec![b'x'; 500]);
                l.insert(2, b"-70000".to_vec());
                l.pop(true);
                l.push(vec![b'y'; 70], false);
                let sum: usize = l.iter().map(List::lp_entry).sum();
                assert_eq!(l.lp_bytes(), 7 + sum);
                assert_eq!(l.bytes(), l.iter().map(Vec::len).sum::<usize>());
            }
        }
    }

    /// The settings may call any size compact.
    #[test]
    fn limits_past_all_sizes_do_no_harm() {
        let was = limits::LIST_SIZE.swap(i64::MIN, std::sync::atomic::Ordering::Relaxed);
        let got = limits::list_node_limit();
        limits::LIST_SIZE.store(was, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(got, (Some(64 << 10), usize::MAX));
        let (mut h, mut s) = (Hash::new(), Set::new());
        for i in 0..IN_ORDER + 2 {
            h.insert(i.to_string().into_bytes(), Vec::new());
            s.insert(i.to_string().into_bytes());
        }
        (h.packed, s.packed) = (true, true);
        h.remove(b"0");
        s.remove(b"0");
        // (the last one came to its place: nothing was moved up)
        let last = (IN_ORDER + 1).to_string().into_bytes();
        assert_eq!(h.map().get_index(0).map(|x| x.0), Some(&last));
        assert_eq!(s.all().get_index(0), Some(&last));
        h.remove(&last);
        h.remove(b"1");
        assert_eq!(h.map().get_index(1).map(|x| x.0.as_slice()), Some(&b"2"[..]));
    }

    #[test]
    fn memory_is_counted_whatever_the_order_of_sizes() {
        let x = |i: usize| vec![b'a' + (i % 7) as u8; (i * 31) % 97];
        let (mut l, mut h, mut s) = (List::default(), Hash::new(), Set::new());
        l.push(vec![b'x'; 1 << 20], true);
        for i in 0..3000 {
            l.push(x(i), i % 3 == 0);
            h.insert(format!("f{}", i % 500).into_bytes(), x(i));
            s.insert(format!("{}{}", if i > 100 { "m" } else { "" }, i % 900).into_bytes());
            match i % 11 {
                0 => drop(l.pop(i % 2 == 0)),
                1 => l.set(i % l.len(), x(i + 5)),
                2 => l.insert(i % l.len(), x(i + 3)),
                3 => drop(l.remove(&x(i / 2), 2, i % 2 == 0)),
                4 if i % 5 == 0 => l.trim(1, l.len() - 1),
                5 => drop(h.remove(format!("f{}", i % 300).as_bytes())),
                6 => drop(s.remove(format!("m{}", i % 800).as_bytes())),
                _ => {}
            }
            let want = 48 + l.iter().map(|x| x.len() + 32).sum::<usize>();
            assert_eq!(Value::List(l.clone()).mem(), want);
        }
        let want = 48 + h.map().iter().map(|(k, v)| k.len() + v.len() + 64).sum::<usize>();
        assert_eq!(Value::Hash(h).mem(), want);
        let want = 48 + s.all().iter().map(|k| k.len() + 40).sum::<usize>();
        assert_eq!(Value::Set(s).mem(), want);
    }

    /// Places that nothing is in any more are counted, and given back.
    #[test]
    fn a_collection_does_not_keep_the_places_of_what_left() {
        let x = |i: usize| i.to_string().into_bytes();
        let (mut l, mut h, mut s, mut z) = (List::default(), Hash::new(), Set::new(), ZSet::default());
        for i in 0..50_000 {
            l.push(x(i), false);
            h.insert(x(i), x(i));
            s.insert(x(i));
            z.insert(x(i), i as f64);
        }
        let mut all = [Value::List(l), Value::Hash(h), Value::Set(s), Value::ZSet(z)];
        for v in &mut all {
            let least = match v {
                Value::List(l) => l.bytes + 32 * l.len(),
                Value::Hash(h) => h.bytes + 64 * h.m.len(),
                Value::Set(s) => s.bytes + 40 * s.m.len(),
                Value::ZSet(z) => 2 * z.bytes + 96 * z.len(),
                _ => 0,
            };
            // (what it grew to by itself is not told apart)
            assert!(!v.roomy());
            assert_eq!(v.mem(), 48 + least);
            for i in 10..50_000 {
                let gone = match v {
                    Value::List(l) => l.pop(false).is_some(),
                    Value::Hash(h) => h.remove(&x(i)),
                    Value::Set(s) => s.remove(&x(i)),
                    Value::ZSet(z) => z.remove(&x(i)),
                    _ => false,
                };
                assert!(gone);
            }
            let name = v.type_name();
            assert!(v.roomy() && v.mem() > 1 << 20, "{name}: {}", v.mem());
            v.fit();
            assert!(
                !v.roomy() && v.places().1 <= 64 && v.mem() < 2000,
                "{name}: {}",
                v.mem()
            );
            // (and for as many arguments that are all the same)
            v.reserve(100_000);
            assert!(v.roomy() && v.mem() > 1 << 20, "{name}: {}", v.mem());
            v.fit();
            assert!(v.mem() < 2000, "{name}: {}", v.mem());
        }
    }

    #[test]
    fn elements_are_removed_from_the_end_asked_for() {
        let of = |s: &str| List::from(s.bytes().map(|b| vec![b]).collect::<VecDeque<_>>());
        for (limit, last, want, n) in [
            (2, false, "bcab", 2),
            (2, true, "abcb", 2),
            (usize::MAX, false, "bcb", 3),
            (9, true, "bcb", 3),
        ] {
            let mut l = of("abacab");
            assert_eq!(l.remove(b"a", limit, last), n);
            assert_eq!(l, of(want), "{limit} {last}");
        }
    }

    #[test]
    fn memory_follows_the_members() {
        let mut z = ZSet::default();
        for i in 0..1000 {
            z.insert(format!("m{}", i % 700).into_bytes(), i as f64);
        }
        for i in 0..300 {
            z.remove(format!("m{}", i * 3).as_bytes());
        }
        let want: usize = z.iter().map(|(m, _)| 2 * m.len() + 96).sum();
        assert_eq!(Value::ZSet(z).mem(), 48 + want);
    }
}
