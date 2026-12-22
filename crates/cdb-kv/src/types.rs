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
    pub v: VecDeque<Bytes>,
    pub quick: bool,
}

impl std::ops::Deref for List {
    type Target = VecDeque<Bytes>;
    fn deref(&self) -> &VecDeque<Bytes> {
        &self.v
    }
}

impl std::ops::DerefMut for List {
    fn deref_mut(&mut self) -> &mut VecDeque<Bytes> {
        &mut self.v
    }
}

impl From<VecDeque<Bytes>> for List {
    fn from(v: VecDeque<Bytes>) -> List {
        List { v, quick: false }
    }
}

impl List {
    /// The bytes of the listpack Redis would hold this in (`lpBytes`): 7 of header and end, and per entry
    /// its encoding, the data and the length of the entry written backwards.
    pub fn lp_bytes(&self) -> usize {
        7 + self.v.iter().map(Self::lp_entry).sum::<usize>()
    }

    fn lp_entry(b: &Bytes) -> usize {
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

    /// The bytes of the listpack are past `max` (looks at no more entries than that takes).
    fn lp_over(&self, max: usize) -> bool {
        let mut n = 7;
        self.v.iter().any(|b| {
            n += Self::lp_entry(b);
            n > max
        }) || n > max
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
            (Some(4096usize << ((-l).min(5) - 1)), usize::MAX)
        }
    }
}
use limits::{get as lim, HASH_ENTRIES, HASH_VALUE, SET_ENTRIES, SET_INTSET, SET_VALUE, ZSET_ENTRIES, ZSET_VALUE};

#[derive(Clone, Debug)]
pub enum Value {
    Str(Bytes),
    List(List),
    Hash(Hash),
    Set(Set),
    ZSet(ZSet),
    Stream(Box<crate::stream::Stream>),
    /// A document of `JSON.*` (the type of the RedisJSON module).
    Json(Box<crate::json::J>),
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

    /// Memory of the value, estimated from a few of its elements all over it (the first ones say little about a
    /// list or hash that began small): kept O(1) so that each write can update it.
    pub fn mem(&self) -> usize {
        const MANY: usize = 16;
        fn sample(n: usize, size: impl Fn(usize) -> usize) -> usize {
            if n <= MANY {
                return (0..n).map(size).sum();
            }
            (0..MANY).map(|i| size(i * (n - 1) / (MANY - 1))).sum::<usize>() * n / MANY
        }
        48 + match self {
            Value::Str(b) => b.capacity(),
            Value::List(l) => sample(l.len(), |i| l[i].len() + 32),
            Value::Hash(h) => sample(h.m.len(), |i| {
                h.m.get_index(i).map_or(0, |(k, v)| k.len() + v.len() + 64)
            }),
            Value::Set(s) => sample(s.m.len(), |i| s.m.get_index(i).map_or(0, |k| k.len() + 40)),
            // (counted: each member is somewhere else in memory, and looking at a few after every write is slow)
            Value::ZSet(z) => 2 * z.bytes + 96 * z.len(),
            Value::Stream(st) => st.mem(),
            Value::Json(j) => j.mem_estimate(),
        }
    }
}

/// A hash: insertion order while it fits the compact encoding (deletes keep the order there too).
#[derive(Clone, Debug, Default)]
pub struct Hash {
    pub m: IndexMap<Bytes, Bytes>,
    pub packed: bool,
}

impl Hash {
    pub fn new() -> Hash {
        Hash {
            m: IndexMap::new(),
            packed: true,
        }
    }
    pub fn insert(&mut self, k: Bytes, v: Bytes) -> bool {
        if k.len() > lim(&HASH_VALUE) || v.len() > lim(&HASH_VALUE) {
            self.packed = false;
        }
        let new = self.m.insert(k, v).is_none();
        if self.m.len() > lim(&HASH_ENTRIES) {
            self.packed = false;
        }
        new
    }
    pub fn remove(&mut self, k: &[u8]) -> bool {
        if self.packed {
            self.m.shift_remove(k).is_some()
        } else {
            self.m.swap_remove(k).is_some()
        }
    }
}

/// A set: integers sorted while all members are integers (intset), else insertion order while small (listpack).
#[derive(Clone, Debug, Default)]
pub struct Set {
    pub m: IndexSet<Bytes>,
    pub ints: bool,
    pub packed: bool,
}

impl Set {
    pub fn new() -> Set {
        Set {
            m: IndexSet::new(),
            ints: true,
            packed: true,
        }
    }
    pub fn insert(&mut self, k: Bytes) -> bool {
        if self.m.contains(&k) {
            return false;
        }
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
        if self.packed || self.ints {
            self.m.shift_remove(k)
        } else {
            self.m.swap_remove(k)
        }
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
mod zset_tests {
    use super::*;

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
