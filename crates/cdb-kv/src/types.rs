//! The values a key holds. Small hashes and sets keep the order Redis gives them in its compact encodings
//! (insertion order, integers sorted), so that replies match byte for byte where Redis's order is fixed.
use crate::num::parse_i64;
use indexmap::{IndexMap, IndexSet};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

pub type Bytes = Vec<u8>;

/// Limits of the compact encodings of Redis 7.2+ (their default settings).
pub const LISTPACK_ENTRIES: usize = 128;
pub const LISTPACK_VALUE: usize = 64;
pub const INTSET_ENTRIES: usize = 512;

#[derive(Clone, Debug)]
pub enum Value {
    Str(Bytes),
    List(VecDeque<Bytes>),
    Hash(Hash),
    Set(Set),
    ZSet(ZSet),
    Stream(Box<crate::stream::Stream>),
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
        }
    }

    /// An aggregate with nothing in it: Redis removes the key.
    pub fn is_empty_aggregate(&self) -> bool {
        match self {
            Value::Str(_) | Value::Stream(_) => false,
            Value::List(l) => l.is_empty(),
            Value::Hash(h) => h.m.is_empty(),
            Value::Set(s) => s.m.is_empty(),
            Value::ZSet(z) => z.len() == 0,
        }
    }

    /// Memory of the value, estimated from a few of its elements: kept O(1) so that each write can update it.
    pub fn mem(&self) -> usize {
        fn sample<'a, I: Iterator<Item = usize>>(n: usize, it: I) -> usize {
            if n == 0 {
                return 0;
            }
            let (mut s, mut k) = (0, 0);
            for x in it.take(8) {
                s += x;
                k += 1;
            }
            if k == 0 {
                0
            } else {
                s / k * n
            }
        }
        48 + match self {
            Value::Str(b) => b.capacity(),
            Value::List(l) => sample(l.len(), l.iter().map(|x| x.len() + 32)),
            Value::Hash(h) => sample(h.m.len(), h.m.iter().map(|(k, v)| k.len() + v.len() + 64)),
            Value::Set(s) => sample(s.m.len(), s.m.iter().map(|k| k.len() + 40)),
            Value::ZSet(z) => sample(z.len(), z.by_member.iter().map(|(k, _)| 2 * k.len() + 96)),
            Value::Stream(st) => st.mem(),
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
        Hash { m: IndexMap::new(), packed: true }
    }
    pub fn insert(&mut self, k: Bytes, v: Bytes) -> bool {
        if k.len() > LISTPACK_VALUE || v.len() > LISTPACK_VALUE {
            self.packed = false;
        }
        let new = self.m.insert(k, v).is_none();
        if self.m.len() > LISTPACK_ENTRIES {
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
        Set { m: IndexSet::new(), ints: true, packed: true }
    }
    pub fn insert(&mut self, k: Bytes) -> bool {
        if self.m.contains(&k) {
            return false;
        }
        if self.ints && parse_i64(&k).is_none() {
            // an intset turns into a listpack in its sorted order, or into a hash table
            self.ints = false;
            if self.m.len() < LISTPACK_ENTRIES && k.len() <= LISTPACK_VALUE {
                let mut v: Vec<Bytes> = self.m.drain(..).collect();
                v.sort_by_key(|x| parse_i64(x).unwrap_or(0));
                self.m = v.into_iter().collect();
            } else {
                self.packed = false;
            }
        }
        if !self.ints && k.len() > LISTPACK_VALUE {
            self.packed = false;
        }
        self.m.insert(k);
        if self.ints && self.m.len() > INTSET_ENTRIES {
            self.ints = false;
            self.packed = false;
        }
        if !self.ints && self.m.len() > LISTPACK_ENTRIES {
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
    pub by_member: HashMap<Bytes, f64>,
    pub by_score: BTreeSet<(Score, Bytes)>,
}

impl ZSet {
    pub fn len(&self) -> usize {
        self.by_member.len()
    }
    pub fn score(&self, m: &[u8]) -> Option<f64> {
        self.by_member.get(m).copied()
    }
    /// Sets the score of `m`; true when `m` is new.
    pub fn insert(&mut self, m: Bytes, s: f64) -> bool {
        match self.by_member.insert(m.clone(), s) {
            Some(old) => {
                self.by_score.remove(&(Score(old), m.clone()));
                self.by_score.insert((Score(s), m));
                false
            }
            None => {
                self.by_score.insert((Score(s), m));
                true
            }
        }
    }
    pub fn remove(&mut self, m: &[u8]) -> bool {
        match self.by_member.remove(m) {
            Some(s) => {
                self.by_score.remove(&(Score(s), m.to_vec()));
                true
            }
            None => false,
        }
    }
    /// The rank of `m` from the lowest score.
    pub fn rank(&self, m: &[u8]) -> Option<usize> {
        let s = self.score(m)?;
        Some(self.by_score.range(..(Score(s), m.to_vec())).count())
    }
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&Bytes, f64)> {
        self.by_score.iter().map(|(s, m)| (m, s.0))
    }
}

/// An ordered map that also serves `BTreeMap` users (streams) — re-exported for them.
pub type Ordered<K, V> = BTreeMap<K, V>;
