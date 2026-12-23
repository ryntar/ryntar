//! `std::collections::BTreeMap` and `BTreeSet` for work that a shortage of memory may end at any allocation
//! ([`crate::memgov`]).
//!
//! Those of the standard library are not made for that: one that is left while it splits a node or adds a level ends the
//! process, at once or when the map is dropped. So here no node is refused: the few bytes of it are taken in a
//! [critical section](cdb_common::sync::firm). What goes into the map is made before, and may be refused as anything
//! else; and a map that consists of little but nodes looks at the memory itself, between two insertions.
//!
//! All that takes no memory is that of the standard library, by `Deref`. `clippy.toml` keeps the others out.
#![allow(clippy::disallowed_types)]
use cdb_common::sync::firm;
use serde::de::{Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{Serialize, Serializer};
use std::cell::Cell;
use std::collections::btree_map as std_map;
use std::ops::{Deref, DerefMut};

thread_local! {
    static ADDED: Cell<u32> = const { Cell::new(0) };
}

/// Before one more entry goes into a map.
#[inline]
fn one_more() {
    let n = ADDED.get().wrapping_add(1);
    ADDED.set(n);
    if n.is_multiple_of(64) {
        crate::memgov::tick("<map>");
    }
}

/// Before the nodes for `n` entries of type `T` are made at once.
fn many<T>(n: usize) {
    crate::memgov::made(n * (std::mem::size_of::<T>() + 8), "<map>");
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BTreeMap<K, V>(std::collections::BTreeMap<K, V>);

impl<K, V> BTreeMap<K, V> {
    pub const fn new() -> Self {
        BTreeMap(std::collections::BTreeMap::new())
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn into_keys(self) -> std_map::IntoKeys<K, V> {
        self.0.into_keys()
    }

    pub fn into_values(self) -> std_map::IntoValues<K, V> {
        self.0.into_values()
    }
}

impl<K: Ord, V> BTreeMap<K, V> {
    #[inline]
    pub fn insert(&mut self, k: K, v: V) -> Option<V> {
        one_more();
        firm(|| self.0.insert(k, v))
    }

    #[inline]
    pub fn entry(&mut self, k: K) -> Entry<'_, K, V> {
        match self.0.entry(k) {
            std_map::Entry::Occupied(o) => Entry::Occupied(o),
            std_map::Entry::Vacant(v) => Entry::Vacant(VacantEntry(v)),
        }
    }

    pub fn append(&mut self, other: &mut Self) {
        self.extend(std::mem::take(other));
    }

    pub fn split_off<Q: ?Sized + Ord>(&mut self, k: &Q) -> Self
    where
        K: std::borrow::Borrow<Q>,
    {
        firm(|| BTreeMap(self.0.split_off(k)))
    }
}

pub enum Entry<'a, K, V> {
    Occupied(std_map::OccupiedEntry<'a, K, V>),
    Vacant(VacantEntry<'a, K, V>),
}

pub struct VacantEntry<'a, K, V>(std_map::VacantEntry<'a, K, V>);

impl<'a, K: Ord, V> VacantEntry<'a, K, V> {
    #[inline]
    pub fn insert(self, v: V) -> &'a mut V {
        one_more();
        firm(|| self.0.insert(v))
    }

    pub fn key(&self) -> &K {
        self.0.key()
    }
}

impl<'a, K: Ord, V> Entry<'a, K, V> {
    #[inline]
    pub fn or_insert(self, v: V) -> &'a mut V {
        self.or_insert_with(|| v)
    }

    #[inline]
    pub fn or_insert_with(self, v: impl FnOnce() -> V) -> &'a mut V {
        match self {
            Entry::Occupied(o) => o.into_mut(),
            Entry::Vacant(e) => e.insert(v()),
        }
    }

    #[inline]
    pub fn or_default(self) -> &'a mut V
    where
        V: Default,
    {
        self.or_insert_with(V::default)
    }

    #[inline]
    pub fn and_modify(mut self, f: impl FnOnce(&mut V)) -> Self {
        if let Entry::Occupied(o) = &mut self {
            f(o.get_mut());
        }
        self
    }
}

impl<K, V> Deref for BTreeMap<K, V> {
    type Target = std::collections::BTreeMap<K, V>;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<K, V> DerefMut for BTreeMap<K, V> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<K, V> Default for BTreeMap<K, V> {
    fn default() -> Self {
        BTreeMap::new()
    }
}

impl<K: std::fmt::Debug, V: std::fmt::Debug> std::fmt::Debug for BTreeMap<K, V> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// (the copies of the entries may be refused, the tree of them is made after that)
impl<K: Ord + Clone, V: Clone> Clone for BTreeMap<K, V> {
    fn clone(&self) -> Self {
        self.0.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }
}

impl<K: Ord, V> FromIterator<(K, V)> for BTreeMap<K, V> {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(i: I) -> Self {
        let all: Vec<(K, V)> = i.into_iter().collect();
        many::<(K, V)>(all.len());
        firm(|| BTreeMap(all.into_iter().collect()))
    }
}

impl<K: Ord, V, const N: usize> From<[(K, V); N]> for BTreeMap<K, V> {
    fn from(a: [(K, V); N]) -> Self {
        a.into_iter().collect()
    }
}

impl<K: Ord, V> Extend<(K, V)> for BTreeMap<K, V> {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, i: I) {
        for (k, v) in i {
            self.insert(k, v);
        }
    }
}

impl<K, V> IntoIterator for BTreeMap<K, V> {
    type Item = (K, V);
    type IntoIter = std_map::IntoIter<K, V>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a, K, V> IntoIterator for &'a BTreeMap<K, V> {
    type Item = (&'a K, &'a V);
    type IntoIter = std_map::Iter<'a, K, V>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<'a, K, V> IntoIterator for &'a mut BTreeMap<K, V> {
    type Item = (&'a K, &'a mut V);
    type IntoIter = std_map::IterMut<'a, K, V>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter_mut()
    }
}

impl<K: Serialize, V: Serialize> Serialize for BTreeMap<K, V> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(s)
    }
}

impl<'de, K: Deserialize<'de> + Ord, V: Deserialize<'de>> Deserialize<'de> for BTreeMap<K, V> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Entries<K, V>(std::marker::PhantomData<(K, V)>);
        impl<'de, K: Deserialize<'de> + Ord, V: Deserialize<'de>> Visitor<'de> for Entries<K, V> {
            type Value = BTreeMap<K, V>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
                let mut m = BTreeMap::new();
                while let Some((k, v)) = a.next_entry()? {
                    m.insert(k, v);
                }
                Ok(m)
            }
        }
        d.deserialize_map(Entries(std::marker::PhantomData))
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BTreeSet<T>(std::collections::BTreeSet<T>);

impl<T> BTreeSet<T> {
    pub const fn new() -> Self {
        BTreeSet(std::collections::BTreeSet::new())
    }
}

impl<T: Ord> BTreeSet<T> {
    #[inline]
    pub fn insert(&mut self, t: T) -> bool {
        one_more();
        firm(|| self.0.insert(t))
    }
}

impl<T> Deref for BTreeSet<T> {
    type Target = std::collections::BTreeSet<T>;
    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<T> DerefMut for BTreeSet<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl<T> Default for BTreeSet<T> {
    fn default() -> Self {
        BTreeSet::new()
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for BTreeSet<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl<T: Ord + Clone> Clone for BTreeSet<T> {
    fn clone(&self) -> Self {
        self.0.iter().cloned().collect()
    }
}

impl<T: Ord> FromIterator<T> for BTreeSet<T> {
    fn from_iter<I: IntoIterator<Item = T>>(i: I) -> Self {
        let all: Vec<T> = i.into_iter().collect();
        many::<T>(all.len());
        firm(|| BTreeSet(all.into_iter().collect()))
    }
}

impl<T: Ord> Extend<T> for BTreeSet<T> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, i: I) {
        for t in i {
            self.insert(t);
        }
    }
}

impl<T> IntoIterator for BTreeSet<T> {
    type Item = T;
    type IntoIter = std::collections::btree_set::IntoIter<T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a, T> IntoIterator for &'a BTreeSet<T> {
    type Item = &'a T;
    type IntoIter = std::collections::btree_set::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

impl<T: Serialize> Serialize for BTreeSet<T> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(s)
    }
}

impl<'de, T: Deserialize<'de> + Ord> Deserialize<'de> for BTreeSet<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Items<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de> + Ord> Visitor<'de> for Items<T> {
            type Value = BTreeSet<T>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a sequence")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<Self::Value, A::Error> {
                let mut s = BTreeSet::new();
                while let Some(t) = a.next_element()? {
                    s.insert(t);
                }
                Ok(s)
            }
        }
        d.deserialize_seq(Items(std::marker::PhantomData))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn as_those_of_the_standard_library() {
        let mut m: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        for i in 0..1000u32 {
            m.entry(format!("k{}", i % 100)).or_default().push(i);
        }
        assert_eq!(m.len(), 100);
        assert_eq!(m["k7"].len(), 10);
        let text = serde_json::to_string(&m).unwrap();
        let std: std::collections::BTreeMap<String, Vec<u32>> = serde_json::from_str(&text).unwrap();
        assert_eq!(serde_json::to_string(&std).unwrap(), text);
        assert_eq!(serde_json::from_str::<BTreeMap<String, Vec<u32>>>(&text).unwrap(), m);
        let bytes = bincode::serialize(&m).unwrap();
        assert_eq!(bincode::serialize(&std).unwrap(), bytes);
        assert_eq!(bincode::deserialize::<BTreeMap<String, Vec<u32>>>(&bytes).unwrap(), m);
        let mut copy = m.clone();
        let mut more: BTreeMap<_, _> = [("a".to_string(), vec![]), ("k1".to_string(), vec![5])].into();
        copy.append(&mut more);
        assert!(more.is_empty());
        assert_eq!((copy.len(), copy["k1"].len()), (101, 1));
        let s: BTreeSet<u32> = (0..100).rev().chain(0..50).collect();
        assert_eq!(s.iter().copied().collect::<Vec<_>>(), (0..100).collect::<Vec<_>>());
        assert_eq!(
            serde_json::from_str::<BTreeSet<u32>>(&serde_json::to_string(&s).unwrap()).unwrap(),
            s
        );
    }
}
