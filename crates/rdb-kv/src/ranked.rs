//! The members of a sorted set in the order of (score, member): short sorted chunks, so that a member is found by two
//! binary searches, and the rank of one, or the member of a rank, by adding up the lengths of the chunks before it.
use crate::types::{Bytes, Score};
use std::cmp::Ordering;

type Item = (Score, Bytes);

/// A chunk holds at most this many members: a write moves half of them, and reads them from memory when the set is
/// large (256 made `ZADD` 15% slower than 64).
const MAX: usize = 64;

#[derive(Clone, Debug, Default)]
pub struct Ranked {
    /// None of them is empty.
    chunks: Vec<Vec<Item>>,
    /// The score of the last member of each chunk, side by side: a search reads these, and a chunk only for a tie.
    ends: Vec<Score>,
    /// The length of each chunk, side by side, for ranks.
    lens: Vec<u16>,
    len: usize,
}

fn cmp(a: &Item, s: Score, m: &[u8]) -> Ordering {
    a.0.cmp(&s).then_with(|| a.1.as_slice().cmp(m))
}

impl Ranked {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The chunk where (s, m) is or belongs.
    fn chunk(&self, s: Score, m: &[u8]) -> usize {
        let mut c = self.ends.partition_point(|e| *e < s);
        if self.ends.get(c) == Some(&s) {
            let ties = self.ends[c..].partition_point(|e| *e == s);
            c += self.chunks[c..c + ties].partition_point(|v| v.last().is_some_and(|x| cmp(x, s, m) == Ordering::Less));
        }
        c
    }

    /// After a change of chunk `c`, which is not empty.
    fn changed(&mut self, c: usize) {
        if let Some(x) = self.chunks[c].last() {
            self.ends[c] = x.0;
        }
        self.lens[c] = self.chunks[c].len() as u16;
    }

    pub fn insert(&mut self, s: Score, m: Bytes) {
        let mut c = self.chunk(s, &m);
        if c == self.chunks.len() {
            // (after every member: into the last chunk, or a new one, which keeps chunks filled in order full)
            if self.chunks.last().is_none_or(|x| x.len() >= MAX) {
                self.chunks.push(Vec::new());
                self.ends.push(s);
                self.lens.push(0);
            }
            c = self.chunks.len() - 1;
            self.chunks[c].push((s, m));
            self.changed(c);
            self.len += 1;
            return;
        }
        let Err(mut i) = self.chunks[c].binary_search_by(|x| cmp(x, s, &m)) else {
            return;
        };
        if self.chunks[c].len() >= MAX {
            let right = self.chunks[c].split_off(MAX / 2);
            self.chunks.insert(c + 1, right);
            self.ends.insert(c + 1, self.ends[c]);
            self.lens.insert(c + 1, 0);
            self.changed(c);
            self.changed(c + 1);
            if i > MAX / 2 {
                c += 1;
                i -= MAX / 2;
            }
        }
        self.chunks[c].insert(i, (s, m));
        self.changed(c);
        self.len += 1;
    }

    pub fn remove(&mut self, s: Score, m: &[u8]) -> bool {
        let c = self.chunk(s, m);
        let Some(Ok(i)) = self.chunks.get(c).map(|v| v.binary_search_by(|x| cmp(x, s, m))) else {
            return false;
        };
        self.chunks[c].remove(i);
        self.len -= 1;
        let n = self.chunks[c].len();
        if n == 0 {
            self.chunks.remove(c);
            self.ends.remove(c);
            self.lens.remove(c);
            return true;
        }
        self.changed(c);
        if n < MAX / 4 {
            // (with a neighbour that has room for it)
            let fits = |o: usize| self.chunks.get(o).is_some_and(|x| x.len() + n <= MAX / 2);
            let left = match c {
                c if fits(c + 1) => Some(c),
                c if c > 0 && fits(c - 1) => Some(c - 1),
                _ => None,
            };
            if let Some(l) = left {
                let mut r = self.chunks.remove(l + 1);
                self.ends.remove(l + 1);
                self.lens.remove(l + 1);
                self.chunks[l].append(&mut r);
                self.changed(l);
            }
        }
        true
    }

    fn before(&self, c: usize) -> usize {
        self.lens[..c].iter().map(|n| *n as usize).sum()
    }

    /// How many members come before (s, m).
    pub fn rank(&self, s: Score, m: &[u8]) -> usize {
        let c = self.chunk(s, m);
        let i = self
            .chunks
            .get(c)
            .map_or(0, |v| v.partition_point(|x| cmp(x, s, m) == Ordering::Less));
        self.before(c) + i
    }

    /// How many members `f` holds for: it must hold for a first part of them and for none after it.
    pub fn count_while(&self, f: impl Fn(&Score, &Bytes) -> bool) -> usize {
        let c = self.chunks.partition_point(|c| c.last().is_some_and(|x| f(&x.0, &x.1)));
        let i = self.chunks.get(c).map_or(0, |v| v.partition_point(|x| f(&x.0, &x.1)));
        self.before(c) + i
    }

    /// The chunk and the place in it of the member of rank `r`.
    fn place(&self, mut r: usize) -> (usize, usize) {
        for (c, n) in self.lens.iter().enumerate() {
            if r < *n as usize {
                return (c, r);
            }
            r -= *n as usize;
        }
        (self.chunks.len(), 0)
    }

    /// For many members by their ranks: the sums of the chunks are made once.
    pub fn places(&self) -> Places<'_> {
        let mut sum = 0;
        let ends = self.lens.iter().map(|n| {
            sum += *n as usize;
            sum
        });
        Places {
            ends: ends.collect(),
            of: self,
        }
    }

    pub fn at(&self, r: usize) -> Option<&Item> {
        let (c, i) = self.place(r);
        self.chunks.get(c)?.get(i)
    }

    /// The members of the ranks `from..to`.
    pub fn slice(&self, from: usize, to: usize) -> impl DoubleEndedIterator<Item = &Item> {
        let to = to.min(self.len);
        let from = from.min(to);
        let ((a, i), (b, j)) = (self.place(from), self.place(to));
        let end = if j > 0 { b + 1 } else { b };
        let chunks = if from == to { &[][..] } else { &self.chunks[a..end] };
        chunks.iter().enumerate().flat_map(move |(k, v)| {
            let s = if k == 0 { i } else { 0 };
            let e = if a + k == b { j } else { v.len() };
            v[s..e].iter()
        })
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Item> {
        self.chunks.iter().flatten()
    }
}

/// The members of a [`Ranked`] by rank ([`Ranked::places`]).
pub struct Places<'a> {
    /// The rank after the last member of each chunk.
    ends: Vec<usize>,
    of: &'a Ranked,
}

impl<'a> Places<'a> {
    pub fn at(&self, r: usize) -> Option<&'a Item> {
        let c = self.ends.partition_point(|e| *e <= r);
        let before = if c == 0 { 0 } else { self.ends[c - 1] };
        self.of.chunks.get(c)?.get(r - before)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdb_common::btree::BTreeSet;

    #[test]
    fn as_a_btree_set() {
        let (mut r, mut b) = (Ranked::default(), BTreeSet::new());
        let mut x = 7u64;
        let mut next = |n: u64| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 33) % n
        };
        for step in 0..60_000u64 {
            // (it grows, then shrinks to nothing)
            let add = next(10) < if step < 30_000 { 8 } else { 2 };
            let (s, m) = (Score(next(50) as f64), next(400).to_string().into_bytes());
            if add {
                b.insert((s, m.clone()));
                r.insert(s, m);
            } else {
                assert_eq!(r.remove(s, &m), b.remove(&(s, m.clone())));
                if step > 40_000 {
                    if let Some((s, m)) = b.pop_first() {
                        assert!(r.remove(s, &m));
                    }
                }
            }
            assert_eq!(r.len(), b.len());
            assert!(r
                .chunks
                .iter()
                .map(|c| c.last().map(|x| x.0))
                .eq(r.ends.iter().map(|e| Some(*e))));
            assert!(r.chunks.iter().map(Vec::len).eq(r.lens.iter().map(|n| *n as usize)));
            if step % 997 == 0 {
                let v: Vec<&Item> = b.iter().collect();
                assert_eq!(r.iter().collect::<Vec<_>>(), v);
                assert_eq!(r.iter().rev().count(), v.len());
                let (f, t) = (next(v.len() as u64 + 2) as usize, next(v.len() as u64 + 2) as usize);
                let want = v.get(f.min(v.len())..t.min(v.len())).unwrap_or(&[]);
                assert_eq!(r.slice(f, t).collect::<Vec<_>>(), want);
                let back: Vec<&Item> = r.slice(f, t).rev().collect();
                assert_eq!(back, want.iter().rev().copied().collect::<Vec<_>>());
                for (i, x) in v.iter().enumerate().step_by(37) {
                    assert_eq!((r.rank(x.0, &x.1), r.at(i)), (i, Some(*x)));
                }
                let n = b.iter().filter(|x| x.0 .0 < 20.0).count();
                assert_eq!(r.count_while(|s, _| s.0 < 20.0), n);
            }
        }
        assert!(r.chunks.iter().all(|c| !c.is_empty() && c.len() <= MAX));
    }
}
