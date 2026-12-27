//! The members of a sorted set in the order of (score, member): short sorted chunks, so that a member is found by two
//! binary searches, and the rank of one, or the member of a rank, by adding up the lengths of the chunks before it. Some
//! hundred chunks make a block, and a large set has many blocks: what is added up, and what moves when a chunk is split,
//! stays short however large the set is.
use crate::types::{Bytes, Score};
use std::cmp::Ordering;

type Item = (Score, Bytes);

/// A chunk holds at most this many members: a write moves half of them, and reads them from memory when the set is
/// large (256 made `ZADD` 15% slower than 64).
const MAX: usize = 64;

/// The chunks of a block: at most this many. (Sets of up to some 20,000 members have a single one.)
const BLOCK: usize = 512;

#[derive(Clone, Debug, Default)]
struct Block {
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

impl Block {
    fn last(&self) -> Option<&Item> {
        self.chunks.last().and_then(|c| c.last())
    }

    /// The second half of a block that is too long.
    fn split_off(&mut self) -> Block {
        let at = self.chunks.len() / 2;
        let (chunks, ends, lens) = (
            self.chunks.split_off(at),
            self.ends.split_off(at),
            self.lens.split_off(at),
        );
        let len = lens.iter().map(|n| *n as usize).sum();
        self.len -= len;
        Block {
            chunks,
            ends,
            lens,
            len,
        }
    }

    fn append(&mut self, mut o: Block) {
        self.chunks.append(&mut o.chunks);
        self.ends.append(&mut o.ends);
        self.lens.append(&mut o.lens);
        self.len += o.len;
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

    fn insert(&mut self, s: Score, m: Bytes) {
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

    fn remove(&mut self, s: Score, m: &[u8]) -> bool {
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
    fn rank(&self, s: Score, m: &[u8]) -> usize {
        let c = self.chunk(s, m);
        let i = self
            .chunks
            .get(c)
            .map_or(0, |v| v.partition_point(|x| cmp(x, s, m) == Ordering::Less));
        self.before(c) + i
    }

    /// How many members `f` holds for: it must hold for a first part of them and for none after it.
    fn count_while(&self, f: impl Fn(&Score, &Bytes) -> bool) -> usize {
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
}

#[derive(Clone, Debug, Default)]
pub struct Ranked {
    /// None of them is empty.
    blocks: Vec<Block>,
    /// The score of the last member and the number of members of each block, side by side.
    ends: Vec<Score>,
    lens: Vec<usize>,
    len: usize,
}

impl Ranked {
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The block where (s, m) is or belongs.
    fn block(&self, s: Score, m: &[u8]) -> usize {
        let mut b = self.ends.partition_point(|e| *e < s);
        if self.ends.get(b) == Some(&s) {
            let ties = self.ends[b..].partition_point(|e| *e == s);
            b += self.blocks[b..b + ties].partition_point(|v| v.last().is_some_and(|x| cmp(x, s, m) == Ordering::Less));
        }
        b
    }

    /// After a change of block `b`, which is not empty.
    fn changed(&mut self, b: usize) {
        if let Some(x) = self.blocks[b].last() {
            self.ends[b] = x.0;
        }
        self.lens[b] = self.blocks[b].len;
    }

    fn drop_block(&mut self, b: usize) -> Block {
        self.ends.remove(b);
        self.lens.remove(b);
        self.blocks.remove(b)
    }

    pub fn insert(&mut self, s: Score, m: Bytes) {
        if self.blocks.is_empty() {
            self.blocks.push(Block::default());
            self.ends.push(s);
            self.lens.push(0);
        }
        // (after every member: into the last one)
        let b = self.block(s, &m).min(self.blocks.len() - 1);
        self.blocks[b].insert(s, m);
        self.len += self.blocks[b].len - self.lens[b];
        if self.blocks[b].chunks.len() > BLOCK {
            let right = self.blocks[b].split_off();
            self.blocks.insert(b + 1, right);
            self.ends.insert(b + 1, s);
            self.lens.insert(b + 1, 0);
            self.changed(b + 1);
        }
        self.changed(b);
    }

    pub fn remove(&mut self, s: Score, m: &[u8]) -> bool {
        let b = self.block(s, m);
        if !self.blocks.get_mut(b).is_some_and(|x| x.remove(s, m)) {
            return false;
        }
        self.len -= 1;
        if self.blocks[b].len == 0 {
            self.drop_block(b);
            return true;
        }
        self.changed(b);
        let n = self.blocks[b].chunks.len();
        if n < BLOCK / 8 && self.blocks.len() > 1 {
            // (with a neighbour that has room for it)
            let fits = |o: usize| self.blocks.get(o).is_some_and(|x| x.chunks.len() + n <= BLOCK / 2);
            let left = match b {
                b if fits(b + 1) => Some(b),
                b if b > 0 && fits(b - 1) => Some(b - 1),
                _ => None,
            };
            if let Some(l) = left {
                let right = self.drop_block(l + 1);
                self.blocks[l].append(right);
                self.changed(l);
            }
        }
        true
    }

    fn before(&self, b: usize) -> usize {
        self.lens[..b].iter().sum()
    }

    /// How many members come before (s, m).
    pub fn rank(&self, s: Score, m: &[u8]) -> usize {
        let b = self.block(s, m);
        self.before(b) + self.blocks.get(b).map_or(0, |x| x.rank(s, m))
    }

    /// How many members `f` holds for: it must hold for a first part of them and for none after it.
    pub fn count_while(&self, f: impl Fn(&Score, &Bytes) -> bool) -> usize {
        let b = self.blocks.partition_point(|b| b.last().is_some_and(|x| f(&x.0, &x.1)));
        self.before(b) + self.blocks.get(b).map_or(0, |x| x.count_while(f))
    }

    /// The block of the member of rank `r`, the chunk in it and the place in that.
    fn place(&self, mut r: usize) -> (usize, usize, usize) {
        for (b, n) in self.lens.iter().enumerate() {
            if r < *n {
                let (c, i) = self.blocks[b].place(r);
                return (b, c, i);
            }
            r -= n;
        }
        (self.blocks.len(), 0, 0)
    }

    /// For many members by their ranks: the sums of the chunks are made once.
    pub fn places(&self) -> Places<'_> {
        let mut sum = 0;
        let chunks: Vec<&[Item]> = self.blocks.iter().flat_map(|b| &b.chunks).map(|c| &c[..]).collect();
        let ends = chunks.iter().map(|c| {
            sum += c.len();
            sum
        });
        Places {
            ends: ends.collect(),
            chunks,
        }
    }

    pub fn at(&self, r: usize) -> Option<&Item> {
        let (b, c, i) = self.place(r);
        self.blocks.get(b)?.chunks.get(c)?.get(i)
    }

    /// The members of the ranks `from..to`.
    pub fn slice(&self, from: usize, to: usize) -> impl DoubleEndedIterator<Item = &Item> {
        let to = to.min(self.len);
        let from = from.min(to);
        // (the last one is in it: there is no place after it to look for)
        let (first, last) = match from == to {
            true => ((0, 0, 0), (0, 0, 0)),
            false => (self.place(from), self.place(to - 1)),
        };
        let blocks = match from == to {
            true => &[][..],
            false => &self.blocks[first.0..=last.0],
        };
        blocks.iter().enumerate().flat_map(move |(k, x)| {
            let b = first.0 + k;
            let from = if k == 0 { first.1 } else { 0 };
            let to = if b == last.0 { last.1 } else { x.chunks.len() - 1 };
            x.chunks[from..=to].iter().enumerate().flat_map(move |(k, v)| {
                let at = (b, from + k);
                let s = if at == (first.0, first.1) { first.2 } else { 0 };
                let e = if at == (last.0, last.1) { last.2 + 1 } else { v.len() };
                v[s..e].iter()
            })
        })
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Item> {
        self.blocks.iter().flat_map(|b| &b.chunks).flatten()
    }
}

/// The members of a [`Ranked`] by rank ([`Ranked::places`]).
pub struct Places<'a> {
    /// The rank after the last member of each chunk.
    ends: Vec<usize>,
    chunks: Vec<&'a [Item]>,
}

impl<'a> Places<'a> {
    pub fn at(&self, r: usize) -> Option<&'a Item> {
        let c = self.ends.partition_point(|e| *e <= r);
        let before = if c == 0 { 0 } else { self.ends[c - 1] };
        self.chunks.get(c)?.get(r - before)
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
            if step % 97 == 0 {
                sound(&r);
            }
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
        assert!(r
            .blocks
            .iter()
            .flat_map(|b| &b.chunks)
            .all(|c| !c.is_empty() && c.len() <= MAX));
    }

    /// What is written down of the chunks and the blocks is so.
    fn sound(r: &Ranked) {
        let ends = r.blocks.iter().map(|b| b.last().map(|x| x.0));
        assert!(ends.eq(r.ends.iter().map(|e| Some(*e))));
        assert!(r.blocks.iter().map(|b| b.len).eq(r.lens.iter().copied()));
        for b in &r.blocks {
            let ends = b.chunks.iter().map(|c| c.last().map(|x| x.0));
            assert!(ends.eq(b.ends.iter().map(|e| Some(*e))));
            assert!(b.chunks.iter().map(Vec::len).eq(b.lens.iter().map(|n| *n as usize)));
            assert_eq!(b.len, b.chunks.iter().map(Vec::len).sum::<usize>());
            assert!(!b.chunks.is_empty() && b.chunks.len() <= BLOCK);
        }
    }

    /// A large set has several blocks, and shrinks to one again.
    #[test]
    fn large_ones_have_blocks() {
        const N: usize = 200_000;
        let item = |i: usize| (Score((i / 3) as f64), format!("{i:07}").into_bytes());
        let mut r = Ranked::default();
        // (in an order that comes to every place)
        for i in (0..N).map(|i| i * 7919 % N) {
            let (s, m) = item(i);
            r.insert(s, m.clone());
            r.insert(s, m);
        }
        sound(&r);
        assert!(r.blocks.len() > 4 && r.len() == N);
        let all = r.places();
        for i in (0..N).step_by(311) {
            let x = item(i);
            assert_eq!((r.rank(x.0, &x.1), r.at(i), all.at(i)), (i, Some(&x), Some(&x)));
        }
        assert!(r.at(N).is_none() && all.at(N).is_none());
        for (f, t) in [(0, 10), (0, N), (N - 5, N + 5), (9_000, 150_000), (77, 77), (N, N)] {
            assert!(r.slice(f, t).cloned().eq((f..t.min(N)).map(item)), "{f}..{t}");
            assert!(r.slice(f, t).rev().cloned().eq((f..t.min(N)).rev().map(item)));
        }
        assert_eq!(r.count_while(|s, _| s.0 < 30_000.0), 90_000);
        for i in (0..N).map(|i| i * 7919 % N).filter(|i| i % 100 != 0) {
            let (s, m) = item(i);
            assert!(r.remove(s, &m) && !r.remove(s, &m));
        }
        sound(&r);
        assert!(r.blocks.len() < 3 && r.len() == N / 100);
        assert!(r.iter().cloned().eq((0..N).step_by(100).map(item)));
    }

    /// Adding and removing in many blocks, at any place, at the ends and with few scores: as a sorted set has it.
    #[test]
    fn many_blocks_agree_with_a_sorted_set() {
        for mode in 0..3u64 {
            let (mut r, mut b) = (Ranked::default(), BTreeSet::new());
            let mut x = 11 + mode;
            let mut next = |n: u64| {
                x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                (x >> 33) % n
            };
            const STEPS: u64 = 60_000;
            for step in 0..STEPS {
                let add = next(10) < if step < STEPS / 2 { 8 } else { 1 };
                let score = match mode {
                    0 => next(3) as f64,
                    1 => next(1_000_000) as f64,
                    _ => step as f64,
                };
                let (s, m) = (Score(score), next(200_000).to_string().into_bytes());
                if add {
                    b.insert((s, m.clone()));
                    r.insert(s, m);
                } else {
                    // (one that is there: at a random place, or the first or the last)
                    let there = match next(4) {
                        0 => b.first().cloned(),
                        1 => b.last().cloned(),
                        _ => b.range((s, m.clone())..).next().cloned(),
                    };
                    match there {
                        Some((s, m)) => {
                            b.remove(&(s, m.clone()));
                            assert!(r.remove(s, &m));
                        }
                        None => assert_eq!(r.remove(s, &m), b.remove(&(s, m))),
                    }
                }
                assert_eq!(r.len(), b.len());
                if step % 3000 != 0 {
                    continue;
                }
                sound(&r);
                let v: Vec<&Item> = b.iter().collect();
                assert!(r.iter().eq(v.iter().copied()));
                assert!(r.iter().rev().eq(v.iter().rev().copied()));
                let places = r.places();
                for _ in 0..50 {
                    let i = next(v.len() as u64 + 3) as usize;
                    assert_eq!(r.at(i), v.get(i).copied());
                    assert_eq!(places.at(i), v.get(i).copied());
                    if let Some(e) = v.get(i) {
                        assert_eq!(r.rank(e.0, &e.1), i);
                    }
                    let j = next(v.len() as u64 + 3) as usize;
                    let (from, to) = (i.min(v.len()), j.min(v.len()));
                    let part = if from <= to { &v[from..to] } else { &[][..] };
                    assert!(r.slice(i, j).eq(part.iter().copied()));
                    assert!(r.slice(i, j).rev().eq(part.iter().rev().copied()));
                    let s = Score(next(1_000_000) as f64);
                    assert_eq!(r.count_while(|x, _| *x < s), v.partition_point(|e| e.0 < s));
                }
            }
        }
    }
}
