//! Reduce of the shards' candidates (plan task 4.4).
//!
//! Every shard returns its candidates sorted (`search::trim`), so the page is a k-way merge of the lists: the
//! first `limit` candidates in the merged order, read from the heads of the lists (by a scan of a few, by a heap of
//! many), instead of concatenating everything and sorting it. The order is `search::cand_cmp` (keys, then shard, then doc), under which no two
//! candidates of a request are equal, so the merge gives exactly what the full sort gives. A list that is not
//! sorted (a shard result whose order a rescore changed) makes the reduce fall back to that sort.
//!
//! Paging: `search_after` reaches the shards as the start of every segment's ranking (`VxCursor::seek` in the
//! index-order walk, `topk.rs`); a scroll page continues after its last hit the same way (the cursor's keys,
//! shard and doc), so a page costs a seek and `k` rows per segment rather than a new ranking of the shard; a
//! `_doc` scroll is a window scan from the cursor's row (`window.rs`).

use super::super::search::{cand_cmp, Cand, SortSpec, SK};
use std::cmp::Ordering;

/// More lists than this are merged by a heap of their heads.
const SCANNED: usize = 16;

/// The head of a list; the greatest is the first in the merged order.
struct Head<'a> {
    c: Cand,
    of: std::vec::IntoIter<Cand>,
    specs: &'a [SortSpec],
}
impl PartialEq for Head<'_> {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for Head<'_> {}
impl PartialOrd for Head<'_> {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Head<'_> {
    fn cmp(&self, o: &Self) -> Ordering {
        #[cfg(test)]
        tests::COMPARED.set(tests::COMPARED.get() + 1);
        cand_cmp(self.specs, &o.c, &self.c)
    }
}

/// [`merge`] of many lists.
fn merge_many(lists: Vec<Vec<Cand>>, specs: &[SortSpec], limit: usize) -> Vec<Cand> {
    let total: usize = lists.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(limit.min(total));
    let heads = lists.into_iter().filter_map(|l| {
        let mut of = l.into_iter();
        Some(Head {
            c: of.next()?,
            of,
            specs,
        })
    });
    let mut heads: std::collections::BinaryHeap<Head> = heads.collect();
    while out.len() < limit {
        crate::util::paced(1);
        let Some(mut h) = heads.peek_mut() else { break };
        out.push(match h.of.next() {
            Some(next) => std::mem::replace(&mut h.c, next),
            None => std::collections::binary_heap::PeekMut::pop(h).c,
        });
    }
    out
}

/// The first `limit` candidates of the sorted lists `lists` in `cand_cmp` order.
pub(crate) fn merge(lists: Vec<Vec<Cand>>, specs: &[SortSpec], limit: usize) -> Vec<Cand> {
    // (a NaN score equals every score: the order is then the one the full sort happens to give)
    let nan = lists
        .iter()
        .flatten()
        .any(|c| c.keys.iter().any(|k| matches!(k, SK::Score(s) if s.is_nan())));
    let sorted = !nan
        && lists
            .iter()
            .all(|l| l.windows(2).all(|w| cand_cmp(specs, &w[0], &w[1]) != Ordering::Greater));
    if !sorted || lists.len() == 1 {
        let mut all: Vec<Cand> = lists.into_iter().flatten().collect();
        if !sorted {
            all.sort_by(|a, b| cand_cmp(specs, a, b));
        }
        all.truncate(limit);
        return all;
    }
    if lists.len() > SCANNED {
        return merge_many(lists, specs, limit);
    }
    let total: usize = lists.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(limit.min(total));
    let mut qs: Vec<std::collections::VecDeque<Cand>> = lists.into_iter().map(Into::into).collect();
    while out.len() < limit {
        let mut best: Option<usize> = None;
        for i in 0..qs.len() {
            let Some(c) = qs[i].front() else { continue };
            if best.is_none_or(|b| qs[b].front().is_some_and(|cb| cand_cmp(specs, c, cb) == Ordering::Less)) {
                best = Some(i);
            }
        }
        let Some(b) = best else { break };
        if let Some(c) = qs[b].pop_front() {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cand(key: i64, shard: usize, doc: i64) -> Cand {
        Cand {
            keys: vec![SK::I(key)],
            shard_idx: shard,
            seg: 0,
            row: doc as u32,
            score: f32::NAN,
            doc,
        }
    }

    std::thread_local! {
        pub(super) static COMPARED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    fn by_x() -> Vec<SortSpec> {
        vec![SortSpec {
            field: crate::search::SortField::Field("x".into()),
            desc: false,
            missing_first: false,
            missing_value: None,
            mode: None,
            unmapped: None,
            format: None,
            numeric: None,
        }]
    }

    /// A page over very many shards costs a few comparisons per hit, not one per shard.
    #[test]
    fn many_lists_are_merged_by_a_heap() {
        let lists: Vec<Vec<Cand>> = (0..2000)
            .map(|s| (0..10).map(|d| cand((d * 7 + s % 13) as i64, s, d as i64)).collect())
            .collect();
        COMPARED.set(0);
        assert_eq!(merge(lists, &by_x(), 10_000).len(), 10_000);
        let n = COMPARED.get();
        assert!(n > 0 && n < 400_000, "{n}");
    }

    #[test]
    fn merge_equals_sort() {
        let specs = by_x();
        let mut seed = 7u64;
        for round in 0..200 {
            let shards = if round % 8 == 7 { 17 + round % 40 } else { 1 + round % 5 };
            let mut lists: Vec<Vec<Cand>> = Vec::new();
            for s in 0..shards {
                let n = (round * 7 + s * 3) % 13;
                let mut l: Vec<Cand> = (0..n)
                    .map(|d| {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        cand((seed % 6) as i64, s, d as i64)
                    })
                    .collect();
                l.sort_by(|a, b| cand_cmp(&specs, a, b));
                lists.push(l);
            }
            let limit = round % 17;
            let mut all: Vec<Cand> = lists.iter().flatten().cloned().collect();
            all.sort_by(|a, b| cand_cmp(&specs, a, b));
            all.truncate(limit);
            let got = merge(lists, &specs, limit);
            let key = |c: &Cand| (c.shard_idx, c.doc);
            assert_eq!(
                got.iter().map(key).collect::<Vec<_>>(),
                all.iter().map(key).collect::<Vec<_>>()
            );
        }
    }
}
