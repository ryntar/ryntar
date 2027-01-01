//! Reduce of the shards' candidates (plan task 4.4).
//!
//! Every shard returns its candidates sorted (`search::trim`), so the page is a k-way merge of the lists: the
//! first `limit` candidates in the merged order, read with a heap of one head per list, instead of concatenating
//! everything and sorting it. The order is `search::cand_cmp` (keys, then shard, then doc), under which no two
//! candidates of a request are equal, so the merge gives exactly what the full sort gives. A list that is not
//! sorted (a shard result whose order a rescore changed) makes the reduce fall back to that sort.
//!
//! Paging: `search_after` reaches the shards as the start of every segment's ranking (`VxCursor::seek` in the
//! index-order walk, `topk.rs`); a scroll page continues after its last hit the same way (the cursor's keys,
//! shard and doc), so a page costs a seek and `k` rows per segment rather than a new ranking of the shard; a
//! `_doc` scroll is a window scan from the cursor's row (`window.rs`).

use super::super::search::{cand_cmp, Cand, SortSpec, SK};
use std::cmp::Ordering;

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
    let total: usize = lists.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(limit.min(total));
    let mut qs: Vec<std::collections::VecDeque<Cand>> = lists.into_iter().map(Into::into).collect();
    // few shards: the best head is found by a scan (a heap pays off only with many lists)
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

    #[test]
    fn merge_equals_sort() {
        let specs = vec![SortSpec {
            field: crate::search::SortField::Field("x".into()),
            desc: false,
            missing_first: false,
            missing_value: None,
            mode: None,
            unmapped: None,
            format: None,
            numeric: None,
        }];
        let mut seed = 7u64;
        for round in 0..200 {
            let shards = 1 + round % 5;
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
