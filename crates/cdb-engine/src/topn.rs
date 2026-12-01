//! Top-N over a numeric column or expression within a single segment.
//!
//! * blocks are visited from "best" to "worst" by min/max; once N candidates are collected, a block whose
//!   bound is strictly worse than the current N-th value is skipped without reading;
//! * when few rows are selected, values are taken by point access without decompressing the block;
//! * order among equal values is by document key. Within a segment this is the dictionary code order
//!   (the dictionary is sorted), and codes are read only for rows involved in ties.
use crate::expr::CompiledExpr;
use crate::scan::SegmentView;
use crate::segbuild::{f64_key, i64_key};
use cdb_common::stage::{self, Stage};
use cdb_common::{Error, Result};
use cdb_format::segment::ColumnMeta;
use cdb_format::ColType;
use roaring::RoaringBitmap;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Debug, PartialEq)]
pub enum SortBy {
    Col(u32),
    Expr(crate::expr::Expr),
}

#[derive(Clone, Debug, PartialEq)]
pub struct SortSpec {
    pub by: SortBy,
    pub desc: bool,
    pub nulls_first: bool,
}

pub const NO_CODE: u32 = u32::MAX;

/// Result candidate: `ord` — "greater = better" key (inverted for asc).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cand {
    pub null: bool,
    pub ord: u64,
    pub row: u32,
    /// Document key code in the segment dictionary or `NO_CODE` if not needed.
    pub code: u32,
}

/// Heap of the k best + a list of rows equal to the current threshold that did not make it into the heap.
pub struct TopK {
    k: usize,
    heap: BinaryHeap<Reverse<(u64, u32)>>,
    ties: Vec<u32>,
}

impl TopK {
    pub fn new(k: usize) -> Self {
        TopK {
            k,
            heap: BinaryHeap::with_capacity(k + 1),
            ties: Vec::new(),
        }
    }
    /// Current k-th value (threshold), if k candidates have been collected.
    #[inline]
    pub fn threshold(&self) -> Option<u64> {
        if self.heap.len() >= self.k {
            self.heap.peek().map(|r| r.0 .0)
        } else {
            None
        }
    }
    #[inline]
    pub fn offer(&mut self, ord: u64, row: u32) {
        if self.k == 0 {
            return;
        }
        if self.heap.len() < self.k {
            self.heap.push(Reverse((ord, row)));
            return;
        }
        let worst = self.heap.peek().map_or(0, |r| r.0 .0);
        if ord > worst {
            let evicted = self.heap.pop();
            self.heap.push(Reverse((ord, row)));
            let new_worst = self.heap.peek().map_or(0, |r| r.0 .0);
            if new_worst > worst {
                self.ties.clear(); // threshold grew: the former "equal to threshold" rows became strictly worse
            } else if let Some(Reverse((_, r))) = evicted {
                self.ties.push(r);
            }
        } else if ord == worst {
            self.ties.push(row);
        }
    }
    pub fn merge_from(&mut self, other: TopK) {
        let thr = other.threshold();
        for Reverse((ord, row)) in other.heap {
            self.offer(ord, row);
        }
        if let Some(t) = thr {
            for row in other.ties {
                self.offer(t, row);
            }
        }
    }
    /// (candidates by descending ord, "tie" rows at the threshold, threshold).
    pub fn finish(self) -> (Vec<(u64, u32)>, Vec<u32>, Option<u64>) {
        let thr = self.threshold();
        let mut v: Vec<(u64, u32)> = self.heap.into_iter().map(|r| r.0).collect();
        v.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        (v, if thr.is_some() { self.ties } else { Vec::new() }, thr)
    }
}

#[inline]
fn ord_of(key: u64, desc: bool) -> u64 {
    if desc {
        key
    } else {
        !key
    }
}

struct DocKey<'a> {
    view: &'a SegmentView,
    meta: Option<std::sync::Arc<ColumnMeta>>,
}
impl DocKey<'_> {
    fn code(&self, row: u32) -> Result<u32> {
        let Some(meta) = &self.meta else { return Ok(row) };
        let br = self.view.reader.block_rows();
        let blk = self.view.reader.block(meta, row as usize / br)?;
        Ok(blk.get_i64(row as usize % br)?.map_or(NO_CODE - 1, |c| c as u32))
    }
}

/// Top-k of a segment among rows `sel`. `shared` — the threshold shared by the query (ord of the k-th candidate):
/// lets blocks be pruned based on results of other segments and threads.
pub fn segment_topn(
    view: &SegmentView,
    sel: &RoaringBitmap,
    sort: &SortSpec,
    k: usize,
    doc_key: u32,
    shared: &AtomicU64,
) -> Result<Vec<Cand>> {
    if k == 0 || sel.is_empty() {
        return Ok(Vec::new());
    }
    let dk = DocKey {
        view,
        meta: view.reader.column(doc_key)?,
    };
    let nblocks = view.reader.num_blocks();
    let br = view.reader.block_rows() as u32;
    let block_range = |b: usize| (b as u32 * br)..(b as u32 * br + view.reader.rows_in_block(b) as u32);

    let mut null_rows: Vec<u32> = Vec::new();

    let top: TopK = match &sort.by {
        SortBy::Col(col) => {
            let meta = view.reader.column(*col)?;
            let Some(meta) = meta else {
                // the column is absent from the segment: all values are null
                return finish(view, &dk, TopK::new(k), sel.iter().collect(), sort, k);
            };
            if meta.ty == ColType::Keyword {
                return Err(Error::Unsupported(
                    "sorting by a keyword column is not supported; sort by a numeric column".into(),
                ));
            }
            let is_f64 = meta.ty == ColType::F64;
            // blocks with candidates and their best possible bound
            // Sparse selection: rows are written out once in a single pass over the bitmap and split by block,
            // instead of a separate Roaring iterator and range cardinality count per block.
            let sparse = sel.len() * 16 <= view.num_rows() as u64;
            let rows_all: Vec<u32> = if sparse { sel.iter().collect() } else { Vec::new() };
            let mut per_block: Vec<(usize, u64, usize)> = Vec::new(); // (block, selected count, start in rows_all)
            if sparse {
                let mut i = 0usize;
                while i < rows_all.len() {
                    let b = (rows_all[i] / br) as usize;
                    let end_row = (b as u32 + 1).saturating_mul(br);
                    let mut j = i + 1;
                    while j < rows_all.len() && rows_all[j] < end_row {
                        j += 1;
                    }
                    per_block.push((b, (j - i) as u64, i));
                    i = j;
                }
            } else {
                for b in 0..nblocks {
                    let cnt = sel.range_cardinality(block_range(b));
                    if cnt > 0 {
                        per_block.push((b, cnt, usize::MAX));
                    }
                }
            }
            let mut blocks: Vec<(usize, u64, u64, usize)> = Vec::new(); // (block, selected, best ord bound, row start)
            for (b, cnt, start) in per_block {
                let bm = &meta.blocks[b];
                // NaN is the greatest value when sorting, and is not included in block min/max
                let nan_key = f64_key(f64::NAN);
                let bound = if bm.has_nan && sort.desc {
                    nan_key
                } else if !bm.has_minmax {
                    if bm.has_nan {
                        !nan_key
                    } else {
                        0
                    }
                } else {
                    let (mn, mx) = if is_f64 {
                        (f64_key(f64::from_bits(bm.min)), f64_key(f64::from_bits(bm.max)))
                    } else {
                        (i64_key(bm.min as i64), i64_key(bm.max as i64))
                    };
                    if sort.desc {
                        mx
                    } else {
                        !mn
                    }
                };
                blocks.push((b, cnt, bound, start));
            }
            blocks.sort_unstable_by(|a, b| b.2.cmp(&a.2).then(a.0.cmp(&b.0)));
            let chunk = (blocks.len() / (rayon::current_num_threads() * 2).max(1)).clamp(1, 16);
            // the best block is processed first and alone: it sets the threshold by which the other
            // blocks are pruned entirely or almost entirely
            let (head, tail) = blocks.split_at(blocks.len().min(1));
            let process = |part: &[(usize, u64, u64, usize)]| -> Result<(TopK, Vec<u32>)> {
                let mut tk = TopK::new(k);
                let mut nulls = Vec::new();
                let (mut fv, mut iv) = (Vec::new(), Vec::new());
                let mut idx: Vec<u32> = Vec::new();
                for &(b, cnt, bound, start) in part {
                    let bm = &meta.blocks[b];
                    let r = block_range(b);
                    let rows = r.len() as u64;
                    let has_nulls = bm.null_count > 0;
                    // pruning: the block bound is strictly worse than the k-th candidate (own or foreign)
                    let thr = tk.threshold().unwrap_or(0).max(shared.load(Ordering::Relaxed));
                    let valueless = !bm.has_minmax && !bm.has_nan; // the block has only nulls
                    let prunable = !valueless && bound < thr;
                    if (prunable || valueless) && !has_nulls {
                        cdb_common::metrics::METRICS.blocks_pruned_total.inc();
                        continue;
                    }
                    let blk = view.reader.block(&meta, b)?;
                    if prunable || valueless {
                        // block values are not needed, but null rows may be needed
                        if let Some(v) = blk.validity() {
                            nulls.extend(sel.range(r.clone()).filter(|row| !v.get((row - r.start) as usize)));
                        }
                        continue;
                    }
                    if cnt * 16 <= rows {
                        // few rows selected: point access without decompression; values worse than the current threshold
                        // are discarded with a single comparison, without reaching the heap
                        let mut local_thr = tk.threshold().map_or(0, |t| t.max(thr));
                        let batched = start != usize::MAX && is_f64 && !sort.nulls_first && local_thr > 0 && {
                            idx.clear();
                            idx.extend(rows_all[start..start + cnt as usize].iter().map(|row| row - r.start));
                            blk.gather_f64_dense(&idx, &mut fv)
                        };
                        if batched {
                            // batch read: values of all selected rows of the block in one dense loop, then
                            // comparison with the threshold; null (placeholder value) is filtered out only for those that passed the threshold.
                            // The heap is already full (a threshold exists) and nulls go last — skipped nulls are not needed.
                            let t = crate::segbuild::key_f64(if sort.desc { local_thr } else { !local_thr });
                            for (k, v) in fv.iter().enumerate() {
                                let pass = if sort.desc { !(*v < t) } else { !(*v > t) };
                                if pass && blk.is_valid(idx[k] as usize) {
                                    tk.offer(ord_of(f64_key(*v), sort.desc), r.start + idx[k]);
                                }
                            }
                            if let Some(t) = tk.threshold() {
                                shared.fetch_max(t, Ordering::Relaxed);
                            }
                            continue;
                        }
                        let mut visit = |row: u32| -> Result<()> {
                            let i = (row - r.start) as usize;
                            let key = if is_f64 {
                                blk.get_f64(i)?.map(f64_key)
                            } else {
                                blk.get_i64(i)?.map(i64_key)
                            };
                            match key {
                                Some(key) => {
                                    let ord = ord_of(key, sort.desc);
                                    if ord >= local_thr {
                                        tk.offer(ord, row);
                                        if let Some(t) = tk.threshold() {
                                            local_thr = local_thr.max(t);
                                        }
                                    }
                                }
                                None => nulls.push(row),
                            }
                            Ok(())
                        };
                        if start != usize::MAX {
                            for &row in &rows_all[start..start + cnt as usize] {
                                visit(row)?;
                            }
                        } else {
                            for row in sel.range(r.clone()) {
                                visit(row)?;
                            }
                        }
                    } else {
                        let validity = blk.validity();
                        stage::timed(Stage::Decode, || {
                            if is_f64 {
                                blk.decode_f64(&mut fv)
                            } else {
                                blk.decode_i64(&mut iv)
                            }
                        })?;
                        let mut visit = |i: usize, row: u32| {
                            if validity.as_ref().is_some_and(|v| !v.get(i)) {
                                nulls.push(row);
                            } else {
                                let key = if is_f64 { f64_key(fv[i]) } else { i64_key(iv[i]) };
                                tk.offer(ord_of(key, sort.desc), row);
                            }
                        };
                        if cnt == rows && is_f64 && !sort.nulls_first && thr > 0 {
                            // dense block and a threshold exists: a cheap comparison in the f64 domain rejects
                            // nearly all rows before touching the heap
                            let t = crate::segbuild::key_f64(if sort.desc { thr } else { !thr });
                            if sort.desc {
                                for (i, v) in fv.iter().enumerate() {
                                    if !(*v < t) {
                                        visit(i, r.start + i as u32);
                                    }
                                }
                            } else {
                                for (i, v) in fv.iter().enumerate() {
                                    if !(*v > t) {
                                        visit(i, r.start + i as u32);
                                    }
                                }
                            }
                        } else if cnt == rows {
                            for i in 0..rows as usize {
                                visit(i, r.start + i as u32);
                            }
                        } else {
                            for row in sel.range(r.clone()) {
                                visit((row - r.start) as usize, row);
                            }
                        }
                    }
                    if let Some(t) = tk.threshold() {
                        shared.fetch_max(t, Ordering::Relaxed);
                    }
                }
                Ok((tk, nulls))
            };
            let first = view.scope(|| process(head));
            let mut parts: Vec<Result<(TopK, Vec<u32>)>> =
                crate::par::map_chunks(view.par, tail, chunk, |p| view.scope(|| process(p)));
            parts.insert(0, first);
            let mut acc = TopK::new(k);
            for p in parts {
                let (tk, nulls) = p?;
                acc.merge_from(tk);
                null_rows.extend(nulls);
            }
            acc
        }
        SortBy::Expr(e) => {
            let ce = CompiledExpr::compile(e)?;
            if ce.is_bool() {
                return Err(Error::invalid("sort expression must be numeric"));
            }
            let blocks: Vec<usize> = (0..nblocks)
                .filter(|b| sel.range_cardinality(block_range(*b)) > 0)
                .collect();
            let chunk = (blocks.len() / (rayon::current_num_threads() * 2).max(1)).clamp(1, 8);
            let parts: Vec<Result<(TopK, Vec<u32>)>> = crate::par::map_chunks(view.par, &blocks, chunk, |part| {
                view.scope(|| {
                    let mut ev = ce.evaluator();
                    let mut tk = TopK::new(k);
                    let mut nulls = Vec::new();
                    let mut rows_in: Vec<u32> = Vec::new();
                    for &b in part {
                        let r = block_range(b);
                        let cnt = sel.range_cardinality(r.clone()) as usize;
                        if cnt * 16 <= r.len() {
                            // sparse selection: the expression is computed only over the selected rows
                            rows_in.clear();
                            rows_in.extend(sel.range(r.clone()).map(|row| row - r.start));
                            let (vals, valid) = ev.eval_num_rows(view, b, &rows_in)?;
                            for (k, ri) in rows_in.iter().enumerate() {
                                if valid.is_none_or(|v| v.get(k)) {
                                    tk.offer(ord_of(f64_key(vals[k]), sort.desc), r.start + ri);
                                } else {
                                    nulls.push(r.start + ri);
                                }
                            }
                            continue;
                        }
                        let (vals, valid) = ev.eval_num_block(view, b)?;
                        for row in sel.range(r.clone()) {
                            let i = (row - r.start) as usize;
                            if valid.is_none_or(|v| v.get(i)) {
                                tk.offer(ord_of(f64_key(vals[i]), sort.desc), row);
                            } else {
                                nulls.push(row);
                            }
                        }
                    }
                    Ok((tk, nulls))
                })
            });
            let mut acc = TopK::new(k);
            for p in parts {
                let (tk, nulls) = p?;
                acc.merge_from(tk);
                null_rows.extend(nulls);
            }
            acc
        }
    };
    finish(view, &dk, top, null_rows, sort, k)
}

/// Resolve ties by document key and assemble the segment result in output order.
fn finish(
    _view: &SegmentView,
    dk: &DocKey<'_>,
    top: TopK,
    mut null_rows: Vec<u32>,
    sort: &SortSpec,
    k: usize,
) -> Result<Vec<Cand>> {
    let (entries, ties, thr) = top.finish();
    let mut nonnull: Vec<Cand> = entries
        .iter()
        .map(|(ord, row)| Cand {
            null: false,
            ord: *ord,
            row: *row,
            code: NO_CODE,
        })
        .collect();
    if let (Some(t), false) = (thr, ties.is_empty()) {
        nonnull.extend(ties.iter().map(|row| Cand {
            null: false,
            ord: t,
            row: *row,
            code: NO_CODE,
        }));
    }
    // codes are needed only for rows whose value occurs more than once
    nonnull.sort_unstable_by(|a, b| b.ord.cmp(&a.ord).then(a.row.cmp(&b.row)));
    let mut i = 0;
    while i < nonnull.len() {
        let mut j = i + 1;
        while j < nonnull.len() && nonnull[j].ord == nonnull[i].ord {
            j += 1;
        }
        if j - i > 1 {
            for c in &mut nonnull[i..j] {
                c.code = dk.code(c.row)?;
            }
            nonnull[i..j].sort_unstable_by_key(|c| (c.code, c.row));
        }
        i = j;
    }
    nonnull.truncate(k);

    let want_nulls = if sort.nulls_first { k } else { k - nonnull.len() };
    let mut nulls: Vec<Cand> = Vec::new();
    if want_nulls > 0 && !null_rows.is_empty() {
        null_rows.sort_unstable();
        null_rows.dedup();
        nulls = null_rows
            .iter()
            .map(|row| Cand {
                null: true,
                ord: 0,
                row: *row,
                code: NO_CODE,
            })
            .collect();
        if nulls.len() > 1 {
            // all nulls are equal to each other → order by document key
            for c in &mut nulls {
                c.code = dk.code(c.row)?;
            }
            nulls.sort_unstable_by_key(|c| (c.code, c.row));
        }
        nulls.truncate(want_nulls);
    }
    let mut out;
    if sort.nulls_first {
        out = nulls;
        let rest = k - out.len();
        out.extend(nonnull.into_iter().take(rest));
    } else {
        out = nonnull;
        out.extend(nulls);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topk_keeps_boundary_ties() {
        let mut t = TopK::new(3);
        for (ord, row) in [(5, 0), (7, 1), (5, 2), (5, 3), (9, 4), (5, 5), (1, 6)] {
            t.offer(ord, row);
        }
        let (e, ties, thr) = t.finish();
        assert_eq!(thr, Some(5));
        let mut all: Vec<u32> = e.iter().filter(|x| x.0 == 5).map(|x| x.1).chain(ties).collect();
        all.sort_unstable();
        assert_eq!(all, vec![0, 2, 3, 5], "all rows with the threshold value are kept");
        assert_eq!(e.iter().filter(|x| x.0 > 5).count(), 2);
        // threshold grew → former ties are dropped
        let mut t = TopK::new(2);
        for (ord, row) in [(5, 0), (5, 1), (5, 2), (8, 3), (9, 4)] {
            t.offer(ord, row);
        }
        let (e, ties, thr) = t.finish();
        assert_eq!((thr, ties.len()), (Some(8), 0));
        assert_eq!(e, vec![(9, 4), (8, 3)]);
        // merging partial results is equivalent to a single pass
        let data: Vec<(u64, u32)> = (0..500u32)
            .map(|i| (cdb_common::hash::hash_u64(i as u64) % 20, i))
            .collect();
        let mut whole = TopK::new(10);
        data.iter().for_each(|(o, r)| whole.offer(*o, *r));
        let mut merged = TopK::new(10);
        for part in data.chunks(37) {
            let mut p = TopK::new(10);
            part.iter().for_each(|(o, r)| p.offer(*o, *r));
            merged.merge_from(p);
        }
        let norm = |t: TopK| {
            let (e, ties, thr) = t.finish();
            let mut rows: Vec<(u64, u32)> = e
                .into_iter()
                .chain(ties.into_iter().map(|r| (thr.unwrap(), r)))
                .collect();
            rows.sort_unstable();
            rows
        };
        assert_eq!(norm(whole), norm(merged));
    }
}
