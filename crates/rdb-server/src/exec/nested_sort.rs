//! Hits sorted by a field of nested objects first (plan stage 8).
//!
//! The legacy ranking computes the nested key of every row of a segment (`nested::sort_keys`: a pass over all
//! objects of the table) and then ranks the matches. Here the matches come first (the clause executor), and
//! the key is computed for the matched rows only, from their objects (`NestedKeys::key_of`, the same
//! computation: modes, nested filters, `max_children`, missing values), then the best `k` of the segment by
//! (key, row), which is the order of the legacy ranking within a segment; segments in parallel when that pays
//! (`search::seg_map`). A single sort key, no `search_after` or scroll (the caller checks the rest of what
//! `SearchReq::plain` excludes).

use super::super::search::{cmp_keys, trim, Cand, SearchReq, SortField, SortSpec, SK};
use super::clause::Clause;
use super::leaf_nested::seek_objects;
use super::topk::Sorted;
use super::window::Matches;
use crate::error::EsResult;
use crate::index::SegState;
use crate::query::ShardCtx;
use std::cmp::Ordering;

/// A shard sorted by one nested key (`None`: not a request this ranks).
pub(crate) fn sorted_shard(
    ctx: &ShardCtx<'_>,
    segs: &[SegState],
    shard_idx: usize,
    req: &SearchReq,
    specs: &[SortSpec],
    k: usize,
) -> EsResult<Option<Sorted>> {
    let [spec0] = specs else { return Ok(None) };
    let SortField::Nested(ns) = &spec0.field else {
        return Ok(None);
    };
    let one = std::slice::from_ref(spec0);
    let cmp = |a: &(SK, u32), b: &(SK, u32)| -> Ordering {
        cmp_keys(one, std::slice::from_ref(&a.0), std::slice::from_ref(&b.0)).then(a.1.cmp(&b.1))
    };
    // per segment: the live matches counted, and the best `k` of them by (key, row)
    let seg_best = |_si: usize, st: &SegState| -> EsResult<(u64, Vec<(SK, u32)>)> {
        let c = super::compile(ctx, &req.query, st, true)?;
        let pf = match &req.post_filter {
            Some(q) => Some(super::compile_after(ctx, q, st, &*c)?),
            None => None,
        };
        let mut cs: Vec<&dyn Clause> = vec![&*c];
        if let Some(p) = &pf {
            cs.push(&**p);
        }
        let docs = Matches::new(cs, st)?.all()?;
        // (prepared on every segment, as the legacy ranking does: the same errors)
        let nk = crate::scorefn::among(st, &docs, || crate::nested::sort_prepare(ctx, st, spec0, ns))?;
        // (only the best are kept, as rows come)
        let most = k.saturating_mul(2).saturating_add(64);
        let cut = |sel: &mut Vec<(SK, u32)>| {
            if k == 0 {
                sel.clear();
            } else if sel.len() > k {
                sel.select_nth_unstable_by(k - 1, cmp);
                sel.truncate(k);
            }
        };
        let mut sel: Vec<(SK, u32)> = Vec::with_capacity((docs.len() as usize).min(most.min(1 << 20)));
        match &nk.objs {
            Some(o) if !nk.unmapped => {
                let join = &o.t.join[..];
                let mut c = 0usize;
                for r in &docs {
                    let a = seek_objects(join, c, r);
                    let b = seek_objects(join, a, r.saturating_add(1));
                    let key = match nk.key_of(o, a, b) {
                        Some(key) => key,
                        None => nk.missing.clone(),
                    };
                    crate::util::paced(1 + b - a);
                    sel.push((key, r));
                    if sel.len() >= most {
                        cut(&mut sel);
                    }
                    c = b;
                }
            }
            // (all alike: the first rows)
            _ => sel.extend(docs.iter().take(k).map(|r| (nk.missing.clone(), r))),
        }
        cut(&mut sel);
        sel.sort_unstable_by(cmp);
        Ok((docs.len(), sel))
    };
    let mut pre = super::super::search::seg_map(segs, |si, st| seg_best(si, st));
    let mut total = 0u64;
    let mut cands: Vec<Cand> = Vec::new();
    let mut doc_base = 0i64;
    for (si, st) in segs.iter().enumerate() {
        let (n, sel) = match pre[si].take() {
            Some(r) => r?,
            None => seg_best(si, st)?,
        };
        total += n;
        for (key, row) in sel {
            cands.push(Cand {
                keys: vec![key],
                shard_idx,
                seg: si,
                row,
                score: f32::NAN,
                doc: doc_base + row as i64,
            });
        }
        if cands.len() > 4 * k + 1024 {
            trim(&mut cands, specs, k);
        }
        doc_base += st.seg.rows as i64;
    }
    trim(&mut cands, specs, k);
    #[cfg(test)]
    super::topk::cov::bump(&super::topk::cov::NESTED_SORTED);
    Ok(Some(Sorted { total, cands }))
}
