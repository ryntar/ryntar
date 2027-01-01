//! Breadth first: a `terms` at the root over more terms than a shard sends counts its documents first; what is below
//! it is collected after the last segment, in the buckets that stay. A state for each of millions of terms, of which ten
//! are asked for, would take more time and memory than all the rest (Elasticsearch does the same with
//! `collect_mode: breadth_first`, its default for such fields).
//!
//! The counts, and which buckets stay, do not depend on what is below: it is taken out of the definition for the first
//! pass, and what the second one finds is what collecting everything at once would have left in these buckets, row after
//! row. An order by a sub-aggregation, and documents that need their scores, are collected at once.
use super::comp::{scan, Src};
use super::*;
use crate::col::Col;
use rdb_format::ColType;
use rustc_hash::FxHashMap;

/// What of a root aggregation is left for the second pass.
#[derive(Debug)]
pub(super) struct Later {
    /// its place among the root aggregations
    at: usize,
    /// what is below it, while the first pass runs
    subs: Vec<AggDef>,
    /// the segments (by their place in the shard) and their documents
    docs: Vec<(usize, RoaringBitmap)>,
}

/// So many times the buckets a shard sends make the second pass worth it.
const TIMES: u64 = 8;

/// The root aggregations that leave what is below them for later, decided at the first segment.
pub(super) fn choose(defs: &[AggDef], ctx: &ShardCtx<'_>, st: &SegState, docs: &RoaringBitmap) -> EsResult<Vec<Later>> {
    let mut out = Vec::new();
    for (at, d) in defs.iter().enumerate() {
        if is_wide(d, ctx)? && (heavy(&d.subs) || block::plan_root(d, ctx, st, docs.len())?.is_none()) {
            out.push(Later {
                at,
                subs: Vec::new(),
                docs: Vec::new(),
            });
        }
    }
    Ok(out)
}

/// Whether something below keeps the values themselves, for every bucket.
fn heavy(subs: &[AggDef]) -> bool {
    subs.iter()
        .any(|d| matches!(d.kind, Kind::Cardinality { .. }) || heavy(&d.subs))
}

fn is_wide(d: &AggDef, ctx: &ShardCtx<'_>) -> EsResult<bool> {
    let Kind::Terms {
        field,
        size,
        shard_size,
        order,
        min_doc_count,
        missing: None,
        ..
    } = &d.kind
    else {
        return Ok(false);
    };
    let by_sub = order.iter().any(|(k, _)| matches!(k, OrderKey::Path(_)));
    if d.subs.is_empty() || by_sub || *min_doc_count == 0 || ctx.runtime_field(field).is_some() {
        return Ok(false);
    }
    let Some(f) = ctx.mapping.get(field) else {
        return Ok(false);
    };
    let plain = matches!(
        f.ty,
        FType::Keyword { .. } | FType::Long | FType::Integer | FType::Short | FType::Byte | FType::Date { .. }
    );
    if !plain || crate::fielddata::enabled(f) || scripts::is_computed(f) {
        return Ok(false);
    }
    let sent = shard_keep(order, *size, *shard_size) as u64;
    let mut terms = 0;
    for st in &ctx.snap.segs {
        if st.seg.multi.contains_key(&f.col) {
            return Ok(false);
        }
        let Some(col) = Col::open(&st.seg, f.col)? else {
            continue;
        };
        let here = match col.ty() {
            ColType::Keyword => col.dict().len() as u64,
            // (as many as there may be)
            ColType::I64 => {
                let (mut lo, mut hi, mut n) = (i64::MAX, i64::MIN, 0u64);
                for b in 0..col.blocks() {
                    let m = col.block_meta(b);
                    let values = col.rows_in_block(b) as u64 - m.null_count as u64;
                    if values > 0 {
                        (lo, hi, n) = (lo.min(m.min as i64), hi.max(m.max as i64), n + values);
                    }
                }
                // (the second pass has no number for these two)
                if n > 0 && (lo == i64::MIN || hi == i64::MAX) {
                    return Ok(false);
                }
                match n {
                    0 => 0,
                    n => n.min(hi.abs_diff(lo).saturating_add(1)),
                }
            }
            ColType::F64 => return Ok(false),
        };
        terms = terms.max(here);
    }
    Ok(terms > sent.saturating_mul(TIMES))
}

/// Takes what is below out of the definitions, for the first pass over the documents `docs` of a segment.
pub(super) fn take(later: &mut [Later], defs: &mut [AggDef], ctx: &ShardCtx<'_>, st: &SegState, docs: &RoaringBitmap) {
    put_back(later, defs);
    let seg = ctx.snap.segs.iter().position(|s| Arc::ptr_eq(&s.seg, &st.seg));
    for l in later {
        l.subs = std::mem::take(&mut defs[l.at].subs);
        if let (Some(seg), false) = (seg, docs.is_empty()) {
            crate::memgov::made(docs.serialized_size(), "<agg>");
            l.docs.push((seg, docs.clone()));
        }
    }
}

/// Puts it back. (Also after a pass that did not come to its end.)
pub(super) fn put_back(later: &mut [Later], defs: &mut [AggDef]) {
    for l in later {
        if !l.subs.is_empty() {
            defs[l.at].subs = std::mem::take(&mut l.subs);
        }
    }
}

/// Chooses the buckets the shard sends, and gives them their states.
pub(super) fn choose_buckets(later: &[Later], defs: &[AggDef], states: &mut [St]) {
    for l in later {
        let d = &defs[l.at];
        let (
            Kind::Terms {
                size,
                shard_size,
                order,
                filter,
                ..
            },
            St::Terms { buckets, other, .. },
        ) = (&d.kind, &mut states[l.at])
        else {
            continue;
        };
        let mut list: Vec<(TKey, Bucket)> = buckets.drain(..).collect();
        if let Some(f) = filter {
            list.retain(|(k, _)| f.accepts(k));
        }
        let total: u64 = list.iter().map(|(_, b)| b.count).sum();
        top_buckets(&mut list, shard_keep(order, *size, *shard_size), order, &d.subs);
        *other = total - list.iter().map(|(_, b)| b.count).sum::<u64>();
        for (_, b) in list.iter_mut() {
            b.subs = d.subs.iter().map(new_state).collect();
        }
        *buckets = list.into_iter().collect();
    }
}

/// The second pass: what is below the buckets that stayed.
pub(super) fn collect(later: &[Later], defs: &[AggDef], states: &mut [St], ctx: &ShardCtx<'_>) -> EsResult<()> {
    // (a first pass that ran out of time counted some of the documents: there is nothing to add to that)
    crate::util::in_time();
    #[cfg(test)]
    tests::RUNS.fetch_add(later.len(), std::sync::atomic::Ordering::Relaxed);
    for l in later {
        let d = &defs[l.at];
        let (Kind::Terms { field, .. }, St::Terms { buckets, .. }) = (&d.kind, &mut states[l.at]) else {
            continue;
        };
        let Some(f) = ctx.mapping.get(field) else { continue };
        let source = CompSource::of_terms(field);
        for (seg, docs) in &l.docs {
            let st = &ctx.snap.segs[*seg];
            let Some(col) = Col::open(&st.seg, f.col)? else {
                continue;
            };
            let block = col.block_rows() as u32;
            let mut srcs = [Src::new(&source, Some(col))];
            let mut at: FxHashMap<u64, usize> = FxHashMap::default();
            for (i, k) in buckets.keys().enumerate() {
                if let Some(e) = srcs[0].number_of(k)? {
                    at.insert(e, i);
                }
            }
            if at.is_empty() {
                continue;
            }
            let mut preps = d.subs.iter().map(|s| prep(s, ctx, st)).collect::<EsResult<Vec<_>>>()?;
            let (first, last) = (at.keys().min().copied(), at.keys().max().copied().unwrap_or(0));
            let after = first.map(|e| [e - 1]);
            scan(&mut srcs, docs, st.seg.rows, block, after, last, |row, [e]| {
                if let Some(&i) = at.get(&e) {
                    let b = &mut buckets[i];
                    for (sd, (p, s)) in d.subs.iter().zip(preps.iter_mut().zip(&mut b.subs)) {
                        collect_one(sd, p, s, row, 0.0, ctx, st)?;
                    }
                }
                Ok(last)
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
pub(super) mod tests {
    use crate::exec::with_legacy;
    use crate::oracle::{http, server};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(in crate::aggs) static RUNS: AtomicUsize = AtomicUsize::new(0);

    /// What is below the terms that stay is what collecting everything at once finds, in several segments and shards.
    #[test]
    fn two_passes_find_what_one_does() {
        let s = server();
        for shards in [1, 3] {
            let index = format!("w{shards}");
            let body = json!({"settings": {"number_of_shards": shards}, "mappings": {"properties": {
                "k": {"type": "keyword"}, "n": {"type": "long"}, "d": {"type": "double"}, "t": {"type": "date"},
                "g": {"type": "keyword"}, "o": {"type": "nested", "properties": {"x": {"type": "long"}}}}}});
            let (st, r) = http(&s, "PUT", &format!("/{index}"), body.to_string().as_bytes());
            assert_eq!(st, 200, "{r}");
            for part in 0..3u64 {
                let mut bulk = String::new();
                for i in part * 3000..(part + 1) * 3000 {
                    let h = i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 33;
                    let mut doc = json!({"d": (h % 977) as f64 / 7.0, "g": format!("g{}", h % 5), "o": [{"x": h % 3}]});
                    if h % 11 > 0 {
                        // (some terms are far more frequent than others)
                        doc["k"] = json!(format!("k{}", (h % 1500).min(h / 1500 % 1500)));
                        doc["n"] = json!((h % 2100) as i64 - 900);
                        doc["t"] = json!(1_600_000_000_000 + (h % 1300) * 1000);
                    }
                    bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{doc}\n"));
                }
                let (st, r) = http(&s, "POST", &format!("/{index}/_bulk?refresh=true"), bulk.as_bytes());
                assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
            }
            let (st, r) = http(
                &s,
                "POST",
                &format!("/{index}/_delete_by_query?refresh=true"),
                br#"{"query":{"term":{"g":"g3"}}}"#,
            );
            assert_eq!(st, 200, "{r}");
            let subs = [
                json!({"h": {"top_hits": {"size": 2, "sort": [{"d": "asc"}, {"n": "asc"}], "_source": false}}}),
                json!({"p": {"percentiles": {"field": "d"}}, "e": {"extended_stats": {"field": "d"}}}),
                json!({"c": {"cardinality": {"field": "g"}}, "s": {"sum": {"field": "d"}}}),
                json!({"g": {"terms": {"field": "g"}, "aggs": {"c": {"cardinality": {"field": "n"}}}}}),
                json!({"o": {"nested": {"path": "o"}, "aggs": {"x": {"terms": {"field": "o.x"}}}}}),
                json!({"m": {"top_metrics": {"metrics": {"field": "d"}, "sort": {"d": "desc"}}},
                    "b": {"bucket_script": {"buckets_path": {"c": "_count"}, "script": "params.c * 2"}}}),
            ];
            let before = RUNS.load(Ordering::Relaxed);
            let mut asked = 0;
            for field in ["k", "n", "t"] {
                for order in [
                    json!({"_count": "desc"}),
                    json!({"_key": "asc"}),
                    json!({"_key": "desc"}),
                    json!([{"_count": "asc"}, {"_key": "desc"}]),
                ] {
                    for (i, sub) in subs.iter().enumerate() {
                        let mut terms = json!({"field": field, "size": 1 + i * 3, "order": order});
                        if i % 2 == 0 {
                            terms["show_term_doc_count_error"] = json!(true);
                        }
                        if field == "k" && i == 2 {
                            terms["include"] = json!("k1.*");
                        }
                        let mut body = json!({"size": 0, "aggs": {"a": {"terms": terms, "aggs": sub},
                            "other": {"max": {"field": "d"}}}});
                        if i == 3 {
                            body["query"] = json!({"range": {"d": {"gte": 30}}});
                        }
                        let b = body.to_string();
                        let path = format!("/{index}/_search?request_cache=false");
                        let (st, new) = http(&s, "POST", &path, b.as_bytes());
                        let (_, old) = with_legacy(true, || http(&s, "POST", &path, b.as_bytes()));
                        assert_eq!(st, 200, "{new}");
                        assert!(new["aggregations"]["a"]["buckets"]
                            .as_array()
                            .is_some_and(|b| !b.is_empty()));
                        assert_eq!(new["aggregations"], old["aggregations"], "{body}");
                        asked += 1;
                    }
                }
            }
            let runs = RUNS.load(Ordering::Relaxed) - before;
            assert!(runs >= asked * shards * 3 / 4, "{runs} of {asked} on {shards}");
        }
    }
}
