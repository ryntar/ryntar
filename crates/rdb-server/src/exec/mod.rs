//! Query executor (plan stage 3).
//!
//! The legacy evaluator (`ShardCtx::eval` and `Res`) is what a `LegacyClause` runs for the queries without a
//! native clause, and what scores a query with per-row scores the scorers of `wand` do not cover. As the
//! executor of a whole request it is reachable only from tests ([`with_legacy`]): the oracle tests
//! (`oracle.rs`) run every request both ways. A server always runs on the clauses.
//!
//! # Clauses (tasks 3.1–3.3)
//!
//! [`compile`] turns a parsed query (`Q`) into a [`Clause`] for one segment (`SegState`). Every query compiles:
//! `match_all`, `match_none`, `term`/`terms`/`range` over keyword, ip, version, numeric, date and boolean
//! fields, `exists`, `ids` (and `_id` term/terms/match/exists), `constant_score`, `bool` and `_name` wrappers
//! are native, and so are a `term` on a text field and a `match` on one whose text analyzes to a single term
//! when nothing is scored (`leaf_text`: the postings, never a dense bitmap unless asked); everything else is a
//! `LegacyClause` that runs `ctx.eval` once and serves its result. The contract of a clause (one row set `M`
//! behind `bitmap`, `verifier`, `est`, `as_key_range`; deleted rows unspecified in `M`) is in `clause.rs`.
//!
//! How a caller (window execution, totals, segments in parallel, switch-over: tasks 3.4–3.7) gets:
//! - **the full match bitmap of a segment, deletes subtracted**: `live_matches(&*clause, st, None)`;
//! - **a windowed bitmap**: `live_matches(&*clause, st, Some(&Within::Rows(a..b)))` (the clause reads only the
//!   column blocks of the window; rare terms are materialized once inside the clause and sliced);
//! - **the matches among candidates**: `clause.bitmap(Some(&Within::Set(&cands)))`, then subtract deletes;
//! - **a count**: `clause.est()` is an upper bound of `|M|` and exact when `est().exact`; with deletes the exact
//!   live count is `est.rows − |{d ∈ deletes : verifier(d)}|` (`exact_live_count`), otherwise count a bitmap;
//! - **a per-row test**: `clause.verifier()` (`None` only for a `bool` over a clause without one; every current
//!   leaf has one); it does not look at deletes;
//! - **scores**: `const_score()` is the legacy score of every match when constant (bit-exact), `Some(0.0)`
//!   when compiled without scores needed; `None` means per-row scores, which until stage 6 come from
//!   `ctx.eval`;
//! - **a key range** for index-order sorts and histograms: `as_key_range()`.
//!
//! Compile the query once per segment and request; the clause owns what it reads (segment, columns, value
//! index), borrows nothing from the context, and is `Send + Sync`.
//!
//! # Execution (tasks 3.4–3.7)
//!
//! `search::run_shard` runs on the clauses unless `ctx.new_exec` is off (a test's [`with_legacy`], the legacy
//! path intact) or the request is scored and its query has per-row scores ([`const_shape`] false: until stage 6 those
//! take matches and scores from `ctx.eval`, once). Hits in row order (`_doc`, or one constant score) without
//! aggregations run window by window with early stop ([`window`]); totals stop at `track_total_hits`
//! (`window::Count`); otherwise the segments' matches are computed up front, in parallel when the first segment shows
//! the work is worth it (`search::seg_map`), then ranked as before. `post_filter`, `filter`/`filters`
//! aggregations and kNN filters go through [`filter_docs`]/[`filter_within`]; alias filters, `_count` and the
//! by-query APIs reach the executor through the search request. The executor choice of a test thread
//! ([`with_legacy`]) travels to the pool threads of the request through [`Mode`].
//!
//! # Sorted top-k (tasks 4.1–4.5)
//!
//! Field sorts rank per segment in [`topk`] instead of `search::legacy_rank`: the first key becomes a `u64`
//! rank ([`sortkey`]) whose order is the legacy key order, a segment is ranked either by walking its value
//! index in key order (when it has one and `k·n < m²`, `m` the matches, `n` the rows) or filter-first over
//! column blocks ordered by their best rank, a bound shared by the segments and shards of the request skips
//! segments and blocks that cannot reach the page, and [`reduce`] merges the sorted shard lists. Keys the
//! rank does not cover (geo distance, scripts, nested, sum/avg/median modes, `_score` with `search_after`,
//! collapse, ...) keep the legacy ranking; see the module docs of [`topk`].
//!
//! # Nested (stage 8)
//!
//! A `nested` query is a native clause (`leaf_nested`): its inner query compiles against the table of the
//! path with the context of that path (where only the leaves that do not depend on the level are native:
//! `range`, `terms`, unscored `term`/`match` on non-text fields, `match_all`, `bool`, `constant_score`, deeper
//! `nested`), its matches mapped to the enclosing rows through the join array; constant scores for the score
//! modes `avg`/`min`/`max`/`none` over a constant inner score, anything else scored stays legacy.
//! `inner_hits` of a constant-score inner query compile it once per table and read only the objects of the
//! page's hits (`nested::inner_hits`). A sort whose only key is a nested field ranks the matches by keys
//! computed for them alone ([`nested_sort`]); a nested key elsewhere, or with `search_after`/scroll, keeps the
//! legacy key source.

#[cfg(test)]
mod bench;
mod clause;
mod conj;
#[cfg(test)]
mod difftest;
mod leaf_basic;
mod leaf_col;
mod leaf_exists;
pub(crate) mod leaf_geo;
mod leaf_nested;
mod leaf_phrase;
mod leaf_text;
pub(crate) mod nested_sort;
pub(crate) mod reduce;
pub(crate) mod sortkey;
pub mod topk;
pub(crate) mod wand;
pub mod window;

pub(crate) use clause::TermsPred;
#[allow(unused_imports)]
pub use clause::{compile, compile_pure, const_shape, dict_walk, Clause, Est, KeyRange, Verifier, Within};
pub(crate) use leaf_col::ColLeaf;
pub(crate) use leaf_nested::scope_const;

use crate::error::EsResult;
use crate::index::SegState;
use crate::query::{ShardCtx, Q};
use roaring::RoaringBitmap;

/// The rows of a segment a filter (`post_filter`, a `filter`/`filters` aggregation, a kNN filter) matches, in
/// filter context. On the clause executor: the live matches; on the legacy one (`ctx.new_exec` false): what
/// `ctx.eval` gives, deleted rows possibly included (callers intersect with live rows).
pub fn filter_docs(ctx: &ShardCtx, q: &Q, st: &SegState) -> EsResult<RoaringBitmap> {
    if !ctx.new_exec {
        return Ok(ctx.eval(q, st, false)?.docs);
    }
    let c = compile(ctx, q, st, false)?;
    let b = live_matches(&*c, st, None)?;
    ctx.mem.reserve(crate::qmem::bitmap_bytes(&b), "<filter_bitmap>")?;
    Ok(b)
}

/// [`filter_docs`] restricted to `rows` (which must hold live rows only).
pub fn filter_within(ctx: &ShardCtx, q: &Q, st: &SegState, rows: &RoaringBitmap) -> EsResult<RoaringBitmap> {
    if !ctx.new_exec {
        return Ok(ctx.eval(q, st, false)?.docs & rows);
    }
    let c = match q.has_script() {
        true => crate::scorefn::among(st, rows, || compile(ctx, q, st, false)),
        false => compile(ctx, q, st, false),
    }?;
    c.bitmap(Some(&Within::Set(rows)))
}

/// `post_filter` compiled for the matches of `c`, the query of the request.
pub fn compile_after(ctx: &ShardCtx, q: &Q, st: &SegState, c: &dyn Clause) -> EsResult<Box<dyn Clause>> {
    match q.has_script() {
        true => {
            let rows = live_matches(c, st, None)?;
            crate::scorefn::among(st, &rows, || compile(ctx, q, st, false))
        }
        false => compile(ctx, q, st, false),
    }
}

/// The live matches of a clause (inside `within`): its rows with the segment's deletes subtracted last
/// (by lookup for a small result, by bitmap difference otherwise).
pub fn live_matches(c: &dyn Clause, st: &SegState, within: Option<&Within>) -> EsResult<RoaringBitmap> {
    let mut b = c.bitmap(within)?;
    if let Some(d) = &st.deletes {
        if b.len().saturating_mul(16) < d.len() {
            b = RoaringBitmap::from_sorted_iter(b.iter().filter(|r| !d.contains(*r))).unwrap_or_default();
        } else {
            b -= &**d;
        }
    }
    Ok(b)
}

/// The exact number of live matches when the clause's estimate is exact: the estimate minus the deleted rows
/// the clause matches (`None`: the estimate is not exact, count a bitmap instead).
pub fn exact_live_count(c: &dyn Clause, st: &SegState) -> EsResult<Option<u64>> {
    let e = c.est();
    if !e.exact {
        return Ok(None);
    }
    let Some(d) = st.deletes.as_ref().filter(|d| !d.is_empty()) else {
        return Ok(Some(e.rows));
    };
    let dead = match c.verifier() {
        Some(mut v) if d.len() < e.rows => {
            let mut n = 0;
            for r in d.iter() {
                if v.matches(r)? {
                    n += 1;
                }
            }
            n
        }
        _ => c.bitmap(Some(&Within::Set(d)))?.len(),
    };
    Ok(Some(e.rows - dead))
}

/// Whether the legacy executor runs the whole request: never in a server (the `RYNTAR_LEGACY_EXEC` switch is
/// gone, plan task 13.2); only a test chooses it for its thread with [`with_legacy`], which is how the oracle
/// (`oracle.rs`) compares the two.
pub fn legacy_enabled() -> bool {
    #[cfg(test)]
    if let Some(v) = OVERRIDE.with(|o| o.get()) {
        return v;
    }
    false
}

/// The executor choice of the current thread, carried to the threads that work for the same request (shard and
/// segment tasks on the search pool): only tests choose per thread ([`with_legacy`]). With it goes when the work has to be
/// over ([`crate::util::finished_by`]): a part on another thread is a part of the same work.
#[derive(Clone, Copy, Debug)]
pub struct Mode {
    #[cfg(test)]
    legacy: Option<bool>,
    clock: crate::util::Clock,
    /// the search what is read counts for
    usage: crate::usage::Carried,
}

impl Mode {
    /// The choice of this thread.
    pub fn current() -> Mode {
        Mode {
            #[cfg(test)]
            legacy: OVERRIDE.with(|o| o.get()),
            clock: crate::util::Clock::current(),
            usage: crate::usage::current(),
        }
    }

    /// Runs `f` with this choice.
    pub fn run<R>(self, f: impl FnOnce() -> R) -> R {
        #[cfg(test)]
        let _restore = Restore(OVERRIDE.with(|o| o.replace(self.legacy)));
        let _usage = crate::usage::carry(self.usage);
        crate::scorefn::apart(|| self.clock.run(f))
    }
}

#[cfg(test)]
thread_local! {
    static OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Puts the previous override back when dropped (also on panic).
#[cfg(test)]
struct Restore(Option<bool>);

#[cfg(test)]
impl Drop for Restore {
    fn drop(&mut self) {
        OVERRIDE.with(|o| o.set(self.0));
    }
}

/// Runs `f` with [`legacy_enabled`] forced to `legacy` on this thread (the previous override is restored after,
/// also on panic). Lets one test process run the same request through both executors without touching the env.
#[cfg(test)]
pub fn with_legacy<R>(legacy: bool, f: impl FnOnce() -> R) -> R {
    let _restore = Restore(OVERRIDE.with(|o| o.replace(Some(legacy))));
    f()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn override_wins_and_is_restored() {
        let base = legacy_enabled();
        assert!(with_legacy(true, legacy_enabled));
        assert!(!with_legacy(false, legacy_enabled));
        assert!(with_legacy(true, || with_legacy(false, || !legacy_enabled()) && legacy_enabled()));
        assert_eq!(legacy_enabled(), base);
    }

    /// A long `terms` list converted once per request is shared by the shards of every index the search reads,
    /// and each index still converts it by its own mapping: the same list over a keyword field in one index
    /// and a long field in another, both multi-shard and multi-segment, gives the counts and hits of each index
    /// searched alone, and the same responses as the legacy executor.
    #[test]
    fn long_terms_lists_are_converted_per_index_and_shared_by_shards() {
        use crate::oracle::{http, server};
        use serde_json::{json, Value as J};
        let s = server();
        for (name, ty, shards) in [("tla", "keyword", 3), ("tlb", "long", 2)] {
            let body = json!({"settings": {"number_of_shards": shards},
                "mappings": {"properties": {"f": {"type": ty}, "n": {"type": "long"}}}});
            let (st, r) = http(&s, "PUT", &format!("/{name}"), body.to_string().as_bytes());
            assert_eq!(st, 200, "{r}");
            for part in 0..4u64 {
                let mut bulk = String::new();
                for i in part * 500..(part + 1) * 500 {
                    bulk.push_str("{\"index\":{}}\n");
                    let f = if ty == "keyword" {
                        json!(format!("{}", i % 397))
                    } else {
                        json!(i % 397)
                    };
                    bulk.push_str(&json!({"f": f, "n": i}).to_string());
                    bulk.push('\n');
                }
                let (st, r) = http(&s, "POST", &format!("/{name}/_bulk?refresh=true"), bulk.as_bytes());
                assert_eq!(st, 200, "{r}");
            }
        }
        // strings and numbers, unsorted and repeated: each index converts them by its own field type
        let mut values: Vec<J> = Vec::new();
        for i in (0..150u64).rev() {
            values.push(json!(format!("{}", i * 7 % 397)));
            values.push(json!(i * 3 % 397));
        }
        values.push(json!("5"));
        let want = |_: &str| -> u64 {
            (0..2000u64)
                .filter(|i| (0..150u64).any(|j| j * 7 % 397 == i % 397 || j * 3 % 397 == i % 397))
                .count() as u64
        };
        for body in [
            json!({"query": {"terms": {"f": values}}, "size": 0, "track_total_hits": true}),
            json!({"query": {"bool": {"filter": [{"terms": {"f": values}}],
                "must_not": [{"range": {"n": {"lt": 100}}}]}}, "size": 20, "sort": [{"n": "desc"}]}),
            json!({"query": {"terms": {"f": values}}, "size": 15, "sort": ["_doc"]}),
        ] {
            let b = body.to_string();
            let total = |r: &J| r["hits"]["total"]["value"].as_u64().unwrap_or(u64::MAX);
            let (st, both) = http(&s, "POST", "/tla,tlb/_search", b.as_bytes());
            assert_eq!(st, 200, "{both}");
            let (_, a) = http(&s, "POST", "/tla/_search", b.as_bytes());
            let (_, bb) = http(&s, "POST", "/tlb/_search", b.as_bytes());
            if body["size"] == 0 {
                assert_eq!(total(&a), want("tla"));
                assert_eq!(total(&bb), want("tlb"));
            }
            assert_eq!(total(&both), total(&a) + total(&bb), "{body}");
            for path in ["/tla,tlb/_search", "/tla/_search", "/tlb/_search"] {
                let (_, new) = http(&s, "POST", path, b.as_bytes());
                let (_, old) = with_legacy(true, || http(&s, "POST", path, b.as_bytes()));
                assert_eq!(new["hits"], old["hits"], "{path} {body}");
            }
        }
    }
    /// Wildcard and regexp patterns over a keyword field that match more runs of the dictionary than become
    /// intervals: the rows of the matching codes from the one walk of the dictionary, as the legacy evaluation
    /// finds them, scored, unscored, counted, with deleted rows.
    #[test]
    fn keyword_patterns_of_many_runs_match_as_legacy() {
        use crate::oracle::{http, server};
        use serde_json::json;
        let s = server();
        let body = json!({"settings": {"number_of_shards": 1},
            "mappings": {"properties": {"k": {"type": "keyword"}, "n": {"type": "long"}}}});
        let (st, r) = http(&s, "PUT", "/mr", body.to_string().as_bytes());
        assert_eq!(st, 200, "{r}");
        for part in 0..2u64 {
            let mut bulk = String::new();
            for i in part * 1600..(part + 1) * 1600 {
                bulk.push_str("{\"index\":{}}\n");
                let k = format!("v{i:04}{}", ["x", "y", "Xz"][(i % 3) as usize]);
                bulk.push_str(&json!({"k": k, "n": i}).to_string());
                bulk.push('\n');
            }
            let (st, r) = http(&s, "POST", "/mr/_bulk?refresh=true", bulk.as_bytes());
            assert_eq!(st, 200, "{r}");
        }
        let del = json!({"query": {"range": {"n": {"gte": 100, "lt": 160}}}});
        let (st, r) = http(
            &s,
            "POST",
            "/mr/_delete_by_query?refresh=true",
            del.to_string().as_bytes(),
        );
        assert_eq!(st, 200, "{r}");
        let runs = crate::exec::clause::MANY_RUNS.load(std::sync::atomic::Ordering::Relaxed);
        for q in [
            json!({"wildcard": {"k": "*x"}}),
            json!({"wildcard": {"k": {"value": "*x*", "case_insensitive": true}}}),
            json!({"regexp": {"k": "v.*x"}}),
            json!({"regexp": {"k": "v[0-9]*(x|y)"}}),
            json!({"bool": {"must": {"wildcard": {"k": "*y"}}, "must_not": {"range": {"n": {"lt": 50}}}}}),
        ] {
            for extra in [
                json!({"size": 10}),
                json!({"size": 5, "track_total_hits": true, "sort": ["_doc"]}),
                json!({"size": 0, "track_total_hits": true}),
                json!({"size": 3, "track_total_hits": 7}),
            ] {
                let mut b = extra.clone();
                b["query"] = q.clone();
                let body = b.to_string();
                let (st_new, new) = http(&s, "POST", "/mr/_search", body.as_bytes());
                let (st_old, old) = with_legacy(true, || http(&s, "POST", "/mr/_search", body.as_bytes()));
                assert_eq!(st_new, 200, "{body}\n{new}");
                assert_eq!(st_new, st_old, "{body}");
                assert_eq!(new["hits"], old["hits"], "{body}");
            }
            let body = json!({"query": q}).to_string();
            let (_, new) = http(&s, "POST", "/mr/_count", body.as_bytes());
            let (_, old) = with_legacy(true, || http(&s, "POST", "/mr/_count", body.as_bytes()));
            assert_eq!(new, old, "{body}");
        }
        assert!(crate::exec::clause::MANY_RUNS.load(std::sync::atomic::Ordering::Relaxed) > runs);
    }

    /// A sort by the field a filter is about passes over the values that filter excludes, and gives the same hits.
    #[test]
    fn a_sort_passes_over_values_that_are_excluded() {
        use crate::oracle::{http, server};
        use serde_json::{json, Value as J};
        let s = server();
        let maps = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {"k": {"type": "keyword"},
            "l": {"type": "long"}, "f": {"type": "double"}, "m": {"type": "keyword"}, "n": {"type": "integer"}}}});
        let (st, r) = http(&s, "PUT", "/gr", maps.to_string().as_bytes());
        assert_eq!(st, 200, "{r}");
        for part in 0..2u32 {
            let mut bulk = String::new();
            for i in part * 6000..(part + 1) * 6000 {
                // (most rows have the first value; some have none; `m` has two)
                let x = if i % 7 < 5 { 0 } else { (i * 31) % 40 };
                let mut d = json!({"n": i, "m": [format!("m{}", x % 4), "m9"]});
                if i % 11 != 0 {
                    d["k"] = json!(if x == 0 { String::new() } else { format!("k{x:02}") });
                    d["l"] = json!(x as i64 - 3);
                    d["f"] = json!([-0.0, 0.0, 1.5, -2.5][(x % 4) as usize]);
                }
                bulk.push_str("{\"index\":{}}\n");
                bulk.push_str(&d.to_string());
                bulk.push('\n');
            }
            let (st, r) = http(&s, "POST", "/gr/_bulk?refresh=true", bulk.as_bytes());
            assert_eq!(st, 200, "{r}");
        }
        let del = json!({"query": {"range": {"n": {"gte": 100, "lt": 400}}}}).to_string();
        http(&s, "POST", "/gr/_delete_by_query?refresh=true", del.as_bytes());
        let passed = &crate::exec::topk::cov::GROUPS_PASSED;
        let before = passed.load(std::sync::atomic::Ordering::Relaxed);
        let not = |q: J| json!({"bool": {"must_not": [q]}});
        let filters = [
            not(json!({"term": {"k": ""}})),
            not(json!({"terms": {"k": ["", "k07", "k39", "zz"]}})),
            not(json!({"term": {"l": -3}})),
            not(json!({"range": {"l": {"lt": 5}}})),
            not(json!({"term": {"f": 0.0}})),
            not(json!({"term": {"f": -0.0}})),
            not(json!({"term": {"m": "m0"}})),
            not(json!({"bool": {"filter": [{"term": {"k": ""}}, {"range": {"n": {"lt": 5000}}}]}})),
            json!({"terms": {"k": ["k07", "k33"]}}),
            json!({"terms": {"m": ["m1", "m3"]}}),
            json!({"constant_score": {"filter": {"terms": {"l": [1, 9, 20]}}}}),
            json!({"bool": {"filter": [{"range": {"n": {"gte": 50}}}, {"wildcard": {"k": "*3"}}],
                "must_not": [{"term": {"k": "k13"}}, {"exists": {"field": "f"}}]}}),
            json!({"bool": {"filter": [{"range": {"n": {"gte": 50}}}], "must_not": [{"prefix": {"k": "k1"}}, {"term": {"k": ""}}]}}),
            json!({"bool": {"should": [{"term": {"k": "k07"}}, {"term": {"n": 9000}}]}}),
        ];
        for (i, q) in filters.iter().enumerate() {
            for by in ["k", "l", "f", "m"] {
                for (j, order) in ["asc", "desc"].iter().enumerate() {
                    for missing in ["_last", "_first"] {
                        let mut b =
                            json!({"size": 12, "query": q, "sort": [{by: {"order": order, "missing": missing}}]});
                        if (i + j) % 2 == 0 {
                            b["sort"].as_array_mut().unwrap().push(json!({"n": "desc"}));
                        }
                        if i % 3 == 0 {
                            b["track_total_hits"] = json!(false);
                        }
                        let body = b.to_string();
                        let (st, new) = http(&s, "POST", "/gr/_search", body.as_bytes());
                        let (_, old) = with_legacy(true, || http(&s, "POST", "/gr/_search", body.as_bytes()));
                        assert_eq!(st, 200, "{body}\n{new}");
                        assert_eq!(new["hits"], old["hits"], "{body}");
                        assert_eq!(new["error"], old["error"], "{body}");
                    }
                }
            }
        }
        let passed = passed.load(std::sync::atomic::Ordering::Relaxed) - before;
        assert!(passed > 10, "{passed}");
    }

    /// Rows that are all equal by the first key are not all held, and a page that starts among the rows without a value
    /// comes to no value of the index.
    #[test]
    fn a_sort_holds_few_equal_rows_and_passes_over_values_before_the_start() {
        use crate::exec::topk::cov::{GROUPS, HELD};
        use crate::oracle::{http, server};
        use serde_json::{json, Value as J};
        let s = server();
        let maps = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {
            "one": {"type": "long"}, "k": {"type": "long"}, "n": {"type": "integer"}}}});
        let (st, r) = http(&s, "PUT", "/eq", maps.to_string().as_bytes());
        assert_eq!(st, 200, "{r}");
        let mut bulk = String::new();
        for i in 0..6000u32 {
            let mut d = json!({"one": 1, "n": (i * 7919) % 6000});
            if i % 3 != 0 {
                d["k"] = json!(i);
            }
            bulk.push_str(&format!("{{\"index\":{{}}}}\n{d}\n"));
        }
        let (st, r) = http(&s, "POST", "/eq/_bulk?refresh=true", bulk.as_bytes());
        assert_eq!(st, 200, "{r}");
        let same = |b: J| {
            let body = b.to_string();
            let (st, new) = http(&s, "POST", "/eq/_search", body.as_bytes());
            assert_eq!(st, 200, "{body}\n{new}");
            let (_, old) = with_legacy(true, || http(&s, "POST", "/eq/_search", body.as_bytes()));
            assert_eq!(new["hits"], old["hits"], "{body}");
            new
        };
        HELD.set(0);
        for order in ["asc", "desc"] {
            for q in [json!({"match_all": {}}), json!({"range": {"n": {"gte": 50}}})] {
                same(json!({"size": 7, "query": q, "sort": [{"one": "asc"}, {"n": order}]}));
            }
        }
        assert!(HELD.get() < 500, "{}", HELD.get());
        let by = json!([{"k": "asc"}, {"n": "asc"}]);
        let first = same(json!({"size": 5, "from": 3998, "sort": by}));
        let after = &first["hits"]["hits"][4]["sort"];
        assert!(first["hits"]["hits"][4]["_source"]["k"].is_null(), "{first}");
        GROUPS.set(0);
        same(json!({"size": 5, "sort": by, "search_after": after, "track_total_hits": false}));
        assert!(GROUPS.get() < 100, "{}", GROUPS.get());
    }

    /// Row windows that stop compiling segments once no later segment can give hits or counts, and shards that
    /// stop counting once the request's shared count passes the limit: random queries of native leaves and
    /// keyword patterns, sizes and `track_total_hits` limits over many small segments give the hits, totals and
    /// max scores of the legacy executor (which reads every segment).
    #[test]
    fn windows_that_stop_early_equal_legacy() {
        use crate::oracle::{http, server};
        use serde_json::{json, Value as J};
        let s = server();
        let body = json!({"settings": {"number_of_shards": 2},
            "mappings": {"properties": {"k": {"type": "keyword"}, "n": {"type": "long"}, "d": {"type": "double"}}}});
        let (st, r) = http(&s, "PUT", "/we", body.to_string().as_bytes());
        assert_eq!(st, 200, "{r}");
        let mut x = 0x0005_DEEC_E66D_u64;
        let mut rnd = move |n: u64| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x % n
        };
        for part in 0..12u64 {
            let mut bulk = String::new();
            for i in 0..(20 + rnd(60)) {
                bulk.push_str("{\"index\":{}}\n");
                let mut d = json!({"n": (part * 100 + i) % 37, "d": (i % 11) as f64 / 4.0});
                if rnd(5) > 0 {
                    d["k"] = json!(format!("k{}", rnd(30)));
                }
                bulk.push_str(&d.to_string());
                bulk.push('\n');
            }
            let (st, r) = http(&s, "POST", "/we/_bulk?refresh=true", bulk.as_bytes());
            assert_eq!(st, 200, "{r}");
        }
        let index = s.cat().write_index("we").expect("index").expect("index");
        for sh in &index.shards {
            assert!(sh.snapshot().segs.len() >= 3, "{}", sh.snapshot().segs.len());
        }
        let stops = || crate::search::WINDOW_STOPS.load(std::sync::atomic::Ordering::Relaxed);
        let stops0 = stops();
        let mut checked = 0;
        for round in 0..600 {
            // (every other request with the segments past a full page counted in parallel, as on large segments)
            crate::search::FORCE_LAZY_PAR.store(round % 2 == 1, std::sync::atomic::Ordering::Relaxed);
            let leaf = |rnd: &mut dyn FnMut(u64) -> u64| -> J {
                match rnd(7) {
                    0 => json!({"term": {"k": format!("k{}", rnd(30))}}),
                    5 => json!({"wildcard": {"k": format!("*{}*", rnd(10))}}),
                    6 => json!({"regexp": {"k": format!("k[0-{}].*", rnd(10))}}),
                    1 => {
                        let vs: Vec<String> = (0..rnd(90) + 1).map(|_| format!("k{}", rnd(40))).collect();
                        json!({"terms": {"k": vs}})
                    }
                    2 => json!({"range": {"n": {"gte": rnd(37), "lt": rnd(40)}}}),
                    3 => json!({"match": {"k": format!("k{}", rnd(30))}}),
                    _ => json!({"match_all": {}}),
                }
            };
            let q = match rnd(4) {
                0 => leaf(&mut rnd),
                1 => json!({"bool": {"filter": [leaf(&mut rnd)], "must_not": [leaf(&mut rnd)]}}),
                2 => json!({"constant_score": {"filter": leaf(&mut rnd), "boost": 2.5}}),
                _ => json!({"bool": {"must": [leaf(&mut rnd)], "filter": [leaf(&mut rnd)]}}),
            };
            let size = [0, 1, 3, 10, 50][rnd(5) as usize];
            let mut b = json!({"query": q, "size": size});
            match rnd(5) {
                0 => b["track_total_hits"] = json!(false),
                1 => b["track_total_hits"] = json!(true),
                2 => b["track_total_hits"] = json!(rnd(120)),
                3 => b["track_total_hits"] = json!(1),
                _ => {}
            }
            if rnd(3) == 0 {
                b["sort"] = json!(["_doc"]);
            }
            if rnd(4) == 0 {
                b["post_filter"] = leaf(&mut rnd);
            }
            // values the field cannot take: the error of every segment, reported whatever is wanted
            if rnd(15) == 0 {
                b["query"] = json!({"bool": {"filter": [b["query"].clone(), {"range": {"n": {"gte": "abc"}}}]}});
            }
            let body = b.to_string();
            let (st_new, new) = http(&s, "POST", "/we/_search", body.as_bytes());
            let (st_old, old) = with_legacy(true, || http(&s, "POST", "/we/_search", body.as_bytes()));
            assert_eq!(st_new, st_old, "{body}\n{new}\n{old}");
            assert_eq!(new["hits"], old["hits"], "{body}");
            checked += (st_new == 200) as u32;
        }
        crate::search::FORCE_LAZY_PAR.store(false, std::sync::atomic::Ordering::Relaxed);
        assert!(checked > 370, "{checked}");
        // nothing wanted at all: the first segment still reports the error every segment gives
        let bad = json!({"query": {"range": {"n": {"gte": "abc"}}}, "size": 0, "track_total_hits": false});
        let (st, r) = http(&s, "POST", "/we/_search", bad.to_string().as_bytes());
        assert_eq!(st, 400, "{r}");
        assert!(stops() > stops0, "no window stopped early");
        let shared = crate::search::SHARED_STOPS.load(std::sync::atomic::Ordering::Relaxed);
        let par = crate::search::PAR_COUNTS.load(std::sync::atomic::Ordering::Relaxed);
        assert!(shared > 0 && par > 0, "shared stops {shared}, parallel counts {par}");
    }
}
