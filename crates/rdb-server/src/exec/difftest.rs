//! Differential tests of the clause executor against the legacy evaluator, on the oracle's generated data
//! (`oracle::Gen::new_ext`: every covered field type, multi-valued fields, nulls, deletes, several segments,
//! merged or not, index-sorted or not, small column blocks) and random query trees (deep `bool`s with
//! `should`, `minimum_should_match`, `must_not`, and leaves with conversion edge cases).
//!
//! For every query, shard and segment: `compile(...)` errs exactly when `ctx.eval` errs (same error);
//! `bitmap(None)` minus deletes equals the legacy matches; windows and candidate sets give the full bitmap
//! restricted; the verifier agrees with the bitmap on every row; `est` bounds the bitmap (equal when exact);
//! `const_score` equals the legacy score of every match bit for bit; `as_key_range` equals its range. Some
//! segments lose their value indexes (`.vx` files) to exercise the fallbacks.

use super::*;
use crate::btree::BTreeMap;
use crate::col::Col;
use crate::index::{Index, SegState, TEST_BLOCK_ROWS};
use crate::multival::MvVals;
use crate::oracle::{self, Gen};
use crate::query::{parse, ShardCtx, Q};
use crate::vix::f64_key;
use rdb_common::sync::Arc;
use rdb_format::ColType;
use roaring::RoaringBitmap;

struct R(u64);
impl R {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        if n == 0 {
            0
        } else {
            self.next() % n
        }
    }
    fn pct(&mut self, p: u64) -> bool {
        self.below(100) < p
    }
}

#[derive(Default)]
struct Cov {
    queries: u64,
    checks: u64,
    errors: u64,
    nonempty: u64,
    consts: u64,
    key_ranges: u64,
    stripped: u64,
    multi_block: u64,
    names: BTreeMap<&'static str, u64>,
}

impl Cov {
    fn report(&self) -> String {
        format!(
            "{} queries, {} segment checks ({} non-empty, {} errors), {} constant scores compared, {} key ranges, \
             {} segments without value indexes, {} multi-block segments, top clauses {:?}",
            self.queries,
            self.checks,
            self.nonempty,
            self.errors,
            self.consts,
            self.key_ranges,
            self.stripped,
            self.multi_block,
            self.names
        )
    }
}

/// Removes the value index files of about half the segments (all shards) and forgets the opened ones.
fn strip_vix(index: &Index, r: &mut R) -> u64 {
    let mut n = 0;
    for sh in &index.shards {
        for st in sh.snapshot().segs.iter() {
            if r.pct(50) {
                continue;
            }
            let seg = &st.seg;
            let cols: Vec<u32> = seg.reader.column_ids().collect();
            for c in cols {
                let p = crate::vixpart::path_of(seg, c);
                if seg.storage().exists(&p).expect("exists") {
                    seg.storage().delete(&p).expect("delete");
                }
            }
            seg.vix_cache.lock().expect("lock").clear();
            n += 1;
        }
    }
    n
}

/// Rows with a value of the column whose key is in `lo..=hi` (from the value index, or from the column and
/// the further values when the segment has none).
fn key_rows(st: &SegState, k: &KeyRange) -> RoaringBitmap {
    let seg = &st.seg;
    let mut out = RoaringBitmap::new();
    if let Some(vx) = seg.vix(k.col).expect("vix") {
        vx.rows(Some(k.lo), Some(k.hi), &mut out).expect("rows");
        return out;
    }
    let Some(col) = Col::open(seg, k.col).expect("col") else {
        return out;
    };
    let mut cur = col.cursor();
    let mv = seg.multi.get(&k.col);
    let vals = mv.map(|m| m.vals());
    let inr = |x: i64| k.lo <= x && x <= k.hi;
    for row in 0..seg.rows {
        let key = match col.ty() {
            ColType::I64 => cur.i64(row).expect("i64"),
            ColType::F64 => cur.f64(row).expect("f64").map(f64_key),
            ColType::Keyword => cur.code(row).expect("code").map(|c| c as i64),
        };
        let Some(key) = key else { continue };
        let mut hit = inr(key);
        if let (Some(m), Some(v)) = (mv, &vals) {
            hit |= m.range(row).any(|i| {
                inr(match v {
                    MvVals::I(p) => p.get(i),
                    MvVals::F(p) => f64_key(p.get(i)),
                    MvVals::K(p) => p.get(i) as i64,
                })
            });
        }
        if hit {
            out.insert(row);
        }
    }
    out
}

fn random_set(r: &mut R, rows: u32, full: &RoaringBitmap, deletes: Option<&RoaringBitmap>) -> RoaringBitmap {
    let mut s = RoaringBitmap::new();
    match r.below(6) {
        0 => {}
        1 => {
            if let Some(d) = deletes {
                s = d.clone();
            }
        }
        2 => {
            // a subset of the matches and some other rows
            for x in full.iter() {
                if r.pct(40) {
                    s.insert(x);
                }
            }
            for _ in 0..r.below(20) {
                s.insert(r.below(rows as u64) as u32);
            }
        }
        3 => {
            // a dense window
            let a = r.below(rows as u64 + 1) as u32;
            let b = a + r.below((rows - a) as u64 + 1) as u32;
            s.insert_range(a..b);
        }
        _ => {
            let p = *[1u64, 5, 20, 60, 95].get(r.below(5) as usize).unwrap_or(&5);
            for x in 0..rows {
                if r.pct(p) {
                    s.insert(x);
                }
            }
        }
    }
    s
}

#[allow(clippy::too_many_arguments)]
fn check_seg(
    leg: &ShardCtx,
    new: &ShardCtx,
    q: &Q,
    st: &SegState,
    scored: bool,
    r: &mut R,
    cov: &mut Cov,
    what: &dyn Fn() -> String,
) {
    cov.checks += 1;
    let a = leg.eval(q, st, scored);
    let b = compile(new, q, st, scored);
    let (res, c) = match (a, b) {
        (Err(x), Err(y)) => {
            assert_eq!(
                (x.status, &x.typ, &x.reason),
                (y.status, &y.typ, &y.reason),
                "different errors\n{}",
                what()
            );
            cov.errors += 1;
            return;
        }
        (Err(x), Ok(c)) => panic!("legacy error {x:?}, executor compiled {}\n{}", c.name(), what()),
        (Ok(_), Err(y)) => panic!("executor error {y:?}, legacy ok\n{}", what()),
        (Ok(a), Ok(b)) => (a, b),
    };
    // (some legacy paths, `nested` among them, leave deleted rows in their result: compare live rows)
    let mut res = res;
    if let Some(d) = &st.deletes {
        res.docs -= &**d;
    }
    *cov.names.entry(c.name()).or_default() += 1;
    let rows = st.seg.rows;
    let ctx = || {
        format!(
            "{}\nclause {}, segment {} ({} rows)",
            what(),
            c.name(),
            st.seg.base,
            rows
        )
    };
    let full = c.bitmap(None).expect("bitmap");
    assert!(full.max().is_none_or(|m| m < rows), "row past the segment\n{}", ctx());
    let mut live = full.clone();
    if let Some(d) = &st.deletes {
        live -= &**d;
    }
    assert_eq!(live, res.docs, "matches differ\n{}", ctx());
    if !live.is_empty() {
        cov.nonempty += 1;
    }
    assert_eq!(
        live_matches(&*c, st, None).expect("live"),
        res.docs,
        "live_matches\n{}",
        ctx()
    );
    // estimate
    let e = c.est();
    assert!(e.rows >= full.len(), "estimate {e:?} below {}\n{}", full.len(), ctx());
    if e.exact {
        assert_eq!(e.rows, full.len(), "exact estimate\n{}", ctx());
    }
    if let Some(n) = exact_live_count(&*c, st).expect("count") {
        assert_eq!(n, res.docs.len(), "exact live count\n{}", ctx());
    }
    // verifier on every row
    if let Some(mut v) = c.verifier() {
        for row in 0..rows {
            assert_eq!(
                v.matches(row).expect("verify"),
                full.contains(row),
                "verifier row {row}\n{}",
                ctx()
            );
        }
    }
    // windows
    for _ in 0..3 {
        let a = r.below(rows as u64 + 1) as u32;
        let b = a + r.below((rows - a) as u64 + 50) as u32;
        let got = c.bitmap(Some(&Within::Rows(a..b))).expect("window");
        let mut want = full.clone();
        want.remove_range(..a);
        want.remove_range(b..);
        assert_eq!(got, want, "window {a}..{b}\n{}", ctx());
        let mut lw = want;
        if let Some(d) = &st.deletes {
            lw -= &**d;
        }
        assert_eq!(
            live_matches(&*c, st, Some(&Within::Rows(a..b))).expect("live"),
            lw,
            "live window\n{}",
            ctx()
        );
    }
    // row-window scans (`window::Matches`, whose small leads are materialized lazily): the first live rows at or
    // after a start row and the count, twice over one `Matches` (the second scan reads what the first kept)
    {
        use super::window::{Count, Matches};
        let n = res.docs.len();
        let m = Matches::new(vec![&*c], st).expect("matches");
        for _ in 0..2 {
            let from = r.below(rows as u64 + 1) as u32;
            // (who only counts asks for no row)
            let need = if r.pct(40) { 0 } else { r.below(20) as usize };
            let count = match r.below(3) {
                0 => Count::Skip,
                1 => Count::Upto(r.below(n + 2)),
                _ => Count::Exact,
            };
            let sc = m.scan(from, need, count).expect("scan");
            let want: Vec<u32> = res.docs.range(from..).take(need).collect();
            assert_eq!(sc.rows, want, "scan from {from} need {need} {count:?}\n{}", ctx());
            match count {
                Count::Exact => assert_eq!(sc.counted, n, "scan count\n{}", ctx()),
                Count::Upto(l) => {
                    assert_eq!(sc.over, n > l, "scan over {l}\n{}", ctx());
                    if !sc.over {
                        assert_eq!(sc.counted, n, "scan count up to {l}\n{}", ctx());
                    }
                }
                Count::Skip => {}
            }
        }
        assert_eq!(m.any().expect("any"), n > 0, "any\n{}", ctx());
        assert_eq!(m.all().expect("all"), res.docs, "all\n{}", ctx());
    }
    // candidate sets
    for _ in 0..3 {
        let s = random_set(r, rows, &full, st.deletes.as_deref());
        let got = c.bitmap(Some(&Within::Set(&s))).expect("set");
        assert_eq!(got, &full & &s, "set of {} rows\n{}", s.len(), ctx());
        // the verifier's answer for a whole set, when it has one
        if let Some(mut v) = c.verifier() {
            if let Some(m) = v.matches_of(&s).expect("matches_of") {
                assert_eq!(m, &full & &s, "verifier set of {} rows\n{}", s.len(), ctx());
            }
        }
    }
    // row-window scans: first rows after a start and counts, materialized or window by window
    {
        let live = live_matches(&*c, st, None).expect("live");
        let m = window::Matches::new(vec![&*c], st).expect("matches");
        for _ in 0..3 {
            let from = r.below(rows as u64 + 1) as u32;
            // (who only counts asks for no row)
            let need = if r.pct(40) { 0 } else { r.below(20) as usize };
            let (count, limit) = match r.below(3) {
                0 => (window::Count::Skip, None),
                1 => (window::Count::Exact, None),
                _ => {
                    let l = r.below(live.len() + 2);
                    (window::Count::Upto(l), Some(l))
                }
            };
            let sc = m.scan(from, need, count).expect("scan");
            let want: Vec<u32> = live.range(from..).take(need).collect();
            assert_eq!(sc.rows, want, "scan rows from {from} need {need}\n{}", ctx());
            match (count, limit) {
                (window::Count::Exact, _) => assert_eq!(sc.counted, live.len(), "scan count\n{}", ctx()),
                (_, Some(l)) => {
                    assert_eq!(sc.over, live.len() > l, "scan over {l}\n{}", ctx());
                    if !sc.over {
                        assert_eq!(sc.counted, live.len(), "scan count up to {l}\n{}", ctx());
                    }
                }
                _ => {}
            }
            if sc.any {
                assert!(!live.is_empty(), "scan any\n{}", ctx());
            }
        }
    }
    // constant scores
    if let (Some(x), Some(sc)) = (c.const_score(), &res.scores) {
        for d in &res.docs {
            assert_eq!(
                sc[d as usize].to_bits(),
                x.to_bits(),
                "score of row {d}: {} vs {x}\n{}",
                sc[d as usize],
                ctx()
            );
        }
        cov.consts += 1;
    }
    // key ranges
    if let Some(k) = c.as_key_range() {
        assert_eq!(key_rows(st, &k), full, "key range {k:?}\n{}", ctx());
        cov.key_ranges += 1;
    }
}

/// One seed: a generated index, then `queries` random query trees checked on every segment.
fn run_seed(seed: u64, queries: u64, max_docs: u64, cov: &mut Cov) {
    let mut r = R(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut g = Gen::new_ext(seed);
    let schema = g.gen_mapping();
    let steps = g.gen_docs(max_docs);
    let storage: Arc<dyn rdb_format::storage::Storage> = Arc::new(rdb_format::storage::MemStorage::new());
    let s = oracle::server_on(storage.clone());
    let block = [16u32, 32, 64, 8192][r.below(4) as usize];
    let key = Arc::as_ptr(&storage) as *const () as usize;
    TEST_BLOCK_ROWS.lock().expect("lock").push((key, block));
    oracle::load(&s, &schema, &steps);
    TEST_BLOCK_ROWS.lock().expect("lock").retain(|(k, _)| *k != key);
    let index: Arc<Index> = s.cat().write_index(oracle::INDEX).expect("index").expect("index");
    if r.pct(40) {
        cov.stripped += strip_vix(&index, &mut r);
    }
    for sh in &index.shards {
        cov.multi_block += sh
            .snapshot()
            .segs
            .iter()
            .filter(|st| st.seg.rows as usize > st.seg.reader.block_rows())
            .count() as u64;
    }
    let mapping = index.mapping().clone();
    let snaps: Vec<_> = index.shards.iter().map(|sh| sh.snapshot()).collect();
    for _ in 0..queries {
        let depth = r.below(5) as u32;
        let body = g.gen_query(depth);
        let Ok(q) = parse(&body) else { continue };
        cov.queries += 1;
        let scores = r.pct(70);
        let scored = r.pct(80);
        for (si, snap) in snaps.iter().enumerate() {
            // separate contexts: the executor must find its keyword statistics itself
            let leg = ShardCtx::new(&index, snap, &mapping, scores);
            let new = ShardCtx::new(&index, snap, &mapping, scores);
            for st in snap.segs.iter() {
                let what = || {
                    format!(
                        "seed {seed}, shard {si}, scores {scores}, scored {scored}\nmapping {}\nquery {body}",
                        schema.create_body()
                    )
                };
                check_seg(&leg, &new, &q, st, scored, &mut r, cov, &what);
            }
        }
    }
}

fn seeds_from_env(default: &[u64]) -> Vec<u64> {
    match std::env::var("EXEC_SEEDS") {
        Ok(s) => s.split(',').filter_map(|x| x.trim().parse().ok()).collect(),
        Err(_) => default.to_vec(),
    }
}

#[test]
fn clauses_equal_legacy() {
    let t = std::time::Instant::now();
    let mut cov = Cov::default();
    let seeds = seeds_from_env(&(1..=20).collect::<Vec<u64>>());
    for &seed in &seeds {
        run_seed(seed, 520, 1500, &mut cov);
    }
    eprintln!(
        "clauses_equal_legacy: {:.1} s, {}",
        t.elapsed().as_secs_f64(),
        cov.report()
    );
    assert!(cov.queries >= 500 * seeds.len() as u64, "{}", cov.report());
    assert!(cov.nonempty * 3 >= cov.checks, "too few matches: {}", cov.report());
    assert!(
        cov.consts * 10 >= cov.checks,
        "too few scores compared: {}",
        cov.report()
    );
    assert!(
        cov.stripped > 0 && cov.multi_block > 0 && cov.key_ranges > 0,
        "{}",
        cov.report()
    );
    for name in [
        "term",
        "terms",
        "range",
        "exists",
        "ids",
        "bool",
        "constant_score",
        "match_all",
        "text_term",
        "legacy",
    ] {
        assert!(
            cov.names.get(name).is_some_and(|n| *n > 0),
            "no {name}: {}",
            cov.report()
        );
    }
}

/// `EXEC_SEEDS=1,2,3` (default: 16 seeds from the clock), `EXEC_QUERIES` per seed (default 3000).
/// `cargo test -p rdb-server clauses_equal_legacy_long -- --ignored --nocapture`
#[test]
#[ignore]
fn clauses_equal_legacy_long() {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let seeds = seeds_from_env(&(0..16).map(|i| now.wrapping_add(i * 7919)).collect::<Vec<u64>>());
    let queries = std::env::var("EXEC_QUERIES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3000);
    eprintln!("seeds {seeds:?}");
    let mut cov = Cov::default();
    for &seed in &seeds {
        run_seed(seed, queries, 3000, &mut cov);
    }
    eprintln!("{}", cov.report());
}
