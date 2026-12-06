//! Block-mode collection of aggregations (plan stage 5): instead of one call per matching row into the
//! legacy collector ([`collect_one`]) over whole decoded columns (`Dv`), a root aggregation is compiled per
//! segment into a plan that walks the selection block by block (the column blocks of the segment, 8192 rows),
//! decodes each column it needs once per block, turns the bucket key of every selected row into a dense
//! ordinal, and accumulates into tables indexed by that ordinal. The states it leaves are the legacy ones
//! ([`St`], [`Met`], [`Bucket`]), so `finish_shard`, `merge_state` and `reduce` are unchanged, and a segment
//! may be collected either way: whatever this module does not cover (see [`plan`]) stays on the legacy
//! collector for that segment, and `RYNTAR_LEGACY_EXEC=1` (`ctx.new_exec` off) keeps every segment there, so
//! the oracle compares the two.
//!
//! # Exactness
//!
//! Results are those of row-by-row collection bit for bit:
//! - every bucket sees its rows in row order, segment after segment, so a compensated sum over doubles adds
//!   the same values in the same order (a bucket's state is carried into the segment's table before its
//!   first row and written back after the last: [`Acc::Float`]);
//! - integer columns sum in `i64` and reach the compensated sum as one addition per bucket and segment
//!   ([`Acc::Int`]). That is the same number: while every partial sum stays within ±2^53 each addition of
//!   the row-by-row path is exact (and its compensation stays 0), and so is the one addition here. The bound
//!   is checked against the bucket's state before the table is written back; when it does not hold, the
//!   segment is collected again with the row-by-row arithmetic (nothing was written);
//! - block statistics (`BlockMeta`: min, max, sum, nulls) stand for the rows only where that is exact: a
//!   block whose values all fall into one bucket gives its rows to that bucket without decoding the key, and
//!   a whole block without nulls gives its integer sum, min and max; double sums are never taken from them;
//! - minimum and maximum: of integers, the `f64` of the smallest is the smallest `f64`; of doubles, the
//!   values are folded in row order as before;
//! - buckets are created where a row falls into them and nowhere else, with their keys computed by the
//!   legacy expressions (a histogram key is `floor((v - offset) / interval) * interval + offset`, or
//!   `month_floor`, of the value on the wall clock of the zone).
//!
//! # Parallel collection (task 5.3)
//!
//! A table whose accumulators are all order-free (counts, integer sums, minima and maxima, cardinality
//! sets) is collected over parts of a large segment in parallel; the parts' tables add up exactly and are
//! written back in segment order. Tables continuing a double sum run one after the other.
//!
//! # What is covered
//!
//! Root aggregations `terms` (keyword, numbers, dates, booleans), `histogram`, `date_histogram` (fixed and
//! calendar intervals, time zones), `range`, `date_range`, `filter`, `filters`, with sub-aggregations `min`,
//! `max`, `sum`, `avg`, `stats`, `value_count`, `cardinality`, bucket aggregations of those kinds below each
//! other ([`Tree`]: rows grouped by bucket per block), `nested` at the root over such a tree (run on the
//! table of nested objects, every object of a selected document selected), `auto_date_histogram` at the
//! root without sub-aggregations, and the metrics alone at the root. Not covered (legacy collector): scripts,
//! runtime fields, multi-valued columns in the segment, `missing` on a cardinality, ip/version/range/geo
//! fields, `terms` with `min_doc_count: 0` anywhere in the request, `top_hits`, percentiles, extended stats,
//! composite, the aggregations of `ext` other than `auto_date_histogram`, `reverse_nested`, `global`.

use super::*;
use crate::col::Col;
use crate::index::Seg;
use cdb_format::ColType;
use rustc_hash::{FxHashMap, FxHashSet};
use std::ops::Range;

/// Below this magnitude every integer is a double, and sums of such integers are exact.
const EXACT: f64 = 9_007_199_254_740_992.0;
/// No ordinal: the row falls into no bucket.
const NONE: u32 = u32::MAX;
/// At most this many ordinals per table (dense tables are allocated per segment and part).
const MAX_ORDS: u64 = 1 << 22;
/// A segment is cut into parts of at least this many blocks for parallel collection (tests: small
/// segments of small blocks get parts too).
#[cfg(not(test))]
const PART_BLOCKS: usize = 16;
#[cfg(test)]
const PART_BLOCKS: usize = 2;

#[cfg(test)]
pub(crate) mod cov {
    use std::sync::atomic::{AtomicU64, Ordering};
    pub static TABLES: AtomicU64 = AtomicU64::new(0);
    pub static TABLES_PAR: AtomicU64 = AtomicU64::new(0);
    pub static TREES: AtomicU64 = AtomicU64::new(0);
    pub static NESTED: AtomicU64 = AtomicU64::new(0);
    pub static AUTO: AtomicU64 = AtomicU64::new(0);
    pub static LEGACY: AtomicU64 = AtomicU64::new(0);
    pub static ONE_BUCKET_BLOCKS: AtomicU64 = AtomicU64::new(0);
    pub static META_METRICS: AtomicU64 = AtomicU64::new(0);
    pub static INT_SUMS: AtomicU64 = AtomicU64::new(0);
    pub static INT_RETRIES: AtomicU64 = AtomicU64::new(0);
    pub static FLOAT_SUMS: AtomicU64 = AtomicU64::new(0);
    pub static PIECES: AtomicU64 = AtomicU64::new(0);
    pub static VIX_COUNTS: AtomicU64 = AtomicU64::new(0);
    pub fn bump(c: &AtomicU64) {
        c.fetch_add(1, Ordering::Relaxed);
    }
    pub fn report() -> String {
        let g = |c: &AtomicU64| c.load(Ordering::Relaxed);
        format!(
            "block aggs: {} tables ({} in parallel parts), {} trees, {} nested, {} auto, {} left to legacy; \
             {} one-bucket blocks, {} metric blocks from statistics, {} integer sums ({} retried), {} double sums, \
             {} piecewise keys, {} histograms counted on the value index",
            g(&TABLES),
            g(&TABLES_PAR),
            g(&TREES),
            g(&NESTED),
            g(&AUTO),
            g(&LEGACY),
            g(&ONE_BUCKET_BLOCKS),
            g(&META_METRICS),
            g(&INT_SUMS),
            g(&INT_RETRIES),
            g(&FLOAT_SUMS),
            g(&PIECES),
            g(&VIX_COUNTS)
        )
    }
}

macro_rules! bump {
    ($c:ident) => {
        #[cfg(test)]
        cov::bump(&cov::$c);
    };
}

fn internal(msg: &str) -> EsError {
    EsError::new(500, "exception", format!("block aggregation: {msg}"))
}

// ------------------------------------------------------------------ entry

/// A root aggregation compiled for one segment ([`plan_root`]), to be collected by [`run_root`].
pub(super) struct Planned<'a>(Plan<'a>);

/// The block-mode plan of the root aggregation `d` in one segment, `None` when block mode does not cover it
/// there (the caller collects it the legacy way). Nothing is collected yet: errors of the plan are the
/// legacy preparation's (a filter's query, a nested path).
pub(super) fn plan_root<'a>(d: &AggDef, ctx: &ShardCtx<'a>, st: &SegState) -> EsResult<Option<Planned<'a>>> {
    let p = plan(d, ctx, st, true)?;
    if p.is_none() {
        bump!(LEGACY);
    }
    Ok(p.map(Planned))
}

/// Collects the selected rows `docs` of the segment into the root's state `s`.
pub(super) fn run_root(
    p: Planned<'_>,
    d: &AggDef,
    s: &mut St,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    docs: &RoaringBitmap,
    kr: Option<crate::exec::KeyRange>,
) -> EsResult<()> {
    run(p.0, d, s, ctx, st, docs, kr)
}

/// A root aggregation compiled for one segment.
enum Plan<'a> {
    Table(Table),
    Tree(Tree),
    Nested(Box<NestedPlan<'a>>),
    Auto(AutoPlan),
}

/// `kr`: the query of the segment is exactly this key range (see [`vix_counts`]).
fn run(
    p: Plan,
    d: &AggDef,
    s: &mut St,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    docs: &RoaringBitmap,
    kr: Option<crate::exec::KeyRange>,
) -> EsResult<()> {
    if docs.is_empty() {
        return Ok(());
    }
    let geo = Geo::of(&st.seg);
    match p {
        Plan::Table(mut t) => {
            if vix_counts(&mut t, st, docs, kr)? {
                bump!(VIX_COUNTS);
                return t.write(d, s);
            }
            run_table(t, d, s, ctx, st, docs, &geo)
        }
        Plan::Tree(mut t) => {
            bump!(TREES);
            let mut sc = Scratch::default();
            walk(docs, &geo, 0..geo.blocks, &mut |b, sel| t.collect(d, s, b, sel, &geo, &mut sc))
        }
        Plan::Nested(n) => n.run(d, s, docs, st.seg.rows),
        Plan::Auto(a) => a.run(d, s, docs, &geo),
    }
}

/// Compiles a root aggregation (`root`; below a `nested` aggregation its sub-aggregations compile as roots
/// of the table of objects too) for a segment, `None` when block mode does not cover it there.
fn plan<'a>(d: &AggDef, ctx: &ShardCtx<'a>, st: &SegState, root: bool) -> EsResult<Option<Plan<'a>>> {
    if let (Kind::Nested { path }, true) = (&d.kind, root) {
        return NestedPlan::compile(d, path, ctx, st);
    }
    if !d.subs.is_empty() && d.subs.iter().any(|s| !leaf_or_bucket(s)) {
        return Ok(None);
    }
    match &d.kind {
        Kind::X(x) => match &**x {
            ext::XDef::AutoDate(def) if root && d.subs.is_empty() && !def.many => AutoPlan::compile(def, ctx, st),
            _ => Ok(None),
        },
        _ if is_leaf(d) => {
            let Some(acc) = Acc::compile(d, ctx, st)? else { return Ok(None) };
            Ok(Some(Plan::Table(Table::new(None, vec![acc], 1))))
        }
        _ => {
            let Some(keyer) = Keyer::compile(d, ctx, st)? else { return Ok(None) };
            if d.subs.iter().all(is_leaf) {
                let mut accs = Vec::with_capacity(d.subs.len());
                for sd in &d.subs {
                    match Acc::compile(sd, ctx, st)? {
                        Some(a) => accs.push(a),
                        None => return Ok(None),
                    }
                }
                let n = keyer.ords();
                return Ok(Some(Plan::Table(Table::new(Some(keyer), accs, n))));
            }
            Ok(Tree::compile_with(d, keyer, ctx, st)?.map(Plan::Tree))
        }
    }
}

/// A metric (or a pipeline, collected later) that can be a leaf of a plan.
fn is_leaf(d: &AggDef) -> bool {
    d.subs.is_empty()
        && (is_pipeline(&d.kind)
            || matches!(
                d.kind,
                Kind::Metric { .. } | Kind::Cardinality { missing: None, .. } | Kind::Missing { never: true, .. }
            ))
}

/// A node a tree can hold: a leaf, or a bucket aggregation of the covered kinds.
fn leaf_or_bucket(d: &AggDef) -> bool {
    is_leaf(d)
        || matches!(
            d.kind,
            Kind::Terms { .. } | Kind::Histogram { .. } | Kind::Range { .. } | Kind::Filter(_) | Kind::Filters { .. }
        )
}

/// A field block mode reads: mapped, a plain column of its type (no runtime field, no metafield, no
/// field the legacy preparation treats specially or refuses), single-valued in the segment.
fn field<'a>(ctx: &'a ShardCtx<'_>, st: &SegState, name: &str) -> EsResult<Option<(&'a FieldDef, Col)>> {
    if ctx.runtime_field(name).is_some()
        || matches!(name, "_index" | "_id" | "_ignored")
        || name == crate::joinagg::ID_FIELD
    {
        return Ok(None);
    }
    let Some(f) = ctx.mapping.get(name) else { return Ok(None) };
    if f.ty.is_text()
        || matches!(f.declared.as_deref(), Some("histogram" | "rank_feature" | "rank_features"))
        || matches!(
            f.ty,
            FType::Ip | FType::Version | FType::Range(_) | FType::DenseVector(_) | FType::GeoPoint | FType::GeoShape
        )
        || st.seg.multi.contains_key(&f.col)
    {
        return Ok(None);
    }
    let Some(col) = Col::open(&st.seg, f.col)? else { return Ok(None) };
    let ok = match col.ty() {
        ColType::Keyword => matches!(f.ty, FType::Keyword { .. }),
        ColType::I64 | ColType::F64 => {
            f.ty.is_numeric() || matches!(f.ty, FType::Date { .. } | FType::Boolean)
        }
        #[allow(unreachable_patterns)]
        _ => false,
    };
    Ok(ok.then_some((f, col)))
}

// ------------------------------------------------------------------ blocks and selections

/// Block layout of a segment.
struct Geo {
    br: usize,
    rows: u32,
    blocks: usize,
}

impl Geo {
    fn of(seg: &Seg) -> Geo {
        let br = seg.reader.block_rows().max(1);
        Geo {
            br,
            rows: seg.rows,
            blocks: (seg.rows as usize).div_ceil(br),
        }
    }
    fn span(&self, b: usize) -> (u32, u32) {
        let lo = (b * self.br) as u32;
        (lo, ((b + 1) * self.br).min(self.rows as usize) as u32)
    }
}

/// The selected rows of one block: offsets from the block's first row, ascending; `all`: every row of the
/// block is selected.
#[derive(Clone, Copy)]
struct Sel<'a> {
    rows: &'a [u32],
    all: bool,
}

/// `f(block, selection)` for every block of `blocks` with selected rows, in order. A block's selection is
/// counted from the bitmap's containers; only a partly selected block lists its rows.
fn walk(
    docs: &RoaringBitmap,
    geo: &Geo,
    blocks: Range<usize>,
    f: &mut dyn FnMut(usize, Sel) -> EsResult<()>,
) -> EsResult<()> {
    let iota: Vec<u32> = (0..geo.br as u32).collect();
    let mut buf: Vec<u32> = Vec::with_capacity(geo.br);
    let mut b = blocks.start;
    while b < blocks.end {
        let (lo, hi) = geo.span(b);
        let n = docs.range_cardinality(lo..hi);
        if n == 0 {
            // on to the block of the next selected row
            match docs.range(hi..).next() {
                Some(r) => b = (r as usize / geo.br).max(b + 1),
                None => break,
            }
            continue;
        }
        if n == (hi - lo) as u64 {
            f(b, Sel {
                rows: &iota[..(hi - lo) as usize],
                all: true,
            })?;
        } else {
            buf.clear();
            buf.extend(docs.range(lo..hi).map(|r| r - lo));
            f(b, Sel { rows: &buf, all: false })?;
        }
        b += 1;
    }
    Ok(())
}

// ------------------------------------------------------------------ columns

#[derive(Clone, Copy, PartialEq)]
enum As {
    I,
    F,
    C,
    /// validity only
    V,
}

/// One column of the segment, decoded one block at a time into buffers kept across blocks.
struct Reader {
    col: Col,
    seg: Arc<Seg>,
    want: As,
    at: usize,
    i: Vec<i64>,
    f: Vec<f64>,
    c: Vec<u32>,
    valid: Vec<u64>,
}

impl Reader {
    fn new(col: Col, seg: &Arc<Seg>, want: As) -> Reader {
        Reader {
            col,
            seg: seg.clone(),
            want,
            at: usize::MAX,
            i: Vec::new(),
            f: Vec::new(),
            c: Vec::new(),
            valid: Vec::new(),
        }
    }
    /// The same column with buffers of its own (for a part collected on another thread).
    fn fresh(&self) -> EsResult<Reader> {
        let col = Col::open(&self.seg, self.col.id())?.ok_or_else(|| internal("column vanished"))?;
        Ok(Reader::new(col, &self.seg, self.want))
    }
    fn meta(&self, b: usize) -> &cdb_format::segment::BlockMeta {
        self.col.block_meta(b)
    }
    /// Block `b` has no value at all.
    fn empty(&self, b: usize) -> bool {
        self.col.block_meta(b).null_count as usize >= self.col.rows_in_block(b)
    }
    fn load(&mut self, b: usize) -> EsResult<()> {
        if self.at != b {
            match self.want {
                As::I => self.col.decode_i64(b, &mut self.i, &mut self.valid)?,
                As::F => self.col.decode_f64(b, &mut self.f, &mut self.valid)?,
                As::C => self.col.decode_codes(b, &mut self.c, &mut self.valid)?,
                As::V => self.col.validity(b, &mut self.valid)?,
            }
            self.at = b;
        }
        Ok(())
    }
    #[inline(always)]
    fn ok(&self, r: u32) -> bool {
        (self.valid[(r >> 6) as usize] >> (r & 63)) & 1 == 1
    }
    /// Smallest and largest value of the segment's column as `f64` (block statistics), and whether a block
    /// has a NaN. `None`: no value at all.
    fn range_f64(&self) -> (Option<(f64, f64)>, bool) {
        let (mut lo, mut hi, mut nan, mut any) = (f64::INFINITY, f64::NEG_INFINITY, false, false);
        for b in 0..self.col.blocks() {
            let m = self.meta(b);
            nan |= m.has_nan;
            if m.has_minmax {
                any = true;
                let (a, z) = self.meta_f64(b);
                lo = lo.min(a);
                hi = hi.max(z);
            }
        }
        (any.then_some((lo, hi)), nan)
    }
    /// Smallest and largest value of an integer column (block statistics).
    fn range_i64(&self) -> Option<(i64, i64)> {
        let (mut lo, mut hi, mut any) = (i64::MAX, i64::MIN, false);
        for b in 0..self.col.blocks() {
            let m = self.meta(b);
            if m.has_minmax {
                any = true;
                lo = lo.min(m.min as i64);
                hi = hi.max(m.max as i64);
            }
        }
        any.then_some((lo, hi))
    }
    /// Block `b`'s min and max as the `f64` the legacy collector reads (integers converted).
    fn meta_f64(&self, b: usize) -> (f64, f64) {
        let m = self.meta(b);
        match self.col.ty() {
            ColType::F64 => (f64::from_bits(m.min), f64::from_bits(m.max)),
            _ => (m.min as i64 as f64, m.max as i64 as f64),
        }
    }
}

// ------------------------------------------------------------------ bucket keys

/// How the rows of a block fall into buckets.
enum Assign {
    /// no row of the selection has a bucket
    Nothing,
    /// every selected row falls into this bucket
    One(u32),
    /// row `i` of the selection falls into `Scratch::ords[i]` (`NONE`: none)
    Rows,
    /// a row may fall into several buckets: `Scratch::groups` (bucket, rows in `Scratch::grows`, all rows of
    /// the block)
    Groups,
}

#[derive(Default)]
struct Scratch {
    ords: Vec<u32>,
    groups: Vec<(u32, Range<usize>, bool)>,
    grows: Vec<u32>,
    pairs: Vec<u64>,
}

/// The key of a bucket in the state it is written back to.
enum GKey {
    T(TKey),
    H(i64),
    I(usize),
}

/// Bucket ordinals of the rows of a segment.
enum Keyer {
    /// keyword `terms`: the dictionary code; rows without a value go to `missing` (`NONE`: nowhere)
    Code {
        r: Reader,
        missing: u32,
        missing_key: Option<TKey>,
    },
    /// `terms` over numbers: ordinals in the order the values are met
    Num {
        r: Reader,
        float: bool,
        map: FxHashMap<u64, u32>,
        keys: Vec<TKey>,
        missing: u32,
        last: (u64, u32),
    },
    /// histogram with a fixed interval and no zone: `floor((v - offset) / interval) - qmin`
    Fixed {
        r: Reader,
        interval: f64,
        offset: f64,
        qmin: i64,
        n: u32,
    },
    /// date histogram with a calendar interval or a zone: the segment's range cut into pieces of one key
    Pieces { r: Reader, p: Arc<Pieces>, last: usize },
    Range {
        r: Reader,
        ranges: Arc<Vec<(Option<f64>, Option<f64>)>>,
    },
    Filters { docs: Arc<Vec<RoaringBitmap>>, single: bool },
}

impl Keyer {
    fn compile(d: &AggDef, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Option<Keyer>> {
        match &d.kind {
            Kind::Terms { field: name, missing, .. } => {
                let Some((f, col)) = field(ctx, st, name)? else { return Ok(None) };
                // the key of the documents without a value, as the legacy collector makes it
                let mkey = missing.as_ref().map(|m| match (m, &f.ty) {
                    (J::String(s), _) => TKey::S(Arc::from(s.as_str())),
                    (J::Number(n), t) if t.is_float() => TKey::F(n.as_f64().unwrap_or(0.0).to_bits()),
                    (J::Number(n), _) => TKey::I(n.as_i64().unwrap_or(0)),
                    (other, _) => TKey::S(Arc::from(other.to_string())),
                });
                if col.ty() == ColType::Keyword {
                    let n = col.dict().len();
                    let (missing, missing_key) = match &mkey {
                        None => (NONE, None),
                        Some(TKey::S(s)) => match col.dict().lookup(s.as_bytes())? {
                            Some(c) => (c, None),
                            None => (n, mkey.clone()),
                        },
                        Some(_) => (n, mkey.clone()),
                    };
                    return Ok(Some(Keyer::Code {
                        r: Reader::new(col, &st.seg, As::C),
                        missing,
                        missing_key,
                    }));
                }
                let float = col.ty() == ColType::F64;
                let r = Reader::new(col, &st.seg, if float { As::F } else { As::I });
                let mut k = Keyer::Num {
                    r,
                    float,
                    map: FxHashMap::default(),
                    keys: Vec::new(),
                    missing: NONE,
                    last: (0, NONE),
                };
                if let (Keyer::Num { map, keys, missing, .. }, Some(mk)) = (&mut k, mkey) {
                    // a key of the column's own kind shares the ordinal of that value
                    let bits = match (&mk, float) {
                        (TKey::F(b), true) => Some(*b),
                        (TKey::I(i), false) => Some(*i as u64),
                        _ => None,
                    };
                    *missing = keys.len() as u32;
                    if let Some(bits) = bits {
                        map.insert(bits, *missing);
                    }
                    keys.push(mk);
                }
                Ok(Some(k))
            }
            Kind::Histogram {
                field: name,
                interval,
                offset,
                months,
                zone,
                hard_bounds,
                ..
            } => {
                if *hard_bounds != (None, None) {
                    return Ok(None);
                }
                let Some((_, col)) = field(ctx, st, name)? else { return Ok(None) };
                if col.ty() == ColType::Keyword {
                    return Ok(None);
                }
                if *months == 0 && zone.is_none() {
                    let r = Reader::new(col, &st.seg, As::F);
                    let (range, nan) = r.range_f64();
                    let Some((lo, hi)) = range else { return Ok(None) };
                    if nan || !lo.is_finite() || !hi.is_finite() {
                        return Ok(None);
                    }
                    let q = |v: f64| ((v - offset) / interval).floor();
                    let (qa, qz) = (q(lo), q(hi));
                    if !(qa.abs() < EXACT && qz.abs() < EXACT) {
                        return Ok(None);
                    }
                    let n = (qz - qa) as u64 + 1;
                    if n > MAX_ORDS.min(st.seg.rows as u64 * 4 + 1024) {
                        return Ok(None);
                    }
                    // the keys of the ordinals must be distinct (they are unless the interval is lost in the
                    // magnitude of the values)
                    let key = |o: u64| (qa + o as f64) * interval + offset;
                    if (1..n).any(|o| key(o) <= key(o - 1)) {
                        return Ok(None);
                    }
                    return Ok(Some(Keyer::Fixed {
                        r,
                        interval: *interval,
                        offset: *offset,
                        qmin: qa as i64,
                        n: n as u32,
                    }));
                }
                if col.ty() != ColType::I64 {
                    return Ok(None);
                }
                let r = Reader::new(col, &st.seg, As::I);
                let Some((lo, hi)) = r.range_i64() else { return Ok(None) };
                let key = HistKey {
                    interval: *interval,
                    offset: *offset,
                    months: *months,
                    zone: zone.clone(),
                };
                let cap = (MAX_ORDS as usize).min(st.seg.rows as usize * 4 + 1024);
                let Some(p) = Pieces::build(&key, lo, hi, cap) else { return Ok(None) };
                bump!(PIECES);
                Ok(Some(Keyer::Pieces {
                    r,
                    p: Arc::new(p),
                    last: 0,
                }))
            }
            Kind::Range { field: name, ranges, .. } => {
                let Some((_, col)) = field(ctx, st, name)? else { return Ok(None) };
                if col.ty() == ColType::Keyword {
                    return Ok(None);
                }
                Ok(Some(Keyer::Range {
                    r: Reader::new(col, &st.seg, As::F),
                    ranges: Arc::new(ranges.iter().map(|(_, a, z)| (*a, *z)).collect()),
                }))
            }
            Kind::Filter(q) => Ok(Some(Keyer::Filters {
                docs: Arc::new(vec![crate::exec::filter_docs(ctx, q, st)?]),
                single: true,
            })),
            Kind::Filters { named, .. } => Ok(Some(Keyer::Filters {
                docs: Arc::new(
                    named
                        .iter()
                        .map(|(_, q)| crate::exec::filter_docs(ctx, q, st))
                        .collect::<EsResult<_>>()?,
                ),
                single: false,
            })),
            _ => Ok(None),
        }
    }

    /// The same keys with buffers of its own (for a part collected on another thread); `None` for keys
    /// given in the order values are met, whose ordinals would differ between parts.
    fn fresh(&self) -> EsResult<Option<Keyer>> {
        Ok(Some(match self {
            Keyer::Code { r, missing, missing_key } => Keyer::Code {
                r: r.fresh()?,
                missing: *missing,
                missing_key: missing_key.clone(),
            },
            Keyer::Num { .. } => return Ok(None),
            Keyer::Fixed {
                r,
                interval,
                offset,
                qmin,
                n,
            } => Keyer::Fixed {
                r: r.fresh()?,
                interval: *interval,
                offset: *offset,
                qmin: *qmin,
                n: *n,
            },
            Keyer::Pieces { r, p, .. } => Keyer::Pieces {
                r: r.fresh()?,
                p: p.clone(),
                last: 0,
            },
            Keyer::Range { r, ranges } => Keyer::Range {
                r: r.fresh()?,
                ranges: ranges.clone(),
            },
            Keyer::Filters { docs, single } => Keyer::Filters {
                docs: docs.clone(),
                single: *single,
            },
        }))
    }

    /// Number of ordinals (an upper bound for keys met as they come).
    fn ords(&self) -> usize {
        match self {
            Keyer::Code { r, missing_key, .. } => r.col.dict().len() as usize + missing_key.is_some() as usize,
            Keyer::Num { .. } => 0,
            Keyer::Fixed { n, .. } => *n as usize,
            Keyer::Pieces { p, .. } => p.keys.len(),
            Keyer::Range { ranges, .. } => ranges.len(),
            Keyer::Filters { docs, .. } => docs.len(),
        }
    }

    /// The key of ordinal `o` in the state.
    fn key(&self, o: u32) -> EsResult<GKey> {
        Ok(match self {
            Keyer::Code { r, missing_key, .. } => {
                if o >= r.col.dict().len() {
                    GKey::T(missing_key.clone().ok_or_else(|| internal("no missing key"))?)
                } else {
                    GKey::T(TKey::S(Arc::from(r.col.dict().get_str(o)?)))
                }
            }
            Keyer::Num { keys, .. } => GKey::T(keys[o as usize].clone()),
            Keyer::Fixed {
                interval, offset, qmin, ..
            } => GKey::H(f2key((*qmin + o as i64) as f64 * interval + offset)),
            Keyer::Pieces { p, .. } => GKey::H(p.keys[o as usize]),
            Keyer::Range { .. } | Keyer::Filters { .. } => GKey::I(o as usize),
        })
    }

    /// How the selected rows of block `b` fall into buckets.
    fn assign(&mut self, b: usize, sel: Sel, geo: &Geo, sc: &mut Scratch) -> EsResult<Assign> {
        let n = sel.rows.len();
        match self {
            Keyer::Code { r, missing, .. } => {
                let m = *r.meta(b);
                if m.null_count == 0 && m.has_minmax && m.min == m.max {
                    bump!(ONE_BUCKET_BLOCKS);
                    return Ok(Assign::One(m.min as u32));
                }
                if r.empty(b) {
                    return Ok(if *missing == NONE { Assign::Nothing } else { Assign::One(*missing) });
                }
                r.load(b)?;
                sc.ords.clear();
                if m.null_count == 0 {
                    sc.ords.extend(sel.rows.iter().map(|&i| r.c[i as usize]));
                } else {
                    let miss = *missing;
                    sc.ords.extend(sel.rows.iter().map(|&i| if r.ok(i) { r.c[i as usize] } else { miss }));
                }
                Ok(Assign::Rows)
            }
            Keyer::Num {
                r,
                float,
                map,
                keys,
                missing,
                last,
            } => {
                r.load(b)?;
                sc.ords.clear();
                for &i in sel.rows {
                    if !r.ok(i) {
                        sc.ords.push(*missing);
                        continue;
                    }
                    let bits = if *float { r.f[i as usize].to_bits() } else { r.i[i as usize] as u64 };
                    if last.1 != NONE && last.0 == bits {
                        sc.ords.push(last.1);
                        continue;
                    }
                    let next = keys.len() as u32;
                    let o = *map.entry(bits).or_insert(next);
                    if o == next {
                        keys.push(if *float {
                            TKey::F(bits)
                        } else {
                            TKey::I(bits as i64)
                        });
                    }
                    *last = (bits, o);
                    sc.ords.push(o);
                }
                Ok(Assign::Rows)
            }
            Keyer::Fixed {
                r,
                interval,
                offset,
                qmin,
                n: nords,
            } => {
                let m = *r.meta(b);
                if r.empty(b) {
                    return Ok(Assign::Nothing);
                }
                let (interval, offset, qmin, nords) = (*interval, *offset, *qmin, *nords);
                let q = |v: f64| ((v - offset) / interval).floor() as i64 - qmin;
                let (a, z) = r.meta_f64(b);
                if m.has_minmax && q(a) == q(z) && !m.has_nan {
                    let o = q(a);
                    if !(0..nords as i64).contains(&o) {
                        return Err(internal("histogram key outside the segment's range"));
                    }
                    if m.null_count == 0 {
                        bump!(ONE_BUCKET_BLOCKS);
                        return Ok(Assign::One(o as u32));
                    }
                    r.load(b)?;
                    sc.ords.clear();
                    sc.ords.extend(sel.rows.iter().map(|&i| if r.ok(i) { o as u32 } else { NONE }));
                    return Ok(Assign::Rows);
                }
                r.load(b)?;
                sc.ords.clear();
                sc.ords.reserve(n);
                for &i in sel.rows {
                    let o = q(r.f[i as usize]);
                    sc.ords.push(if r.ok(i) { o as u32 } else { NONE });
                }
                if sc.ords.iter().any(|&o| o != NONE && o >= nords) {
                    return Err(internal("histogram key outside the segment's range"));
                }
                Ok(Assign::Rows)
            }
            Keyer::Pieces { r, p, last } => {
                let m = *r.meta(b);
                if r.empty(b) {
                    return Ok(Assign::Nothing);
                }
                let (pa, pz) = (p.find(m.min as i64, last), p.find(m.max as i64, last));
                if m.has_minmax && pa == pz {
                    let o = p.ords[pa];
                    if m.null_count == 0 {
                        bump!(ONE_BUCKET_BLOCKS);
                        return Ok(Assign::One(o));
                    }
                    r.load(b)?;
                    sc.ords.clear();
                    sc.ords.extend(sel.rows.iter().map(|&i| if r.ok(i) { o } else { NONE }));
                    return Ok(Assign::Rows);
                }
                r.load(b)?;
                sc.ords.clear();
                sc.ords.reserve(n);
                for &i in sel.rows {
                    sc.ords.push(if r.ok(i) {
                        p.ords[p.find(r.i[i as usize], last)]
                    } else {
                        NONE
                    });
                }
                Ok(Assign::Rows)
            }
            Keyer::Range { r, ranges } => {
                let m = *r.meta(b);
                sc.groups.clear();
                sc.grows.clear();
                if r.empty(b) {
                    return Ok(Assign::Nothing);
                }
                let (a, z) = r.meta_f64(b);
                let clean = m.null_count == 0 && !m.has_nan && m.has_minmax;
                let mut loaded = false;
                for (j, (from, to)) in ranges.iter().enumerate() {
                    let inside = |v: f64| from.is_none_or(|f| v >= f) && to.is_none_or(|t| v < t);
                    let start = sc.grows.len();
                    if clean && inside(a) && inside(z) {
                        // [a, z] inside [from, to): every row
                        sc.grows.extend_from_slice(sel.rows);
                        sc.groups.push((j as u32, start..sc.grows.len(), sel.all));
                        continue;
                    }
                    if clean && (from.is_some_and(|f| z < f) || to.is_some_and(|t| a >= t)) {
                        continue;
                    }
                    if !loaded {
                        r.load(b)?;
                        loaded = true;
                    }
                    for &i in sel.rows {
                        if r.ok(i) && inside(r.f[i as usize]) {
                            sc.grows.push(i);
                        }
                    }
                    if sc.grows.len() > start {
                        sc.groups.push((j as u32, start..sc.grows.len(), false));
                    }
                }
                Ok(Assign::Groups)
            }
            Keyer::Filters { docs, .. } => {
                let (lo, hi) = geo.span(b);
                sc.groups.clear();
                sc.grows.clear();
                for (j, f) in docs.iter().enumerate() {
                    let start = sc.grows.len();
                    let have = f.range_cardinality(lo..hi);
                    if have == 0 {
                        continue;
                    }
                    if have == (hi - lo) as u64 {
                        sc.grows.extend_from_slice(sel.rows);
                        sc.groups.push((j as u32, start..sc.grows.len(), sel.all));
                        continue;
                    }
                    for &i in sel.rows {
                        if f.contains(lo + i) {
                            sc.grows.push(i);
                        }
                    }
                    if sc.grows.len() > start {
                        sc.groups.push((j as u32, start..sc.grows.len(), false));
                    }
                }
                Ok(Assign::Groups)
            }
        }
    }
}

/// The key function of a date histogram on integer instants, exactly the legacy one: the value as a double,
/// to the wall clock of the zone, then `month_floor` or `floor((v - offset) / interval) * interval +
/// offset`.
struct HistKey {
    interval: f64,
    offset: f64,
    months: u32,
    zone: Option<crate::tz::Zone>,
}

impl HistKey {
    fn local(&self, t: i64) -> f64 {
        let v = t as f64;
        match &self.zone {
            Some(z) => z.to_local(v as i64) as f64,
            None => v,
        }
    }
    fn of_local(&self, v: f64) -> f64 {
        if self.months > 0 {
            crate::util_fmt::month_floor(v as i64, self.months) as f64
        } else {
            ((v - self.offset) / self.interval).floor() * self.interval + self.offset
        }
    }
    #[inline]
    fn key(&self, t: i64) -> i64 {
        f2key(self.of_local(self.local(t)))
    }
    /// The first instant after `t` at which the zone's offset may change (`i64::MAX`: never).
    fn period_end(&self, t: i64) -> i64 {
        match &self.zone {
            None | Some(crate::tz::Zone::Fixed(_)) => i64::MAX,
            Some(z) => z.next_transition(t).unwrap_or(i64::MAX),
        }
    }
}

/// A segment's value range `[lo, hi]` cut where the key changes: piece `i` covers `starts[i]..starts[i +
/// 1]` and has the ordinal `ords[i]` (pieces repeat a key where the wall clock repeats an hour).
struct Pieces {
    starts: Vec<i64>,
    ords: Vec<u32>,
    keys: Vec<i64>,
}

impl Pieces {
    /// `None` when the range would need more than `cap` pieces or is outside the exact doubles.
    fn build(k: &HistKey, lo: i64, hi: i64, cap: usize) -> Option<Pieces> {
        if !((lo as f64).abs() < EXACT && (hi as f64).abs() < EXACT) {
            return None;
        }
        let mut p = Pieces {
            starts: Vec::new(),
            ords: Vec::new(),
            keys: Vec::new(),
        };
        let mut by_key: FxHashMap<i64, u32> = FxHashMap::default();
        let mut t = lo;
        loop {
            if p.starts.len() >= cap {
                return None;
            }
            let key = k.key(t);
            let next = by_key.len() as u32;
            let o = *by_key.entry(key).or_insert(next);
            if o == next {
                p.keys.push(key);
            }
            p.starts.push(t);
            p.ords.push(o);
            // within one period of the zone the wall clock is the instant plus a constant, and the key
            // never decreases: the first instant of another key is found by bisection (after trying where
            // the next unit should start)
            let end = k.period_end(t).min(hi.saturating_add(1));
            let hint = {
                let local = k.local(t);
                let start = k.of_local(local);
                let next_local = if k.months > 0 {
                    crate::util_fmt::add_months(start as i64, k.months) as f64
                } else {
                    start + k.interval
                };
                t.saturating_add((next_local - local).ceil() as i64)
            };
            let same = |x: i64| k.key(x) == key;
            let change = if hint > t && hint < end && !same(hint) && same(hint - 1) {
                hint
            } else {
                // smallest x in (t, end) with another key, `end` if none
                let (mut a, mut z) = (t, end);
                while z - a > 1 {
                    let mid = a + (z - a) / 2;
                    if same(mid) {
                        a = mid;
                    } else {
                        z = mid;
                    }
                }
                z
            };
            if change > hi {
                break;
            }
            t = change;
        }
        Some(p)
    }

    /// The piece of instant `t` (within the range), starting the search at the last piece found.
    #[inline]
    fn find(&self, t: i64, last: &mut usize) -> usize {
        let l = *last;
        if l < self.starts.len() && self.starts[l] <= t && self.starts.get(l + 1).is_none_or(|&s| t < s) {
            return l;
        }
        let i = self.starts.partition_point(|&s| s <= t).saturating_sub(1);
        *last = i;
        i
    }
}

// ------------------------------------------------------------------ leaf accumulators

/// A leaf of a table: per ordinal, what a metric adds up in the segment (or part).
enum Acc {
    /// a pipeline or an empty `missing` bucket: nothing to collect
    Skip,
    /// `min`/`max`/`sum`/`avg`/`stats`/`value_count` over an integer column, in integers (see the module
    /// docs); `missing` stands for rows without a value
    Int {
        r: Reader,
        kind: MetricKind,
        missing: Option<i64>,
        /// largest magnitude of a value (column statistics and `missing`)
        maxabs: f64,
        cnt: Vec<u64>,
        sum: Vec<i64>,
        min: Vec<i64>,
        max: Vec<i64>,
    },
    /// the same over doubles (or integers whose sums could leave the exact range): the bucket's state,
    /// carried in before its first row of the segment and continued row by row
    Float {
        r: Reader,
        kind: MetricKind,
        missing: Option<f64>,
        mets: Vec<Met>,
        init: Vec<bool>,
    },
    /// `value_count` over a keyword column: rows with a value, and every row when `missing` is a number
    Valid { r: Reader, all: bool, cnt: Vec<u64> },
    /// `cardinality`: the keyword codes or the number bits seen per ordinal
    Card {
        r: Reader,
        kw: bool,
        float: bool,
        seen: FxHashSet<(u32, u64)>,
    },
}

impl Acc {
    fn compile(d: &AggDef, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Option<Acc>> {
        Self::compile_with(d, ctx, st, false)
    }

    fn compile_with(d: &AggDef, ctx: &ShardCtx<'_>, st: &SegState, no_int: bool) -> EsResult<Option<Acc>> {
        if is_pipeline(&d.kind) || matches!(d.kind, Kind::Missing { never: true, .. }) {
            return Ok(Some(Acc::Skip));
        }
        match &d.kind {
            Kind::Metric { kind, field: name, missing } => {
                let Some((_, col)) = field(ctx, st, name)? else { return Ok(None) };
                let missing = match missing {
                    None => None,
                    Some(m) => match m.as_f64() {
                        Some(x) => Some(x),
                        // a missing value that is no number: legacy decides (ip addresses, strings)
                        None => return Ok(None),
                    },
                };
                match col.ty() {
                    ColType::Keyword => {
                        if *kind != MetricKind::ValueCount {
                            return Ok(None);
                        }
                        Ok(Some(Acc::Valid {
                            r: Reader::new(col, &st.seg, As::V),
                            all: missing.is_some(),
                            cnt: Vec::new(),
                        }))
                    }
                    ColType::I64 if !no_int && missing.is_none_or(|m| m.fract() == 0.0 && m.abs() < EXACT) => {
                        let r = Reader::new(col, &st.seg, As::I);
                        let (lo, hi) = r.range_i64().unwrap_or((0, 0));
                        let maxabs = (lo as f64).abs().max((hi as f64).abs()).max(missing.map_or(0.0, f64::abs));
                        if maxabs * st.seg.rows as f64 > EXACT {
                            return Self::compile_with(d, ctx, st, true);
                        }
                        Ok(Some(Acc::Int {
                            r,
                            kind: *kind,
                            missing: missing.map(|m| m as i64),
                            maxabs,
                            cnt: Vec::new(),
                            sum: Vec::new(),
                            min: Vec::new(),
                            max: Vec::new(),
                        }))
                    }
                    _ => Ok(Some(Acc::Float {
                        r: Reader::new(col, &st.seg, As::F),
                        kind: *kind,
                        missing,
                        mets: Vec::new(),
                        init: Vec::new(),
                    })),
                }
            }
            Kind::Cardinality { field: name, missing: None, .. } => {
                let Some((_, col)) = field(ctx, st, name)? else { return Ok(None) };
                let (kw, float) = (col.ty() == ColType::Keyword, col.ty() == ColType::F64);
                let want = if kw {
                    As::C
                } else if float {
                    As::F
                } else {
                    As::I
                };
                Ok(Some(Acc::Card {
                    r: Reader::new(col, &st.seg, want),
                    kw,
                    float,
                    seen: FxHashSet::default(),
                }))
            }
            _ => Ok(None),
        }
    }

    /// Whether parts of a segment may be collected apart and added up (no state carried row by row).
    fn order_free(&self) -> bool {
        !matches!(self, Acc::Float { .. })
    }

    fn fresh(&self) -> EsResult<Acc> {
        Ok(match self {
            Acc::Skip => Acc::Skip,
            Acc::Int {
                r, kind, missing, maxabs, ..
            } => Acc::Int {
                r: r.fresh()?,
                kind: *kind,
                missing: *missing,
                maxabs: *maxabs,
                cnt: Vec::new(),
                sum: Vec::new(),
                min: Vec::new(),
                max: Vec::new(),
            },
            Acc::Valid { r, all, .. } => Acc::Valid {
                r: r.fresh()?,
                all: *all,
                cnt: Vec::new(),
            },
            Acc::Card { r, kw, float, .. } => Acc::Card {
                r: r.fresh()?,
                kw: *kw,
                float: *float,
                seen: FxHashSet::default(),
            },
            Acc::Float { .. } => return Err(internal("a double sum split into parts")),
        })
    }

    /// Sizes the tables for `n` ordinals (grown later for keys met as they come).
    fn size(&mut self, n: usize) {
        match self {
            Acc::Int { cnt, sum, min, max, .. } => {
                if cnt.len() < n {
                    cnt.resize(n, 0);
                    sum.resize(n, 0);
                    min.resize(n, i64::MAX);
                    max.resize(n, i64::MIN);
                }
            }
            Acc::Float { mets, init, .. } => {
                if mets.len() < n {
                    mets.resize(n, Met::default());
                    init.resize(n, false);
                }
            }
            Acc::Valid { cnt, .. } => {
                if cnt.len() < n {
                    cnt.resize(n, 0);
                }
            }
            Acc::Skip | Acc::Card { .. } => {}
        }
    }

    /// The selected rows `rows` of block `b`, every one into ordinal `o`. `carry(o)` gives the state a
    /// double accumulator continues from.
    fn add_one(
        &mut self,
        b: usize,
        o: u32,
        rows: &[u32],
        all: bool,
        carry: &dyn Fn(u32) -> EsResult<Met>,
    ) -> EsResult<()> {
        let oi = o as usize;
        match self {
            Acc::Skip => {}
            Acc::Int {
                r,
                kind,
                missing,
                cnt,
                sum,
                min,
                max,
                ..
            } => {
                let m = *r.meta(b);
                if all && m.null_count == 0 && m.has_minmax {
                    // the block's statistics: every row, no null
                    bump!(META_METRICS);
                    cnt[oi] += rows.len() as u64;
                    if *kind != MetricKind::ValueCount {
                        let s = i128::from_le_bytes(meta_sum_bytes(&m));
                        sum[oi] = sum[oi]
                            .checked_add(i64::try_from(s).map_err(|_| internal("block sum"))?)
                            .ok_or_else(|| internal("integer sum"))?;
                        min[oi] = min[oi].min(m.min as i64);
                        max[oi] = max[oi].max(m.max as i64);
                    }
                    return Ok(());
                }
                if r.empty(b) && missing.is_none() {
                    return Ok(());
                }
                r.load(b)?;
                let (mut c, mut s, mut lo, mut hi) = (0u64, 0i64, i64::MAX, i64::MIN);
                for &i in rows {
                    let v = if r.ok(i) {
                        r.i[i as usize]
                    } else {
                        match missing {
                            Some(x) => *x,
                            None => continue,
                        }
                    };
                    c += 1;
                    s += v;
                    lo = lo.min(v);
                    hi = hi.max(v);
                }
                cnt[oi] += c;
                if *kind != MetricKind::ValueCount && c > 0 {
                    sum[oi] += s;
                    min[oi] = min[oi].min(lo);
                    max[oi] = max[oi].max(hi);
                }
            }
            Acc::Float {
                r,
                kind,
                missing,
                mets,
                init,
            } => {
                if !init[oi] {
                    mets[oi] = carry(o)?;
                    init[oi] = true;
                }
                if r.empty(b) && missing.is_none() {
                    return Ok(());
                }
                r.load(b)?;
                let m = &mut mets[oi];
                for &i in rows {
                    let v = if r.ok(i) { Some(r.f[i as usize]) } else { *missing };
                    met_add(m, *kind, v);
                }
            }
            Acc::Valid { r, all: every, cnt } => {
                if *every {
                    cnt[oi] += rows.len() as u64;
                    return Ok(());
                }
                let m = *r.meta(b);
                if m.null_count == 0 {
                    cnt[oi] += rows.len() as u64;
                    return Ok(());
                }
                r.load(b)?;
                cnt[oi] += rows.iter().filter(|&&i| r.ok(i)).count() as u64;
            }
            Acc::Card { r, kw, float, seen } => {
                let m = *r.meta(b);
                if r.empty(b) {
                    return Ok(());
                }
                if *kw && m.null_count == 0 && m.has_minmax && m.min == m.max {
                    seen.insert((o, m.min));
                    return Ok(());
                }
                r.load(b)?;
                for &i in rows {
                    if r.ok(i) {
                        seen.insert((o, card_bits(r, *kw, *float, i)));
                    }
                }
            }
        }
        Ok(())
    }

    /// The selected rows `rows` of block `b`, row `i` into ordinal `ords[i]` (`NONE`: none).
    fn add_rows(&mut self, b: usize, rows: &[u32], ords: &[u32], carry: &dyn Fn(u32) -> EsResult<Met>) -> EsResult<()> {
        match self {
            Acc::Skip => {}
            Acc::Int {
                r,
                kind,
                missing,
                cnt,
                sum,
                min,
                max,
                ..
            } => {
                if r.empty(b) && missing.is_none() {
                    return Ok(());
                }
                r.load(b)?;
                let count_only = *kind == MetricKind::ValueCount;
                let nulls = r.meta(b).null_count > 0;
                for (k, &i) in rows.iter().enumerate() {
                    let o = ords[k];
                    if o == NONE {
                        continue;
                    }
                    let v = if !nulls || r.ok(i) {
                        r.i[i as usize]
                    } else {
                        match missing {
                            Some(x) => *x,
                            None => continue,
                        }
                    };
                    let o = o as usize;
                    cnt[o] += 1;
                    if !count_only {
                        sum[o] += v;
                        min[o] = min[o].min(v);
                        max[o] = max[o].max(v);
                    }
                }
            }
            Acc::Float {
                r,
                kind,
                missing,
                mets,
                init,
            } => {
                r.load(b)?;
                for (k, &i) in rows.iter().enumerate() {
                    let o = ords[k];
                    if o == NONE {
                        continue;
                    }
                    let oi = o as usize;
                    if !init[oi] {
                        mets[oi] = carry(o)?;
                        init[oi] = true;
                    }
                    let v = if r.ok(i) { Some(r.f[i as usize]) } else { *missing };
                    met_add(&mut mets[oi], *kind, v);
                }
            }
            Acc::Valid { r, all, cnt } => {
                let nulls = !*all && r.meta(b).null_count > 0;
                if nulls {
                    r.load(b)?;
                }
                for (k, &i) in rows.iter().enumerate() {
                    let o = ords[k];
                    if o != NONE && (!nulls || r.ok(i)) {
                        cnt[o as usize] += 1;
                    }
                }
            }
            Acc::Card { r, kw, float, seen } => {
                if r.empty(b) {
                    return Ok(());
                }
                r.load(b)?;
                for (k, &i) in rows.iter().enumerate() {
                    let o = ords[k];
                    if o != NONE && r.ok(i) {
                        seen.insert((o, card_bits(r, *kw, *float, i)));
                    }
                }
            }
        }
        Ok(())
    }

    /// Adds the tables of another part of the segment (collected over later rows).
    fn absorb(&mut self, other: Acc) {
        match (self, other) {
            (
                Acc::Int { cnt, sum, min, max, .. },
                Acc::Int {
                    cnt: c2,
                    sum: s2,
                    min: lo2,
                    max: hi2,
                    ..
                },
            ) => {
                for o in 0..c2.len().min(cnt.len()) {
                    cnt[o] += c2[o];
                    sum[o] += s2[o];
                    min[o] = min[o].min(lo2[o]);
                    max[o] = max[o].max(hi2[o]);
                }
            }
            (Acc::Valid { cnt, .. }, Acc::Valid { cnt: c2, .. }) => {
                for o in 0..c2.len().min(cnt.len()) {
                    cnt[o] += c2[o];
                }
            }
            (Acc::Card { seen, .. }, Acc::Card { seen: s2, .. }) => seen.extend(s2),
            _ => {}
        }
    }

    /// Whether writing ordinal `o` back into `into` keeps the integer sum exact (see the module docs).
    fn fits(&self, o: usize, into: &St) -> bool {
        let Acc::Int { kind, maxabs, cnt, .. } = self else { return true };
        if *kind == MetricKind::ValueCount || cnt.get(o).is_none_or(|c| *c == 0) {
            return true;
        }
        let St::Met(m) = into else { return false };
        m.sum.delta == 0.0
            && m.sum.value.fract() == 0.0
            && m.sum.value.abs() + cnt[o] as f64 * maxabs <= EXACT
    }

    /// Writes ordinal `o` back into its state (cardinality sets: [`Table::write`]).
    fn write(&self, o: usize, into: &mut St) -> EsResult<()> {
        match (self, into) {
            (Acc::Skip, _) => {}
            (
                Acc::Int {
                    kind,
                    cnt,
                    sum,
                    min,
                    max,
                    ..
                },
                St::Met(m),
            ) => {
                let c = cnt.get(o).copied().unwrap_or(0);
                if c == 0 {
                    return Ok(());
                }
                bump!(INT_SUMS);
                m.count += c;
                if *kind != MetricKind::ValueCount {
                    m.sum.add(sum[o] as f64);
                    m.min = m.min.min(min[o] as f64);
                    m.max = m.max.max(max[o] as f64);
                }
            }
            (Acc::Float { mets, init, .. }, St::Met(m)) => {
                if init.get(o).copied().unwrap_or(false) {
                    bump!(FLOAT_SUMS);
                    *m = mets[o].clone();
                }
            }
            (Acc::Valid { cnt, .. }, St::Met(m)) => m.count += cnt.get(o).copied().unwrap_or(0),
            (Acc::Card { .. }, St::Card(_)) => {}
            _ => return Err(internal("accumulator and state differ")),
        }
        Ok(())
    }
}

/// The bytes of a block's integer sum (`BlockMeta::sum`: an `i128`, low half first).
fn meta_sum_bytes(m: &cdb_format::segment::BlockMeta) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..8].copy_from_slice(&m.sum[0].to_le_bytes());
    out[8..].copy_from_slice(&m.sum[1].to_le_bytes());
    out
}

#[inline]
fn card_bits(r: &Reader, kw: bool, float: bool, i: u32) -> u64 {
    if kw {
        r.c[i as usize] as u64
    } else if float {
        r.f[i as usize].to_bits()
    } else {
        r.i[i as usize] as u64
    }
}

/// The cardinality key of seen bits.
fn card_key(r: &Reader, kw: bool, float: bool, bits: u64) -> EsResult<TKey> {
    Ok(if kw {
        TKey::S(Arc::from(r.col.dict().get_str(bits as u32)?))
    } else if float {
        TKey::F(bits)
    } else {
        TKey::I(bits as i64)
    })
}

// ------------------------------------------------------------------ tables

/// A root aggregation whose sub-aggregations are leaves (or a leaf alone: `keyer` none, one ordinal),
/// collected into dense tables per ordinal and written back once per segment.
struct Table {
    keyer: Option<Keyer>,
    accs: Vec<Acc>,
    cnt: Vec<u64>,
}

impl Table {
    fn new(keyer: Option<Keyer>, mut accs: Vec<Acc>, n: usize) -> Table {
        for a in accs.iter_mut() {
            a.size(n);
        }
        Table {
            keyer,
            accs,
            cnt: vec![0; n],
        }
    }

    fn order_free(&self) -> bool {
        self.accs.iter().all(Acc::order_free)
    }

    fn fresh(&self) -> EsResult<Option<Table>> {
        let keyer = match &self.keyer {
            None => None,
            Some(k) => match k.fresh()? {
                Some(k) => Some(k),
                None => return Ok(None),
            },
        };
        let accs = self.accs.iter().map(Acc::fresh).collect::<EsResult<Vec<_>>>()?;
        Ok(Some(Table::new(keyer, accs, self.cnt.len())))
    }

    /// Collects blocks `blocks` of the selection. `base`: the state a double accumulator continues from
    /// (the root's, as it stands before this segment).
    fn collect(
        &mut self,
        d: &AggDef,
        docs: &RoaringBitmap,
        geo: &Geo,
        blocks: Range<usize>,
        base: Option<&St>,
    ) -> EsResult<()> {
        let mut sc = Scratch::default();
        let Table { keyer, accs, cnt } = self;
        walk(docs, geo, blocks, &mut |b, sel| {
            let a = match keyer.as_mut() {
                None => Assign::One(0),
                Some(k) => k.assign(b, sel, geo, &mut sc)?,
            };
            if let Some(Keyer::Num { keys, .. }) = keyer.as_ref() {
                // keys met as they come: grow the tables
                if keys.len() > cnt.len() {
                    cnt.resize(keys.len(), 0);
                    accs.iter_mut().for_each(|a| a.size(keys.len()));
                }
            }
            let keyer = keyer.as_ref();
            for (j, acc) in accs.iter_mut().enumerate() {
                let carry = |o: u32| carry_met(d, j, keyer, o, base);
                match &a {
                    Assign::Nothing => {}
                    Assign::One(o) => acc.add_one(b, *o, sel.rows, sel.all, &carry)?,
                    Assign::Rows => acc.add_rows(b, sel.rows, &sc.ords, &carry)?,
                    Assign::Groups => {
                        for (o, rg, all) in &sc.groups {
                            acc.add_one(b, *o, &sc.grows[rg.clone()], *all, &carry)?;
                        }
                    }
                }
            }
            match a {
                Assign::Nothing => {}
                Assign::One(o) => cnt[o as usize] += sel.rows.len() as u64,
                Assign::Rows => {
                    for &o in &sc.ords {
                        if o != NONE {
                            cnt[o as usize] += 1;
                        }
                    }
                }
                Assign::Groups => {
                    for (o, rg, _) in &sc.groups {
                        cnt[*o as usize] += rg.len() as u64;
                    }
                }
            }
            Ok(())
        })
    }

    fn absorb(&mut self, other: Table) {
        for (o, c) in other.cnt.iter().enumerate() {
            self.cnt[o] += c;
        }
        for (a, b) in self.accs.iter_mut().zip(other.accs) {
            a.absorb(b);
        }
    }

    /// Whether every integer sum may be written back exactly (see the module docs).
    fn fits(&self, d: &AggDef, s: &St) -> EsResult<bool> {
        if self.accs.iter().all(|a| !matches!(a, Acc::Int { .. })) {
            return Ok(true);
        }
        let Some(k) = &self.keyer else {
            return Ok(self.accs[0].fits(0, s));
        };
        for (o, &c) in self.cnt.iter().enumerate() {
            if c == 0 {
                continue;
            }
            let Some(b) = bucket_of(s, &k.key(o as u32)?) else { continue };
            for (j, a) in self.accs.iter().enumerate() {
                if !a.fits(o, &b.subs[j]) {
                    return Ok(false);
                }
            }
        }
        let _ = d;
        Ok(true)
    }

    /// Writes the tables back into the root's state.
    fn write(self, d: &AggDef, s: &mut St) -> EsResult<()> {
        let Some(k) = &self.keyer else {
            let a = &self.accs[0];
            if let Acc::Card { r, kw, float, seen } = a {
                if let St::Card(set) = s {
                    for &(_, bits) in seen {
                        set.insert(card_key(r, *kw, *float, bits)?);
                    }
                }
                return Ok(());
            }
            return a.write(0, s);
        };
        // cardinality sets per ordinal
        let mut cards: Vec<FxHashMap<u32, Vec<u64>>> = Vec::new();
        for a in &self.accs {
            let mut by: FxHashMap<u32, Vec<u64>> = FxHashMap::default();
            if let Acc::Card { seen, .. } = a {
                for &(o, bits) in seen {
                    by.entry(o).or_default().push(bits);
                }
            }
            cards.push(by);
        }
        for (o, &c) in self.cnt.iter().enumerate() {
            if c == 0 {
                continue;
            }
            let b = bucket_mut(d, s, k.key(o as u32)?)?;
            b.count += c;
            for (j, a) in self.accs.iter().enumerate() {
                if let Acc::Card { r, kw, float, .. } = a {
                    if let (St::Card(set), Some(bits)) = (&mut b.subs[j], cards[j].get(&(o as u32))) {
                        for &x in bits {
                            set.insert(card_key(r, *kw, *float, x)?);
                        }
                    }
                    continue;
                }
                a.write(o, &mut b.subs[j])?;
            }
        }
        Ok(())
    }
}

/// The state a double accumulator of sub-aggregation `j` (`keyer` some) or of the root continues from for
/// ordinal `o`: the bucket's as it stands before the segment, a new one for a bucket not made yet.
fn carry_met(d: &AggDef, j: usize, keyer: Option<&Keyer>, o: u32, base: Option<&St>) -> EsResult<Met> {
    let Some(base) = base else { return Err(internal("a double sum without its state")) };
    let st = match keyer {
        None => Some(base),
        Some(k) => bucket_of(base, &k.key(o)?).map(|b| &b.subs[j]),
    };
    let _ = d;
    Ok(match st {
        Some(St::Met(m)) => m.clone(),
        _ => Met::default(),
    })
}

/// The bucket of a key in a bucket aggregation's state, if made.
fn bucket_of<'s>(s: &'s St, k: &GKey) -> Option<&'s Bucket> {
    match (s, k) {
        (St::Terms { buckets, .. }, GKey::T(t)) => buckets.get(t),
        (St::Hist(h, _), GKey::H(h_key)) => h.get(h_key),
        (St::Many(bs), GKey::I(i)) => bs.get(*i),
        (St::One(b), GKey::I(0)) => Some(b),
        _ => None,
    }
}

/// The bucket of a key, made (with fresh sub-states) if new; the shard's cap on histogram buckets as in
/// the legacy collector.
fn bucket_mut<'s>(d: &AggDef, s: &'s mut St, k: GKey) -> EsResult<&'s mut Bucket> {
    let new = || Bucket {
        count: 0,
        subs: d.subs.iter().map(new_state).collect(),
    };
    match (s, k) {
        (St::Terms { buckets, .. }, GKey::T(t)) => Ok(buckets.entry(t).or_insert_with(new)),
        (St::Hist(h, _), GKey::H(key)) => {
            if h.len() >= limits::MAX_SHARD_HISTOGRAM_BUCKETS && !h.contains_key(&key) {
                return Err(limits::too_many_buckets(limits::MAX_SHARD_HISTOGRAM_BUCKETS));
            }
            Ok(h.entry(key).or_insert_with(new))
        }
        (St::Many(bs), GKey::I(i)) => bs.get_mut(i).ok_or_else(|| internal("bucket index")),
        (St::One(b), GKey::I(0)) => Ok(b),
        _ => Err(internal("bucket key and state differ")),
    }
}

/// Collects a table over a segment: in parallel parts when its accumulators are order-free and the
/// segment is large, then written back (again row by row in integers' place when a sum would not be
/// exact).
/// Plan task 5.2: the counts of a histogram without sub-aggregations on an integer or date column, taken
/// from the column's value index instead of the rows, when the selection is every live row of the segment
/// or exactly the rows whose key is in `kr` (the query compiled for the segment, a range on that same
/// column). The values of each ordinal are cut by the keyer's own key function (the pieces of a calendar or
/// zoned histogram; the first value of each ordinal of a fixed interval found by bisection over that
/// expression), so buckets and keys are those of the block walk; each piece costs one `ValueIndex::count`.
/// Deleted rows are read and taken out of their bucket. The counts must add up to the selection (the rows
/// with a value, for every live row): otherwise nothing is kept and the block walk runs. `false`: not
/// applicable here.
fn vix_counts(
    t: &mut Table,
    st: &SegState,
    docs: &RoaringBitmap,
    kr: Option<crate::exec::KeyRange>,
) -> EsResult<bool> {
    use crate::vix::VxKind;
    if !t.accs.is_empty() {
        return Ok(false);
    }
    let Some(k) = t.keyer.as_mut() else { return Ok(false) };
    let r = match k {
        Keyer::Fixed { r, .. } | Keyer::Pieces { r, .. } => r,
        _ => return Ok(false),
    };
    if r.col.ty() != ColType::I64 {
        return Ok(false);
    }
    let rows = st.seg.rows as u64;
    let deletes = st.deletes.as_ref().filter(|x| !x.is_empty());
    let dels = deletes.map_or(0, |x| x.len());
    let all = docs.len() + dels == rows;
    let (qlo, qhi) = match kr {
        _ if all => (i64::MIN, i64::MAX),
        Some(q) if q.col == r.col.id() && q.kind == VxKind::I64 => (q.lo, q.hi),
        _ => return Ok(false),
    };
    // deleted rows are looked up one by one: a segment with many is walked instead
    if dels > 4096 && dels * 8 > docs.len() {
        return Ok(false);
    }
    let Some(vx) = st.seg.vix(r.col.id())? else { return Ok(false) };
    if vx.kind() != VxKind::I64 || vx.multi() {
        return Ok(false);
    }
    let Some((lo, hi)) = r.range_i64() else { return Ok(false) };
    if !((lo as f64).abs() < EXACT && (hi as f64).abs() < EXACT) {
        return Ok(false);
    }
    // pieces of the value range: (first value, ordinal), increasing
    let cuts: Vec<(i64, u32)> = match &*k {
        Keyer::Pieces { p, .. } => p.starts.iter().copied().zip(p.ords.iter().copied()).collect(),
        Keyer::Fixed {
            interval,
            offset,
            qmin,
            n,
            ..
        } => {
            let q = |v: i64| ((v as f64 - offset) / interval).floor() as i64;
            let mut cuts = Vec::with_capacity(*n as usize);
            let mut at = lo;
            for o in 0..*n {
                let want = qmin + o as i64;
                if q(at) < want {
                    // smallest value in (at, hi] whose quotient reaches `want` (q(hi) is the last ordinal's)
                    let (mut a, mut z) = (at, hi);
                    if q(z) < want {
                        return Ok(false);
                    }
                    while z - a > 1 {
                        let mid = a + (z - a) / 2;
                        if q(mid) >= want {
                            z = mid;
                        } else {
                            a = mid;
                        }
                    }
                    at = z;
                }
                if q(at) == want {
                    cuts.push((at, o));
                }
            }
            cuts
        }
        _ => return Ok(false),
    };
    let (n, ords) = (t.cnt.len(), &mut t.cnt);
    for (i, &(a, o)) in cuts.iter().enumerate() {
        let z = cuts.get(i + 1).map_or(hi, |c| c.0 - 1);
        let (a, z) = (a.max(qlo), z.min(qhi));
        if a <= z && (o as usize) < n {
            ords[o as usize] += vx.count(Some(a), Some(z));
        }
    }
    // deleted rows: out of their bucket when the range holds them
    let (Keyer::Fixed { r, .. } | Keyer::Pieces { r, .. }) = k else {
        return Ok(false);
    };
    let br = st.seg.reader.block_rows().max(1) as u32;
    let mut dead_nulls = 0u64;
    let mut ok = true;
    for row in deletes.into_iter().flat_map(|x| x.iter()) {
        let b = (row / br) as usize;
        r.load(b)?;
        let i = row % br;
        if !r.ok(i) {
            dead_nulls += 1;
            continue;
        }
        let v = match r.want {
            As::I => r.i[i as usize],
            _ => r.f[i as usize] as i64,
        };
        if v < qlo || v > qhi {
            continue;
        }
        let j = cuts.partition_point(|c| c.0 <= v);
        match j.checked_sub(1).map(|j| cuts[j].1 as usize).and_then(|o| ords.get_mut(o)) {
            Some(c) if *c > 0 => *c -= 1,
            _ => {
                ok = false;
                break;
            }
        }
    }
    let want = if all {
        // the live rows with a value
        (vx.row_count() + dead_nulls).checked_sub(dels)
    } else {
        Some(docs.len())
    };
    if !ok || Some(ords.iter().sum::<u64>()) != want {
        ords.iter_mut().for_each(|c| *c = 0);
        return Ok(false);
    }
    Ok(true)
}

fn run_table(
    mut t: Table,
    d: &AggDef,
    s: &mut St,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    docs: &RoaringBitmap,
    geo: &Geo,
) -> EsResult<()> {
    bump!(TABLES);
    let threads = rayon::current_num_threads().max(1);
    let parts = (geo.blocks / PART_BLOCKS).min(threads);
    let mut done = false;
    if parts > 1 && t.order_free() && (t.cnt.len() as u64) * (t.accs.len() as u64 + 1) <= MAX_ORDS {
        let mut tables: Vec<Table> = Vec::with_capacity(parts);
        for _ in 1..parts {
            match t.fresh()? {
                Some(x) => tables.push(x),
                None => break,
            }
        }
        if tables.len() + 1 == parts {
            bump!(TABLES_PAR);
            use rayon::prelude::*;
            let mode = crate::exec::Mode::current();
            let per = geo.blocks.div_ceil(parts);
            let first = &mut t;
            let mut all: Vec<&mut Table> = std::iter::once(first).chain(tables.iter_mut()).collect();
            all.par_iter_mut().enumerate().try_for_each(|(i, tab)| {
                let blocks = (i * per).min(geo.blocks)..((i + 1) * per).min(geo.blocks);
                mode.run(|| tab.collect(d, docs, geo, blocks, None))
            })?;
            for x in tables {
                t.absorb(x);
            }
            done = true;
        }
    }
    if !done {
        t.collect(d, docs, geo, 0..geo.blocks, Some(&*s))?;
    }
    if !t.fits(d, s)? {
        // a sum could leave the exact integers: this segment again, row by row in doubles
        bump!(INT_RETRIES);
        let accs = d_leaves(d)
            .iter()
            .map(|sd| Acc::compile_with(sd, ctx, st, true))
            .collect::<EsResult<Option<Vec<_>>>>()?
            .ok_or_else(|| internal("leaf no longer compiles"))?;
        let keyer = match &t.keyer {
            None => None,
            Some(_) => Some(Keyer::compile(d, ctx, st)?.ok_or_else(|| internal("keys no longer compile"))?),
        };
        let n = keyer.as_ref().map_or(1, Keyer::ords);
        t = Table::new(keyer, accs, n);
        t.collect(d, docs, geo, 0..geo.blocks, Some(&*s))?;
    }
    t.write(d, s)
}

/// The leaves of a table: the sub-aggregations, or the aggregation itself when it is a leaf.
fn d_leaves(d: &AggDef) -> Vec<&AggDef> {
    if is_leaf(d) {
        vec![d]
    } else {
        d.subs.iter().collect()
    }
}

// ------------------------------------------------------------------ trees

/// A bucket aggregation with bucket aggregations below it, collected straight into its state: per block,
/// the selected rows grouped by bucket (in row order within a bucket), each group into its bucket's
/// sub-aggregations. Every state sees its rows in row order, as row by row.
struct Tree {
    keyer: Keyer,
    subs: Vec<Node>,
}

enum Node {
    Tree(Tree),
    Leaf(Acc),
}

impl Tree {
    fn compile_with(d: &AggDef, keyer: Keyer, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Option<Tree>> {
        let mut subs = Vec::with_capacity(d.subs.len());
        for sd in &d.subs {
            if is_leaf(sd) {
                match Acc::compile_with(sd, ctx, st, true)? {
                    Some(a) => subs.push(Node::Leaf(a)),
                    None => return Ok(None),
                }
                continue;
            }
            if !sd.subs.iter().all(leaf_or_bucket) {
                return Ok(None);
            }
            let Some(k) = Keyer::compile(sd, ctx, st)? else { return Ok(None) };
            match Tree::compile_with(sd, k, ctx, st)? {
                Some(t) => subs.push(Node::Tree(t)),
                None => return Ok(None),
            }
        }
        Ok(Some(Tree { keyer, subs }))
    }

    /// The rows `sel` of block `b` into the state `s` of aggregation `d`.
    fn collect(&mut self, d: &AggDef, s: &mut St, b: usize, sel: Sel, geo: &Geo, sc: &mut Scratch) -> EsResult<()> {
        let a = self.keyer.assign(b, sel, geo, sc)?;
        // the groups of this level, owned (the scratch serves the levels below)
        let mut groups: Vec<(u32, Vec<u32>, bool)> = Vec::new();
        match a {
            Assign::Nothing => return Ok(()),
            Assign::One(o) => groups.push((o, sel.rows.to_vec(), sel.all)),
            Assign::Rows => {
                sc.pairs.clear();
                for (k, &o) in sc.ords.iter().enumerate() {
                    if o != NONE {
                        sc.pairs.push(((o as u64) << 32) | k as u64);
                    }
                }
                sc.pairs.sort_unstable();
                let mut i = 0;
                while i < sc.pairs.len() {
                    let o = (sc.pairs[i] >> 32) as u32;
                    let mut rows = Vec::new();
                    while i < sc.pairs.len() && (sc.pairs[i] >> 32) as u32 == o {
                        rows.push(sel.rows[(sc.pairs[i] & 0xffff_ffff) as usize]);
                        i += 1;
                    }
                    let all = sel.all && rows.len() == sel.rows.len();
                    groups.push((o, rows, all));
                }
            }
            Assign::Groups => {
                for (o, rg, all) in &sc.groups {
                    groups.push((*o, sc.grows[rg.clone()].to_vec(), *all));
                }
            }
        }
        for (o, rows, all) in groups {
            let key = self.keyer.key(o)?;
            let bucket = bucket_mut(d, s, key)?;
            bucket.count += rows.len() as u64;
            let gsel = Sel { rows: &rows, all };
            for (j, (sd, node)) in d.subs.iter().zip(self.subs.iter_mut()).enumerate() {
                match node {
                    Node::Tree(t) => t.collect(sd, &mut bucket.subs[j], b, gsel, geo, sc)?,
                    Node::Leaf(acc) => leaf_into(acc, &mut bucket.subs[j], b, gsel)?,
                }
            }
        }
        Ok(())
    }
}

/// A group of rows of one block straight into a leaf's state, in row order.
fn leaf_into(acc: &mut Acc, s: &mut St, b: usize, sel: Sel) -> EsResult<()> {
    match (acc, s) {
        (Acc::Skip, _) => Ok(()),
        (Acc::Float { r, kind, missing, .. }, St::Met(m)) => {
            if r.empty(b) && missing.is_none() {
                return Ok(());
            }
            r.load(b)?;
            for &i in sel.rows {
                let v = if r.ok(i) { Some(r.f[i as usize]) } else { *missing };
                met_add(m, *kind, v);
            }
            Ok(())
        }
        (Acc::Valid { r, all, .. }, St::Met(m)) => {
            if *all || r.meta(b).null_count == 0 {
                m.count += sel.rows.len() as u64;
                return Ok(());
            }
            r.load(b)?;
            m.count += sel.rows.iter().filter(|&&i| r.ok(i)).count() as u64;
            Ok(())
        }
        (Acc::Card { r, kw, float, .. }, St::Card(set)) => {
            if r.empty(b) {
                return Ok(());
            }
            r.load(b)?;
            let mut bits: Vec<u64> = sel
                .rows
                .iter()
                .filter(|&&i| r.ok(i))
                .map(|&i| card_bits(r, *kw, *float, i))
                .collect();
            bits.sort_unstable();
            bits.dedup();
            for x in bits {
                let k = card_key(r, *kw, *float, x)?;
                if !set.contains(&k) {
                    set.insert(k);
                }
            }
            Ok(())
        }
        _ => Err(internal("leaf and state differ")),
    }
}

// ------------------------------------------------------------------ nested

/// A root `nested` aggregation: its sub-aggregations collected as roots of the table of nested objects of
/// the segment, over the objects of the selected documents (all of them when every row is selected: the
/// table is then read like a segment of its own).
struct NestedPlan<'a> {
    /// `None`: the segment has no such objects
    level: Option<crate::nested::AggLevel<'a>>,
    plans: Vec<Plan<'a>>,
}

impl<'a> NestedPlan<'a> {
    fn compile(d: &AggDef, path: &str, ctx: &ShardCtx<'a>, st: &SegState) -> EsResult<Option<Plan<'a>>> {
        if d.subs.iter().any(|s| !matches!(s.kind, Kind::Nested { .. }) && !leaf_or_bucket(s)) {
            return Ok(None);
        }
        let Some(level) = crate::nested::agg_down(ctx, st, path)? else {
            return Ok(Some(Plan::Nested(Box::new(NestedPlan {
                level: None,
                plans: Vec::new(),
            }))));
        };
        let mut plans = Vec::with_capacity(d.subs.len());
        for sd in &d.subs {
            match plan(sd, &level.ctx, &level.st, true)? {
                Some(p) => plans.push(p),
                None => return Ok(None),
            }
        }
        Ok(Some(Plan::Nested(Box::new(NestedPlan {
            level: Some(level),
            plans,
        }))))
    }

    /// `parents`: the rows of the segment the documents are in.
    fn run(self, d: &AggDef, s: &mut St, docs: &RoaringBitmap, parents: u32) -> EsResult<()> {
        let St::One(b) = s else { return Err(internal("nested state")) };
        let Some(level) = self.level else { return Ok(()) };
        bump!(NESTED);
        // every object of a selected document (the objects of a document are consecutive)
        let join = &level.join;
        let mut objs = RoaringBitmap::new();
        if docs.len() == parents as u64 {
            objs.insert_range(0..join.len() as u32);
        } else {
            let mut at = 0usize;
            for p in docs {
                let start = at + join[at..].partition_point(|r| *r < p);
                let len = join[start..].partition_point(|r| *r == p);
                if len > 0 {
                    objs.insert_range(start as u32..(start + len) as u32);
                }
                at = start + len;
            }
        }
        b.count += objs.len();
        for ((sd, p), ss) in d.subs.iter().zip(self.plans).zip(b.subs.iter_mut()) {
            run(p, sd, ss, &level.ctx, &level.st, &objs, None)?;
        }
        Ok(())
    }
}

// ------------------------------------------------------------------ auto_date_histogram

/// A root `auto_date_histogram` without sub-aggregations: documents in row order through
/// [`autodate::AutoRun`]; a block whose values round to one key at the current rounding counts at once.
struct AutoPlan {
    r: Reader,
    missing: Option<i64>,
    float: bool,
}

impl AutoPlan {
    fn compile<'a>(def: &autodate::AutoDef, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Option<Plan<'a>>> {
        if def.target() > autodate::MAX_TARGET {
            return Ok(None);
        }
        let Some(f) = ctx.mapping.get(&def.field) else { return Ok(None) };
        if !(f.ty.is_numeric() || matches!(f.ty, FType::Date { .. })) || st.seg.multi.contains_key(&f.col) {
            return Ok(None);
        }
        let Some(col) = Col::open(&st.seg, f.col)? else { return Ok(None) };
        let missing = def.missing_value(Some(&f.ty))?;
        let float = col.ty() == ColType::F64;
        if !float && col.ty() != ColType::I64 {
            return Ok(None);
        }
        Ok(Some(Plan::Auto(AutoPlan {
            r: Reader::new(col, &st.seg, if float { As::F } else { As::I }),
            missing,
            float,
        })))
    }

    fn run(mut self, d: &AggDef, s: &mut St, docs: &RoaringBitmap, geo: &Geo) -> EsResult<()> {
        bump!(AUTO);
        let St::X(x) = s else { return Err(internal("auto_date_histogram state")) };
        let ext::XSt::Auto(auto) = &mut **x else { return Err(internal("auto_date_histogram state")) };
        let Kind::X(xd) = &d.kind else { return Err(internal("auto_date_histogram definition")) };
        let ext::XDef::AutoDate(def) = &**xd else { return Err(internal("auto_date_histogram definition")) };
        let monotone = matches!(def.zone(), crate::tz::Zone::Fixed(_));
        let mut run = autodate::AutoRun::new(auto, def);
        let (r, missing, float) = (&mut self.r, self.missing, self.float);
        walk(docs, geo, 0..geo.blocks, &mut |b, sel| {
            let m = *r.meta(b);
            if monotone && m.has_minmax && !m.has_nan && m.null_count == 0 {
                let (lo, hi) = if float {
                    (f64::from_bits(m.min) as i64, f64::from_bits(m.max) as i64)
                } else {
                    (m.min as i64, m.max as i64)
                };
                if run.many(lo, hi, sel.rows.len() as u64)? {
                    bump!(ONE_BUCKET_BLOCKS);
                    return Ok(());
                }
            }
            if r.empty(b) && missing.is_none() {
                return Ok(());
            }
            r.load(b)?;
            for &i in sel.rows {
                let v = if r.ok(i) {
                    if float {
                        r.f[i as usize] as i64
                    } else {
                        r.i[i as usize]
                    }
                } else {
                    match missing {
                        Some(x) => x,
                        None => continue,
                    }
                };
                run.one(v);
            }
            Ok(())
        })
    }
}
