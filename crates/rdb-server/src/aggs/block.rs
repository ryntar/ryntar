//! Block-mode collection of aggregations (plan stage 5): instead of one call per matching row into the
//! legacy collector ([`collect_one`]) over whole decoded columns (`Dv`), a root aggregation is compiled per
//! segment into a plan that walks the selection block by block (the column blocks of the segment, 8192 rows),
//! decodes each column it needs once per block, turns the bucket key of every selected row into a dense
//! ordinal, and accumulates into tables indexed by that ordinal. The states it leaves are the legacy ones
//! ([`St`], [`Met`], [`Bucket`]), so `finish_shard`, `merge_state` and `reduce` are unchanged, and a segment
//! may be collected either way: whatever this module does not cover (see [`plan`]) stays on the legacy
//! collector for that segment, and the legacy mode of a test (`ctx.new_exec` off) keeps every segment there, so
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
//! other ([`Tree`]: rows grouped by bucket per block), `global` and `missing`, `nested` at the root over such a tree (run on the
//! table of nested objects, every object of a selected document selected), `auto_date_histogram` at the
//! root without sub-aggregations, and the metrics alone at the root. Not covered (legacy collector): scripts,
//! runtime fields, multi-valued columns in the segment, `missing` on a cardinality, ip/version/range/geo
//! fields, `terms` with `min_doc_count: 0` anywhere in the request, `top_hits`, percentiles, extended stats,
//! composite, the aggregations of `ext` other than `auto_date_histogram`, `reverse_nested`.

use super::*;
use crate::col::Col;
use crate::index::Seg;
use rdb_format::ColType;
use rustc_hash::{FxHashMap, FxHashSet};
use std::ops::Range;

/// Below this magnitude every integer is a double, and sums of such integers are exact.
const EXACT: f64 = 9_007_199_254_740_992.0;
/// No ordinal: the row falls into no bucket.
const NONE: u32 = u32::MAX;
/// At most this many ordinals per table (dense tables are allocated per segment and part).
const MAX_ORDS: u64 = 1 << 22;
/// A block is decoded as a whole when at least one in this many of its rows is wanted, else the wanted values are
/// gathered one by one (a gathered value costs about as much as eight decoded ones).
const GATHER: usize = 8;
/// A `terms` over keywords numbers its buckets as they are met, instead of one ordinal per dictionary value, when
/// the dictionary holds more than this many values per selected row.
const FEW: u64 = 2;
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
    pub static VIX_LEFT: AtomicU64 = AtomicU64::new(0);
    pub static VIX_NO_ROWS: AtomicU64 = AtomicU64::new(0);
    pub static VIX_TERMS: AtomicU64 = AtomicU64::new(0);
    pub static AUTO_RANGE: AtomicU64 = AtomicU64::new(0);
    pub static WIDE: AtomicU64 = AtomicU64::new(0);
    pub static ROOT_CARD: AtomicU64 = AtomicU64::new(0);
    pub static GATHERED: AtomicU64 = AtomicU64::new(0);
    pub static FEW_KEYS: AtomicU64 = AtomicU64::new(0);
    pub static FEW_CARD: AtomicU64 = AtomicU64::new(0);
    pub static TABLES_SPLIT: AtomicU64 = AtomicU64::new(0);
    pub fn bump(c: &AtomicU64) {
        c.fetch_add(1, Ordering::Relaxed);
    }
    pub fn report() -> String {
        let g = |c: &AtomicU64| c.load(Ordering::Relaxed);
        format!(
            "block aggs: {} tables ({} in parallel parts), {} trees, {} nested, {} auto ({} on a key range without rows), {} left to legacy; \
             {} one-bucket blocks, {} metric blocks from statistics, {} integer sums ({} retried), {} double sums, \
             {} piecewise keys, {} wide keys, {} histograms counted on the value index ({} without rows), {} keyword terms counted on it; \
             {} blocks gathered, {} tables over few keywords, {} root cardinalities of few rows, {} tables split by metrics",
            g(&TABLES),
            g(&TABLES_PAR),
            g(&TREES),
            g(&NESTED),
            g(&AUTO),
            g(&AUTO_RANGE),
            g(&LEGACY),
            g(&ONE_BUCKET_BLOCKS),
            g(&META_METRICS),
            g(&INT_SUMS),
            g(&INT_RETRIES),
            g(&FLOAT_SUMS),
            g(&PIECES),
            g(&WIDE),
            g(&VIX_COUNTS),
            g(&VIX_NO_ROWS),
            g(&VIX_TERMS),
            g(&GATHERED),
            g(&FEW_KEYS),
            g(&FEW_CARD),
            g(&TABLES_SPLIT)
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
/// `sel`: how many rows of the segment will be collected (`u64::MAX`: not known).
pub(super) fn plan_root<'a>(d: &AggDef, ctx: &ShardCtx<'a>, st: &SegState, sel: u64) -> EsResult<Option<Planned<'a>>> {
    let p = plan(d, ctx, st, true, sel)?;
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
    docs: &Rows,
    kr: Option<crate::exec::KeyRange>,
) -> EsResult<()> {
    run(p.0, d, s, ctx, st, docs, kr)
}

/// The counts of a root aggregation over the rows of a segment whose query is exactly the key range `kr`
/// (`n` live rows), taken from the value index without the rows ([`vix_counts`]); `None` when that does
/// not apply (the caller collects the rows then). Nothing is written to the state yet ([`write_counted`]).
/// An `auto_date_histogram` over the key range's own column is collected later, by [`write_counted`], from
/// the column's blocks instead of a row set.
pub(super) fn count_key_range(
    p: Planned<'_>,
    st: &SegState,
    kr: crate::exec::KeyRange,
    n: u64,
) -> EsResult<Option<Counted>> {
    if n == 0 {
        return Ok(Some(Counted::Nothing));
    }
    match p.0 {
        Plan::Table(mut t) => {
            if t.keyer.is_none() || !t.accs.is_empty() {
                return Ok(None);
            }
            Ok(vix_counts(&mut t, st, n, Some(kr))?.then_some(Counted::Table(t)))
        }
        Plan::Auto(a) if !a.float && a.r.col.id() == kr.col && kr.kind == crate::vix::VxKind::I64 => {
            Ok(Some(Counted::Auto(a, kr.lo, kr.hi)))
        }
        _ => Ok(None),
    }
}

/// Whether [`count_key_range`] may count the aggregation, as far as its definition tells: no plan is made for the others.
pub(super) fn may_count(d: &AggDef) -> bool {
    d.subs.is_empty()
        && match &d.kind {
            Kind::Histogram { .. } => true,
            Kind::X(x) => matches!(&**x, ext::XDef::AutoDate(_)),
            _ => false,
        }
}

/// Counts of [`count_key_range`].
pub(super) enum Counted {
    Nothing,
    Table(Table),
    /// the plan and the key range `[lo, hi]` of the query
    Auto(AutoPlan, i64, i64),
}

pub(super) fn write_counted(c: Counted, d: &AggDef, s: &mut St, st: &SegState) -> EsResult<()> {
    match c {
        Counted::Nothing => Ok(()),
        Counted::Table(t) => {
            bump!(VIX_COUNTS);
            bump!(VIX_NO_ROWS);
            t.write(d, s)
        }
        Counted::Auto(a, lo, hi) => {
            bump!(AUTO_RANGE);
            a.run_range(d, s, st, lo, hi)
        }
    }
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
    docs: &Rows,
    kr: Option<crate::exec::KeyRange>,
) -> EsResult<()> {
    if docs.is_empty() {
        return Ok(());
    }
    let geo = Geo::of(&st.seg);
    match p {
        Plan::Table(mut t) => {
            if vix_counts(&mut t, st, docs.len(), kr)? {
                bump!(VIX_COUNTS);
                return t.write(d, s);
            }
            if vix_terms(&mut t, d, st, docs.len())? {
                bump!(VIX_TERMS);
                return t.write(d, s);
            }
            if bitmap_counts(&mut t, docs) {
                return t.write(d, s);
            }
            run_table(t, d, s, ctx, st, docs, &geo)
        }
        Plan::Tree(mut t) => {
            bump!(TREES);
            let mut sc = Scratch::default();
            walk(docs, &geo, 0..geo.blocks, &mut |b, sel| {
                t.collect(d, s, b, sel, &geo, &mut sc)
            })
        }
        Plan::Nested(n) => n.run(d, s, docs, st.seg.rows),
        Plan::Auto(a) => a.run(d, s, docs, &geo),
    }
}

/// Compiles a root aggregation (`root`; below a `nested` aggregation its sub-aggregations compile as roots
/// of the table of objects too) for a segment, `None` when block mode does not cover it there.
fn plan<'a>(d: &AggDef, ctx: &ShardCtx<'a>, st: &SegState, root: bool, sel: u64) -> EsResult<Option<Plan<'a>>> {
    if let (Kind::Nested { path }, true) = (&d.kind, root) {
        return NestedPlan::compile(d, path, ctx, st, sel);
    }
    if !d.subs.is_empty() && d.subs.iter().any(|s| !leaf_or_bucket(s)) {
        return Ok(None);
    }
    match &d.kind {
        Kind::X(x) => match &**x {
            ext::XDef::AutoDate(def) if root && d.subs.is_empty() && !def.many => {
                AutoPlan::compile(def, d.format.as_deref(), ctx, st)
            }
            _ => Ok(None),
        },
        _ if is_leaf(d) => {
            let Some(acc) = Acc::compile(d, ctx, st)? else {
                return Ok(None);
            };
            Ok(Some(Plan::Table(Table::new(None, vec![acc], 1))))
        }
        _ => {
            let Some(keyer) = Keyer::compile(d, ctx, st, sel)? else {
                return Ok(None);
            };
            if d.subs.iter().all(is_leaf) {
                let mut accs = Vec::with_capacity(d.subs.len());
                for sd in &d.subs {
                    match Acc::compile(sd, ctx, st)? {
                        Some(a) => accs.push(a),
                        None => return Ok(None),
                    }
                }
                let keyer = keyer.for_rows(sel);
                let n = keyer.ords();
                return Ok(Some(Plan::Table(Table::new(Some(keyer), accs, n))));
            }
            Ok(Tree::compile_with(d, keyer, ctx, st, sel)?.map(Plan::Tree))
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
    let Some(f) = ctx.mapping.get(name) else {
        return Ok(None);
    };
    if f.ty.is_text()
        || matches!(
            f.declared.as_deref(),
            Some(
                "histogram"
                    | "rank_feature"
                    | "rank_features"
                    | crate::sparse::TYPE
                    | crate::semantic::TYPE
                    | crate::aggmetric::TYPE
            )
        )
        || matches!(
            f.ty,
            FType::Ip | FType::Version | FType::Range(_) | FType::DenseVector(_) | FType::GeoPoint | FType::GeoShape
        )
        || super::scripts::is_computed(f)
        || st.seg.multi.contains_key(&f.col)
    {
        return Ok(None);
    }
    let Some(col) = Col::open(&st.seg, f.col)? else {
        return Ok(None);
    };
    let ok = match col.ty() {
        ColType::Keyword => matches!(f.ty, FType::Keyword { .. }),
        ColType::I64 | ColType::F64 => f.ty.is_numeric() || matches!(f.ty, FType::Date { .. } | FType::Boolean),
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

/// From this many values (selected rows times metrics) of a segment on, the metrics are collected on several threads
/// (tests: a few, so that small segments take the path).
pub(super) const PAR_VALUES: u64 = if cfg!(test) { 64 } else { 8192 };

/// Whether the pool has threads beyond one per shard of the index: the shards of a search run at the same time,
/// so only then do the metrics of one segment gain from running apart (each of them walks the rows again).
pub(super) fn spare_threads(ctx: &ShardCtx<'_>) -> bool {
    rayon::current_num_threads() > ctx.index.shards.len()
}

/// Up to this many selected rows of a segment are listed once for all its aggregations.
const MAX_LISTED: u64 = 1 << 16;

/// ... and only when fewer than one row in this many of the segment is selected.
const LIST_SHARE: u64 = 8;

/// The selected rows of a segment, shared by the root aggregations over them.
pub(super) struct Rows<'a> {
    docs: &'a RoaringBitmap,
    listed: rdb_common::sync::OnceLock<Listed>,
}

/// The selected rows block by block: (block, where its rows are in `rows`), the rows as offsets in their block.
struct Listed {
    blocks: Vec<(u32, Range<u32>)>,
    rows: Vec<u32>,
}

impl Listed {
    fn of(docs: &RoaringBitmap, geo: &Geo) -> Listed {
        let mut rows: Vec<u32> = Vec::with_capacity(docs.len() as usize);
        docs.iter().for_each(|r| rows.push(r));
        let mut blocks: Vec<(u32, Range<u32>)> = Vec::new();
        let mut i = 0;
        while i < rows.len() {
            let b = rows[i] as usize / geo.br;
            let (lo, hi) = geo.span(b);
            let start = i;
            while i < rows.len() && rows[i] < hi {
                rows[i] -= lo;
                i += 1;
            }
            blocks.push((b as u32, start as u32..i as u32));
        }
        Listed { blocks, rows }
    }
}

impl<'a> Rows<'a> {
    pub(super) fn new(docs: &'a RoaringBitmap) -> Rows<'a> {
        Rows {
            docs,
            listed: Default::default(),
        }
    }
}

impl std::ops::Deref for Rows<'_> {
    type Target = RoaringBitmap;
    fn deref(&self) -> &RoaringBitmap {
        self.docs
    }
}

/// `f(block, selection)` for every block of `blocks` with selected rows, in order. A block's selection is
/// counted from the bitmap's containers; only a partly selected block lists its rows.
fn walk(docs: &Rows, geo: &Geo, blocks: Range<usize>, f: &mut dyn FnMut(usize, Sel) -> EsResult<()>) -> EsResult<()> {
    // (only a sparse selection: a dense one is walked block by block, its full blocks without a list)
    if docs.len() <= MAX_LISTED && docs.len().saturating_mul(LIST_SHARE) < u64::from(geo.rows) {
        let l = docs.listed.get_or_init(|| Listed::of(docs, geo));
        let from = l.blocks.partition_point(|x| (x.0 as usize) < blocks.start);
        for (b, rg) in &l.blocks[from..] {
            let b = *b as usize;
            if b >= blocks.end {
                break;
            }
            let rows = &l.rows[rg.start as usize..rg.end as usize];
            let (lo, hi) = geo.span(b);
            let all = rows.len() == (hi - lo) as usize;
            crate::util::paced(rows.len());
            f(b, Sel { rows, all })?;
        }
        return Ok(());
    }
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
        crate::memgov::check_search("<agg>")?;
        crate::util::paced(n as usize);
        if n == (hi - lo) as u64 {
            f(
                b,
                Sel {
                    rows: &iota[..(hi - lo) as usize],
                    all: true,
                },
            )?;
        } else {
            buf.clear();
            // (internal iteration: the bitmap's `fold`, much cheaper per row than `next`)
            docs.range(lo..hi).for_each(|r| buf.push(r - lo));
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
    /// the block decoded as a whole
    at: usize,
    /// the block some rows were gathered of, and how many so far
    got: (usize, usize),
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
            got: (usize::MAX, 0),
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
    fn meta(&self, b: usize) -> &rdb_format::segment::BlockMeta {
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
    /// The values of the rows `rows` (ascending) of block `b`: only these may be read afterwards, until the next
    /// load. A block of which few rows are wanted is not decoded: their values are gathered. Further rows of
    /// the same block (the groups of a tree) are added up, and the block is decoded when they become many.
    fn load_rows(&mut self, b: usize, rows: &[u32]) -> EsResult<()> {
        if self.at == b {
            return Ok(());
        }
        if self.got.0 != b {
            self.got = (b, 0);
        }
        self.got.1 += rows.len();
        let n = self.col.rows_in_block(b);
        if self.want == As::V || self.got.1 * GATHER >= n {
            return self.load(b);
        }
        bump!(GATHERED);
        self.at = usize::MAX;
        match self.want {
            As::I => self.col.gather_i64(b, rows, &mut self.i, &mut self.valid),
            As::F => self.col.gather_f64(b, rows, &mut self.f, &mut self.valid),
            As::C | As::V => self.col.gather_codes(b, rows, &mut self.c, &mut self.valid),
        }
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
                lo = lower(lo, a);
                hi = higher(hi, z);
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
        takes: Option<Takes>,
    },
    /// keyword `terms` over few rows: ordinals in the order the codes are met (`codes[o]` the code of ordinal
    /// `o`, the dictionary's length for the key `missing_key` of the rows without a value)
    Few {
        r: Reader,
        missing: u32,
        missing_key: Option<TKey>,
        filter: Option<Arc<TermFilter>>,
        map: FxHashMap<u32, u32>,
        codes: Vec<u32>,
    },
    /// `terms` over numbers: ordinals in the order the values are met
    Num {
        r: Reader,
        filter: Option<Arc<TermFilter>>,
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
    /// histogram with a fixed interval and no zone over a range too wide for a dense table (outliers): the
    /// quotients `wlo..wlo + d` (around where most blocks are) are ordinals `0..d`, the others get ordinals
    /// from `d` on in the order they are met
    Wide {
        r: Reader,
        interval: f64,
        offset: f64,
        wlo: i64,
        d: u32,
        map: FxHashMap<i64, u32>,
        qs: Vec<i64>,
    },
    /// date histogram with a calendar interval or a zone: the segment's range cut into pieces of one key
    Pieces { r: Reader, p: Arc<Pieces>, last: usize },
    /// the same, where the segment's range has far more pieces than rows are selected: ordinals are given to keys as they
    /// are met
    Dates {
        r: Reader,
        key: Arc<HistKey>,
        map: FxHashMap<i64, u32>,
        keys: Vec<i64>,
    },
    Range {
        r: Reader,
        ranges: Arc<Vec<(Option<f64>, Option<f64>)>>,
    },
    Filters {
        docs: Arc<Vec<Arc<RoaringBitmap>>>,
        single: bool,
    },
    /// `global`: every selected row (the caller selects every live row of the segment)
    All,
    /// `missing`: the rows without a value in the column
    Missing { r: Reader },
}

/// Whether `sel` rows are too few for a table of `n` keys.
fn sparse(sel: u64, n: u64) -> bool {
    n > 64 && sel.saturating_mul(FEW) < n
}

/// Whether the keys `q * interval + offset` of the quotients `qa..=qz` are distinct: consecutive ones differ by `interval`
/// up to two roundings of at most ulp(m) each, so they are when the interval exceeds four of them.
fn apart(interval: f64, offset: f64, qa: i64, qz: i64) -> bool {
    let m = (qa.unsigned_abs().max(qz.unsigned_abs()) as f64 + 1.0) * interval.abs() + offset.abs();
    interval > 4.0 * m * f64::EPSILON
}

/// Which codes of a dictionary the `include` / `exclude` of a `terms` takes, each asked for once.
struct Takes {
    filter: Arc<TermFilter>,
    /// by code: 0 not asked yet, 1 taken, 2 not
    known: Vec<u8>,
}

impl Takes {
    fn new(filter: Arc<TermFilter>) -> Takes {
        Takes {
            filter,
            known: Vec::new(),
        }
    }

    #[inline]
    fn has(&mut self, c: u32, r: &Reader, missing: &Option<TKey>) -> EsResult<bool> {
        match self.known.get(c as usize) {
            Some(1) => Ok(true),
            Some(2) => Ok(false),
            _ => self.ask(c, r, missing),
        }
    }

    #[cold]
    fn ask(&mut self, c: u32, r: &Reader, missing: &Option<TKey>) -> EsResult<bool> {
        if self.known.is_empty() {
            // (the code after the last is that of the missing values)
            let n = r.col.dict().len() as usize + 1;
            crate::memgov::take(n, "<agg>");
            self.known = vec![0; n];
        }
        crate::util::paced(4);
        let yes = accepts(&self.filter, c, r, missing)?;
        self.known[c as usize] = if yes { 1 } else { 2 };
        Ok(yes)
    }
}

/// Whether a `terms` takes the value with the code `c`; past the codes: the key of the documents without a value.
fn accepts(f: &TermFilter, c: u32, r: &Reader, missing: &Option<TKey>) -> EsResult<bool> {
    if c < r.col.dict().len() {
        return Ok(f.accepts(&TKey::S(Arc::from(r.col.dict().get_str(c)?))));
    }
    Ok(missing.as_ref().is_some_and(|k| f.accepts(k)))
}

impl Keyer {
    /// `sel`: as many rows are selected (`u64::MAX`: not known).
    fn compile(d: &AggDef, ctx: &ShardCtx<'_>, st: &SegState, sel: u64) -> EsResult<Option<Keyer>> {
        match &d.kind {
            Kind::Terms {
                field: name,
                missing,
                filter,
                ..
            } => {
                let Some((f, col)) = field(ctx, st, name)? else {
                    return Ok(None);
                };
                // the key of the documents without a value, as the legacy collector makes it
                let mkey = missing.as_ref().map(|m| super::missing_term_key(m, Some(&f.ty)));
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
                        takes: filter.clone().map(Takes::new),
                    }));
                }
                let float = col.ty() == ColType::F64;
                let r = Reader::new(col, &st.seg, if float { As::F } else { As::I });
                // (a key the request rules out has no bucket)
                let mkey = mkey.filter(|k| filter.as_ref().is_none_or(|f| f.accepts(k)));
                let mut k = Keyer::Num {
                    r,
                    filter: filter.clone(),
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
                fill,
                shift,
                ..
            } => {
                // (the last two change the column: `filled_column`)
                if *hard_bounds != (None, None) || fill.is_some() || *shift != 0.0 {
                    return Ok(None);
                }
                let Some((_, col)) = field(ctx, st, name)? else {
                    return Ok(None);
                };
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
                    let cap = MAX_ORDS.min(st.seg.rows as u64 * 4 + 1024);
                    if n > cap {
                        return Ok(Keyer::wide(r, *interval, *offset, qa as i64, qz as i64, cap));
                    }
                    if sparse(sel, n) && apart(*interval, *offset, qa as i64, qz as i64) {
                        bump!(FEW_KEYS);
                        let window = sel.saturating_mul(FEW).max(64);
                        return Ok(Keyer::wide(r, *interval, *offset, qa as i64, qz as i64, window));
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
                // (the intervals of a month or more are few in any range)
                let exact = (lo as f64).abs() < EXACT && (hi as f64).abs() < EXACT;
                if *months == 0 && exact && sparse(sel, ((hi - lo) as f64 / interval) as u64) {
                    bump!(FEW_KEYS);
                    return Ok(Some(Keyer::Dates {
                        r,
                        key: Arc::new(key),
                        map: FxHashMap::default(),
                        keys: Vec::new(),
                    }));
                }
                let cap = (MAX_ORDS as usize).min(st.seg.rows as usize * 4 + 1024);
                let Some(p) = Pieces::build(&key, lo, hi, cap) else {
                    return Ok(None);
                };
                bump!(PIECES);
                Ok(Some(Keyer::Pieces {
                    r,
                    p: Arc::new(p),
                    last: 0,
                }))
            }
            Kind::Range { fill: Some(_), .. } => Ok(None),
            Kind::Range {
                field: name, ranges, ..
            } => {
                let Some((_, col)) = field(ctx, st, name)? else {
                    return Ok(None);
                };
                if col.ty() == ColType::Keyword {
                    return Ok(None);
                }
                Ok(Some(Keyer::Range {
                    r: Reader::new(col, &st.seg, As::F),
                    ranges: Arc::new(ranges.iter().map(|(_, a, z)| (*a, *z)).collect()),
                }))
            }
            Kind::Filter(q) => Ok(Some(Keyer::Filters {
                docs: Arc::new(vec![super::filter_once(ctx, q, st)?]),
                single: true,
            })),
            Kind::Filters { named, adjacency, .. } => Ok(Some(Keyer::Filters {
                docs: Arc::new(super::named_docs(ctx, st, named, adjacency.is_some())?),
                single: false,
            })),
            Kind::Global(_) => Ok(Some(Keyer::All)),
            Kind::Missing {
                field: name,
                never: false,
            } => {
                let Some((_, col)) = field(ctx, st, name)? else {
                    return Ok(None);
                };
                Ok(Some(Keyer::Missing {
                    r: Reader::new(col, &st.seg, As::V),
                }))
            }
            _ => Ok(None),
        }
    }

    /// [`Keyer::Wide`] for quotients `qa..=qz` of a column read as doubles (`r`), `cap` ordinals at most in
    /// the dense window, `None` when the keys of distinct quotients could be equal doubles.
    fn wide(r: Reader, interval: f64, offset: f64, qa: i64, qz: i64, cap: u64) -> Option<Keyer> {
        if !apart(interval, offset, qa, qz) {
            return None;
        }
        // the window: from a little below the median quotient of the blocks' smallest values
        let d = cap.min(1 << 16) as i64;
        let q = |v: f64| ((v - offset) / interval).floor() as i64;
        let mut mins: Vec<i64> = (0..r.col.blocks())
            .filter(|&b| r.meta(b).has_minmax)
            .map(|b| q(r.meta_f64(b).0))
            .collect();
        if mins.is_empty() {
            return None;
        }
        let mid = mins.len() / 2;
        let med = *mins.select_nth_unstable(mid).1;
        let wlo = med.saturating_sub(d / 4).clamp(qa, qz);
        bump!(WIDE);
        Some(Keyer::Wide {
            r,
            interval,
            offset,
            wlo,
            d: d as u32,
            map: FxHashMap::default(),
            qs: Vec::new(),
        })
    }

    /// These keys for a selection of `sel` rows: tables over every value of a large dictionary cost more than
    /// the few rows that fall into them.
    fn for_rows(self, sel: u64) -> Keyer {
        match self {
            Keyer::Code {
                r,
                missing,
                missing_key,
                takes,
            } if sel.saturating_mul(FEW) < r.col.dict().len() as u64 => {
                bump!(FEW_KEYS);
                Keyer::Few {
                    r,
                    missing,
                    missing_key,
                    filter: takes.map(|t| t.filter),
                    map: FxHashMap::default(),
                    codes: Vec::new(),
                }
            }
            k => k,
        }
    }

    /// Ordinals are given to keys as they are met (the tables grow with them).
    fn grows(&self) -> bool {
        matches!(
            self,
            Keyer::Num { .. } | Keyer::Wide { .. } | Keyer::Few { .. } | Keyer::Dates { .. }
        )
    }

    /// The same keys with buffers of its own (for a part collected on another thread); `None` for keys
    /// given in the order values are met, whose ordinals would differ between parts.
    fn fresh(&self) -> EsResult<Option<Keyer>> {
        Ok(Some(match self {
            Keyer::Code {
                r,
                missing,
                missing_key,
                takes,
            } => Keyer::Code {
                r: r.fresh()?,
                missing: *missing,
                missing_key: missing_key.clone(),
                takes: takes.as_ref().map(|t| Takes::new(t.filter.clone())),
            },
            Keyer::Num { .. } | Keyer::Wide { .. } | Keyer::Few { .. } | Keyer::Dates { .. } => return Ok(None),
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
            Keyer::All => Keyer::All,
            Keyer::Missing { r } => Keyer::Missing { r: r.fresh()? },
        }))
    }

    /// The same keys, nothing collected yet, with buffers of their own, for a second walk over the same rows
    /// ([`Table::split`]): keys numbered as they are met get the same ordinals in both walks.
    fn twin(&self) -> EsResult<Option<Keyer>> {
        Ok(Some(match self {
            Keyer::Few {
                r,
                missing,
                missing_key,
                filter,
                map,
                codes,
            } => Keyer::Few {
                r: r.fresh()?,
                filter: filter.clone(),
                missing: *missing,
                missing_key: missing_key.clone(),
                map: map.clone(),
                codes: codes.clone(),
            },
            Keyer::Dates { r, key, map, keys } => Keyer::Dates {
                r: r.fresh()?,
                key: key.clone(),
                map: map.clone(),
                keys: keys.clone(),
            },
            Keyer::Num {
                r,
                filter,
                float,
                map,
                keys,
                missing,
                last,
            } => Keyer::Num {
                r: r.fresh()?,
                filter: filter.clone(),
                float: *float,
                map: map.clone(),
                keys: keys.clone(),
                missing: *missing,
                last: *last,
            },
            Keyer::Wide { .. } => return Ok(None),
            k => return k.fresh(),
        }))
    }

    /// Number of ordinals (an upper bound for keys met as they come).
    fn ords(&self) -> usize {
        match self {
            Keyer::Code { r, missing_key, .. } => r.col.dict().len() as usize + missing_key.is_some() as usize,
            Keyer::Num { keys, .. } => keys.len(),
            Keyer::Few { codes, .. } => codes.len(),
            Keyer::Dates { keys, .. } => keys.len(),
            Keyer::Fixed { n, .. } => *n as usize,
            Keyer::Wide { d, qs, .. } => *d as usize + qs.len(),
            Keyer::Pieces { p, .. } => p.keys.len(),
            Keyer::Range { ranges, .. } => ranges.len(),
            Keyer::Filters { docs, .. } => docs.len(),
            Keyer::All | Keyer::Missing { .. } => 1,
        }
    }

    /// The key of ordinal `o` in the state.
    fn key(&self, o: u32, words: &mut Words) -> EsResult<GKey> {
        Ok(match self {
            Keyer::Code { r, missing_key, .. } => {
                if o >= r.col.dict().len() {
                    GKey::T(missing_key.clone().ok_or_else(|| internal("no missing key"))?)
                } else {
                    GKey::T(TKey::S(Arc::from(&*words.get(&r.col, o)?)))
                }
            }
            Keyer::Few {
                r, missing_key, codes, ..
            } => {
                let c = codes[o as usize];
                if c >= r.col.dict().len() {
                    GKey::T(missing_key.clone().ok_or_else(|| internal("no missing key"))?)
                } else {
                    GKey::T(TKey::S(Arc::from(&*words.get(&r.col, c)?)))
                }
            }
            Keyer::Num { keys, .. } => GKey::T(keys[o as usize].clone()),
            Keyer::Fixed {
                interval, offset, qmin, ..
            } => GKey::H(f2key((*qmin + o as i64) as f64 * interval + offset)),
            Keyer::Wide {
                interval,
                offset,
                wlo,
                d,
                qs,
                ..
            } => {
                let q = if o < *d { *wlo + o as i64 } else { qs[(o - *d) as usize] };
                GKey::H(f2key(q as f64 * interval + offset))
            }
            Keyer::Pieces { p, .. } => GKey::H(p.keys[o as usize]),
            Keyer::Dates { keys, .. } => GKey::H(keys[o as usize]),
            Keyer::Range { .. } | Keyer::Filters { .. } | Keyer::All | Keyer::Missing { .. } => GKey::I(o as usize),
        })
    }

    /// How the selected rows of block `b` fall into buckets.
    fn assign(&mut self, b: usize, sel: Sel, geo: &Geo, sc: &mut Scratch) -> EsResult<Assign> {
        let n = sel.rows.len();
        match self {
            Keyer::Code {
                r,
                missing,
                missing_key,
                takes,
            } => {
                let m = *r.meta(b);
                let mut one = |r: &Reader, c: u32| -> EsResult<Assign> {
                    let out = match takes {
                        Some(t) if c != NONE => !t.has(c, r, missing_key)?,
                        _ => c == NONE,
                    };
                    Ok(if out { Assign::Nothing } else { Assign::One(c) })
                };
                if m.null_count == 0 && m.has_minmax && m.min == m.max {
                    bump!(ONE_BUCKET_BLOCKS);
                    return one(r, m.min as u32);
                }
                if r.empty(b) {
                    return one(r, *missing);
                }
                r.load_rows(b, sel.rows)?;
                sc.ords.clear();
                if m.null_count == 0 {
                    sc.ords.extend(sel.rows.iter().map(|&i| r.c[i as usize]));
                } else {
                    let miss = *missing;
                    sc.ords
                        .extend(sel.rows.iter().map(|&i| if r.ok(i) { r.c[i as usize] } else { miss }));
                }
                if let Some(t) = takes {
                    for o in sc.ords.iter_mut().filter(|o| **o != NONE) {
                        if !t.has(*o, r, missing_key)? {
                            *o = NONE;
                        }
                    }
                }
                Ok(Assign::Rows)
            }
            Keyer::Few {
                r,
                missing,
                missing_key,
                filter,
                map,
                codes,
            } => {
                let m = *r.meta(b);
                let mut ord = |r: &Reader, c: u32| -> EsResult<u32> {
                    if c == NONE {
                        return Ok(NONE);
                    }
                    if let Some(&o) = map.get(&c) {
                        return Ok(o);
                    }
                    let takes = match filter {
                        Some(f) => accepts(f, c, r, missing_key)?,
                        None => true,
                    };
                    let o = if takes { codes.len() as u32 } else { NONE };
                    map.insert(c, o);
                    if takes {
                        codes.push(c);
                    }
                    Ok(o)
                };
                let one = |o: u32| match o {
                    NONE => Assign::Nothing,
                    o => Assign::One(o),
                };
                if m.null_count == 0 && m.has_minmax && m.min == m.max {
                    return Ok(one(ord(r, m.min as u32)?));
                }
                if r.empty(b) {
                    return Ok(one(ord(r, *missing)?));
                }
                r.load_rows(b, sel.rows)?;
                let miss = *missing;
                sc.ords.clear();
                for &i in sel.rows {
                    sc.ords.push(ord(r, if r.ok(i) { r.c[i as usize] } else { miss })?);
                }
                Ok(Assign::Rows)
            }
            Keyer::Num {
                r,
                filter,
                float,
                map,
                keys,
                missing,
                last,
            } => {
                r.load_rows(b, sel.rows)?;
                sc.ords.clear();
                for &i in sel.rows {
                    if !r.ok(i) {
                        sc.ords.push(*missing);
                        continue;
                    }
                    let bits = if *float {
                        r.f[i as usize].to_bits()
                    } else {
                        r.i[i as usize] as u64
                    };
                    if last.1 != NONE && last.0 == bits {
                        sc.ords.push(last.1);
                        continue;
                    }
                    let o = *map.entry(bits).or_insert_with(|| {
                        let key = if *float { TKey::F(bits) } else { TKey::I(bits as i64) };
                        if filter.as_ref().is_some_and(|f| !f.accepts(&key)) {
                            return NONE;
                        }
                        keys.push(key);
                        keys.len() as u32 - 1
                    });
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
                    r.load_rows(b, sel.rows)?;
                    sc.ords.clear();
                    sc.ords
                        .extend(sel.rows.iter().map(|&i| if r.ok(i) { o as u32 } else { NONE }));
                    return Ok(Assign::Rows);
                }
                r.load_rows(b, sel.rows)?;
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
            Keyer::Wide {
                r,
                interval,
                offset,
                wlo,
                d,
                map,
                qs,
            } => {
                let m = *r.meta(b);
                if r.empty(b) {
                    return Ok(Assign::Nothing);
                }
                let (interval, offset, wlo, d) = (*interval, *offset, *wlo, *d);
                let q = |v: f64| ((v - offset) / interval).floor() as i64;
                let mut ord = |q: i64| -> u32 {
                    let w = q.wrapping_sub(wlo);
                    if (0..d as i64).contains(&w) {
                        return w as u32;
                    }
                    let next = d + qs.len() as u32;
                    let o = *map.entry(q).or_insert(next);
                    if o == next {
                        qs.push(q);
                    }
                    o
                };
                let (a, z) = r.meta_f64(b);
                if m.has_minmax && q(a) == q(z) && !m.has_nan {
                    let o = ord(q(a));
                    if m.null_count == 0 {
                        bump!(ONE_BUCKET_BLOCKS);
                        return Ok(Assign::One(o));
                    }
                    r.load_rows(b, sel.rows)?;
                    sc.ords.clear();
                    sc.ords.extend(sel.rows.iter().map(|&i| if r.ok(i) { o } else { NONE }));
                    return Ok(Assign::Rows);
                }
                r.load_rows(b, sel.rows)?;
                sc.ords.clear();
                sc.ords.reserve(n);
                for &i in sel.rows {
                    sc.ords.push(if r.ok(i) { ord(q(r.f[i as usize])) } else { NONE });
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
                    r.load_rows(b, sel.rows)?;
                    sc.ords.clear();
                    sc.ords.extend(sel.rows.iter().map(|&i| if r.ok(i) { o } else { NONE }));
                    return Ok(Assign::Rows);
                }
                r.load_rows(b, sel.rows)?;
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
            Keyer::Dates { r, key, map, keys } => {
                if r.empty(b) {
                    return Ok(Assign::Nothing);
                }
                r.load_rows(b, sel.rows)?;
                sc.ords.clear();
                for &i in sel.rows {
                    if !r.ok(i) {
                        sc.ords.push(NONE);
                        continue;
                    }
                    let k = key.key(r.i[i as usize]);
                    sc.ords.push(*map.entry(k).or_insert_with(|| {
                        keys.push(k);
                        keys.len() as u32 - 1
                    }));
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
                    crate::util::paced(1 + sel.rows.len() / 8);
                    // (the rows of the block once for every bucket)
                    crate::memgov::tick("<agg>");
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
                        r.load_rows(b, sel.rows)?;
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
                    crate::util::paced(64);
                    // (the rows of the block once for every bucket)
                    crate::memgov::tick("<agg>");
                    let start = sc.grows.len();
                    // (a group of a few rows, of which there may be many, asks for each of them)
                    if sel.rows.len() > 64 {
                        let have = f.range_cardinality(lo..hi);
                        if have == 0 {
                            continue;
                        }
                        if have == (hi - lo) as u64 {
                            sc.grows.extend_from_slice(sel.rows);
                            sc.groups.push((j as u32, start..sc.grows.len(), sel.all));
                            continue;
                        }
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
            Keyer::All => Ok(Assign::One(0)),
            Keyer::Missing { r } => {
                if r.empty(b) {
                    return Ok(Assign::One(0));
                }
                if r.meta(b).null_count == 0 {
                    return Ok(Assign::Nothing);
                }
                r.load_rows(b, sel.rows)?;
                sc.ords.clear();
                sc.ords.extend(sel.rows.iter().map(|&i| if r.ok(i) { NONE } else { 0 }));
                Ok(Assign::Rows)
            }
        }
    }
}

/// The key function of a date histogram on integer instants, exactly the legacy one: the value as a double,
/// to the wall clock of the zone, then `month_floor` or `floor((v - offset) / interval) * interval +
/// offset`.
#[derive(Clone)]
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
    fn by(&self) -> super::Buckets<'_> {
        super::Buckets {
            interval: self.interval,
            offset: self.offset,
            months: self.months,
            zone: self.zone.as_ref(),
        }
    }
    fn of_local(&self, v: f64) -> f64 {
        self.by().of_local(v)
    }
    #[inline]
    fn key(&self, t: i64) -> i64 {
        f2key(self.by().key(t as f64))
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
            crate::util::paced(16);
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
        precision: u32,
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
            Kind::Metric {
                kind,
                field: name,
                missing,
            } => {
                let Some((_, col)) = field(ctx, st, name)? else {
                    return Ok(None);
                };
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
                        let maxabs = (lo as f64)
                            .abs()
                            .max((hi as f64).abs())
                            .max(missing.map_or(0.0, f64::abs));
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
            Kind::Cardinality {
                field: name,
                missing: None,
                precision,
                ..
            } => {
                let Some((_, col)) = field(ctx, st, name)? else {
                    return Ok(None);
                };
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
                    precision: *precision,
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
                r,
                kind,
                missing,
                maxabs,
                ..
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
            Acc::Card {
                r,
                kw,
                float,
                precision,
                ..
            } => Acc::Card {
                r: r.fresh()?,
                kw: *kw,
                float: *float,
                precision: *precision,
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
                r.load_rows(b, rows)?;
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
                r.load_rows(b, rows)?;
                let m = &mut mets[oi];
                if r.meta(b).null_count == 0 {
                    met_add_run(m, *kind, &r.f, rows);
                    return Ok(());
                }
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
                r.load_rows(b, rows)?;
                cnt[oi] += rows.iter().filter(|&&i| r.ok(i)).count() as u64;
            }
            Acc::Card { r, kw, float, seen, .. } => {
                let m = *r.meta(b);
                if r.empty(b) {
                    return Ok(());
                }
                if *kw && m.null_count == 0 && m.has_minmax && m.min == m.max {
                    seen.insert((o, m.min));
                    return Ok(());
                }
                r.load_rows(b, rows)?;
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
                r.load_rows(b, rows)?;
                let nulls = r.meta(b).null_count > 0;
                let vals = IntRows {
                    vals: &r.i,
                    valid: nulls.then_some(&r.valid[..]),
                    missing: *missing,
                    rows,
                    ords,
                };
                match kind {
                    MetricKind::ValueCount => vals.add::<false, false>(cnt, sum, min, max),
                    MetricKind::Sum | MetricKind::Avg => vals.add::<true, false>(cnt, sum, min, max),
                    _ => vals.add::<true, true>(cnt, sum, min, max),
                }
            }
            Acc::Float {
                r,
                kind,
                missing,
                mets,
                init,
            } => {
                r.load_rows(b, rows)?;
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
                    r.load_rows(b, rows)?;
                }
                for (k, &i) in rows.iter().enumerate() {
                    let o = ords[k];
                    if o != NONE && (!nulls || r.ok(i)) {
                        cnt[o as usize] += 1;
                    }
                }
            }
            Acc::Card { r, kw, float, seen, .. } => {
                if r.empty(b) {
                    return Ok(());
                }
                r.load_rows(b, rows)?;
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
        let Acc::Int { kind, maxabs, cnt, .. } = self else {
            return true;
        };
        if *kind == MetricKind::ValueCount || cnt.get(o).is_none_or(|c| *c == 0) {
            return true;
        }
        let St::Met(m) = into else { return false };
        m.sum.delta == 0.0 && m.sum.value.fract() == 0.0 && m.sum.value.abs() + cnt[o] as f64 * maxabs <= EXACT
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
                    m.min = lower(m.min, min[o] as f64);
                    m.max = higher(m.max, max[o] as f64);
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
fn meta_sum_bytes(m: &rdb_format::segment::BlockMeta) -> [u8; 16] {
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

/// The value of seen bits into a cardinality: a keyword code's value, a number's bits (the key of a long or
/// a double, hashed alike).
fn card_add(card: &mut Card, r: &Reader, kw: bool, precision: u32, bits: u64) -> EsResult<()> {
    if kw {
        card.add_str(precision, &r.col.dict().get_str(bits as u32)?);
    } else {
        card.add_bits(precision, bits);
    }
    Ok(())
}

// ------------------------------------------------------------------ tables

/// A root aggregation whose sub-aggregations are leaves (or a leaf alone: `keyer` none, one ordinal),
/// collected into dense tables per ordinal and written back once per segment.
pub(super) struct Table {
    keyer: Option<Keyer>,
    accs: Vec<Acc>,
    /// the place of `accs[0]` among the sub-aggregations (a table split off another one: [`Table::split`])
    first: usize,
    cnt: Vec<u64>,
}

impl Table {
    fn new(keyer: Option<Keyer>, mut accs: Vec<Acc>, n: usize) -> Table {
        // (every accumulator has a place for every key from the start)
        crate::memgov::take(n.saturating_mul(8 + 48 * accs.len()), "<agg>");
        for a in accs.iter_mut() {
            a.size(n);
        }
        Table {
            keyer,
            accs,
            first: 0,
            cnt: vec![0; n],
        }
    }

    /// Splits the second half of the accumulators off into a table of their own with the same keys. Each
    /// accumulator still sees every row in order, so the two tables can be collected at the same time and
    /// hold what one would ([`Table::join`]).
    fn split(&mut self) -> EsResult<Option<Table>> {
        let keyer = match &self.keyer {
            None => return Ok(None),
            Some(k) => match k.twin()? {
                Some(k) => Some(k),
                None => return Ok(None),
            },
        };
        let first = self.accs.len().div_ceil(2);
        Ok(Some(Table {
            keyer,
            accs: self.accs.split_off(first),
            first,
            cnt: vec![0; self.cnt.len()],
        }))
    }

    fn join(&mut self, other: Table) {
        debug_assert_eq!(self.cnt, other.cnt);
        self.accs.extend(other.accs);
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
    fn collect(&mut self, docs: &Rows, geo: &Geo, blocks: Range<usize>, base: Option<&St>) -> EsResult<()> {
        let mut sc = Scratch::default();
        let Table {
            keyer,
            accs,
            first,
            cnt,
        } = self;
        // the buckets double accumulators continue from, by ordinal: looked up once, not once per accumulator
        let known: std::cell::RefCell<(FxHashMap<u32, Option<&Bucket>>, Words)> = Default::default();
        walk(docs, geo, blocks, &mut |b, sel| {
            let a = match keyer.as_mut() {
                None => Assign::One(0),
                Some(k) => k.assign(b, sel, geo, &mut sc)?,
            };
            if let Some(k) = keyer.as_ref().filter(|k| k.grows()) {
                // keys met as they come: grow the tables
                let n = k.ords();
                if n > cnt.len() {
                    crate::memgov::made((n - cnt.len()).saturating_mul(8 + 48 * accs.len()), "<agg>");
                    cnt.resize(n, 0);
                    accs.iter_mut().for_each(|a| a.size(n));
                }
            }
            let keyer = keyer.as_ref();
            for (j, acc) in accs.iter_mut().enumerate() {
                crate::util::paced(1 + sel.rows.len() / 8);
                let carry = |o: u32| carry_met(*first + j, keyer, o, base, &known);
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
                    count_rows(&sc.ords, cnt);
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
        // (nothing to add to yet: no key is looked up)
        if no_buckets(s) {
            return Ok(true);
        }
        let mut words = Words::default();
        for (o, &c) in self.cnt.iter().enumerate() {
            if c == 0 {
                continue;
            }
            crate::util::paced(1);
            let Some(b) = bucket_of(s, &k.key(o as u32, &mut words)?) else {
                continue;
            };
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
            if let Acc::Card {
                r, kw, precision, seen, ..
            } = a
            {
                if let St::Card(card) = s {
                    for &(_, bits) in seen {
                        crate::util::paced(1);
                        card_add(card, r, *kw, *precision, bits)?;
                    }
                }
                return Ok(());
            }
            return a.write(0, s);
        };
        // cardinality values per ordinal
        let mut cards: Vec<FxHashMap<u32, Vec<CardVal>>> = Vec::with_capacity(self.accs.len());
        for a in &self.accs {
            cards.push(match a {
                Acc::Card { r, kw, seen, .. } => card_values(r, *kw, seen)?,
                _ => FxHashMap::default(),
            });
        }
        // keyword codes the `include` rules out form no bucket anyway (the missing bucket is past the codes)
        let all = 0..self.cnt.len();
        let mut words = Words::default();
        if let Keyer::Few { r, codes, .. } = k {
            // buckets are made in the order of their codes, as below
            let n = r.col.dict().len();
            let (lo, hi) = code_range(d, r)?.unwrap_or((0, n));
            let mut by: Vec<(u32, usize)> = codes.iter().copied().zip(0..).collect();
            by.retain(|&(c, _)| c >= n || (lo..hi).contains(&c));
            by.sort_unstable();
            return by
                .into_iter()
                .try_for_each(|(_, o)| self.write_bucket(o, k, &mut words, &mut cards, d, s));
        }
        let (head, tail) = match k {
            Keyer::Code { r, .. } => match code_range(d, r)? {
                Some((lo, hi)) => {
                    let n = (r.col.dict().len() as usize).min(all.end);
                    ((lo as usize).min(n)..(hi as usize).min(n), n..all.end)
                }
                None => (all, 0..0),
            },
            _ => (all, 0..0),
        };
        head.chain(tail)
            .try_for_each(|o| self.write_bucket(o, k, &mut words, &mut cards, d, s))
    }

    /// Writes ordinal `o` back into its bucket, if a row fell into it.
    fn write_bucket(
        &self,
        o: usize,
        k: &Keyer,
        words: &mut Words,
        cards: &mut [FxHashMap<u32, Vec<CardVal>>],
        d: &AggDef,
        s: &mut St,
    ) -> EsResult<()> {
        let c = self.cnt[o];
        if c == 0 {
            return Ok(());
        }
        crate::util::paced(1);
        let key = k.key(o as u32, words)?;
        // (counts from an index are of every key)
        if let (Kind::Terms { filter: Some(f), .. }, GKey::T(key)) = (&d.kind, &key) {
            if !f.accepts(key) {
                return Ok(());
            }
        }
        let b = bucket_mut(d, s, key)?;
        b.count += c;
        for (j, a) in self.accs.iter().enumerate() {
            if let Acc::Card { precision, .. } = a {
                if let (St::Card(card), Some(vals)) = (&mut b.subs[j], cards[j].remove(&(o as u32))) {
                    vals.into_iter().for_each(|v| v.add_to(card, *precision));
                }
                continue;
            }
            a.write(o, &mut b.subs[j])?;
        }
        Ok(())
    }
}

/// A value of a `cardinality`, read from the segment's dictionary and hashed ([`Card::add_str`]).
#[derive(Clone)]
enum CardVal {
    Hash(u64),
    Key(TKey),
}

impl CardVal {
    fn of(s: &str) -> CardVal {
        match Card::hash_of(s) {
            Some(h) => CardVal::Hash(h),
            None => CardVal::Key(TKey::S(Arc::from(s))),
        }
    }
    fn add_to(self, card: &mut Card, precision: u32) {
        match self {
            CardVal::Hash(h) => card.add_hash(precision, h),
            CardVal::Key(k) => {
                card.keys.insert(k);
            }
        }
    }
}

/// The values of a dictionary: those of codes that ascend are read a chunk at a time, each looked up once.
#[derive(Default)]
struct Words {
    at: Option<(usize, Arc<rdb_format::StrVec>)>,
    /// the chunks looked up
    #[cfg(test)]
    chunks: usize,
}

impl Words {
    fn get(&mut self, col: &Col, c: u32) -> EsResult<std::borrow::Cow<'_, str>> {
        let per = rdb_format::SegmentReader::dict_chunk_len();
        let (ci, i) = (c as usize / per, c as usize % per);
        if self.at.as_ref().is_none_or(|(x, _)| *x != ci) {
            self.at = Some((ci, col.dict().chunk(ci)?));
            #[cfg(test)]
            {
                self.chunks += 1;
            }
        }
        match &self.at {
            Some((_, chunk)) if i < chunk.len() => Ok(String::from_utf8_lossy(chunk.get(i))),
            _ => Err(internal("dictionary code out of range")),
        }
    }
}

/// `f` of the dictionary values with the codes `codes` (ascending, repeats allowed).
fn for_codes(col: &Col, codes: impl Iterator<Item = u32>, mut f: impl FnMut(u32, &str)) -> EsResult<()> {
    let mut words = Words::default();
    for c in codes {
        crate::util::paced(1);
        f(c, &words.get(col, c)?);
    }
    Ok(())
}

/// The values seen per ordinal, the dictionary read in the order of the codes.
fn card_values(r: &Reader, kw: bool, seen: &FxHashSet<(u32, u64)>) -> EsResult<FxHashMap<u32, Vec<CardVal>>> {
    // (beside the set: a pair, a code, and the value in a list that grows)
    crate::memgov::check_room(seen.len() * (2 * std::mem::size_of::<CardVal>() + 16), "<agg>")?;
    let mut by: FxHashMap<u32, Vec<CardVal>> = FxHashMap::default();
    if !kw {
        for &(o, bits) in seen {
            let v = CardVal::Hash(crate::hll::mix64(bits));
            by.entry(o).or_default().push(v);
        }
        return Ok(by);
    }
    let mut pairs: Vec<(u32, u32)> = seen.iter().map(|&(o, c)| (c as u32, o)).collect();
    pairs.sort_unstable();
    let mut codes: Vec<u32> = pairs.iter().map(|p| p.0).collect();
    codes.dedup();
    let mut i = 0;
    for_codes(&r.col, codes.into_iter(), |c, s| {
        let v = CardVal::of(s);
        while i < pairs.len() && pairs[i].0 == c {
            by.entry(pairs[i].1).or_default().push(v.clone());
            i += 1;
        }
    })?;
    Ok(by)
}

/// The integers of the selected rows of a block and the ordinals of these rows. The loops over them are functions
/// of their own, with every table a local slice: inside `Acc::add_rows` the compiler reads the address and the
/// length of each table again for every row, and their speed depended on the code around them.
struct IntRows<'a> {
    vals: &'a [i64],
    /// `None`: every row has a value
    valid: Option<&'a [u64]>,
    missing: Option<i64>,
    rows: &'a [u32],
    ords: &'a [u32],
}

impl IntRows<'_> {
    /// `SUM`: the values are added up; `EXT`: their extremes are kept too (read for `min`, `max` and `stats` only).
    #[inline(never)]
    fn add<const SUM: bool, const EXT: bool>(
        &self,
        cnt: &mut [u64],
        sum: &mut [i64],
        min: &mut [i64],
        max: &mut [i64],
    ) {
        let n = cnt.len();
        let (sum, min, max) = (&mut sum[..n], &mut min[..n], &mut max[..n]);
        let (vals, missing) = (self.vals, self.missing);
        let mut put = |o: u32, v: i64| {
            let o = o as usize;
            cnt[o] += 1;
            if SUM {
                sum[o] += v;
            }
            if EXT {
                min[o] = min[o].min(v);
                max[o] = max[o].max(v);
            }
        };
        match self.valid {
            None => {
                for (&i, &o) in self.rows.iter().zip(self.ords) {
                    if o != NONE {
                        put(o, vals[i as usize]);
                    }
                }
            }
            Some(valid) => {
                for (&i, &o) in self.rows.iter().zip(self.ords) {
                    if o == NONE {
                        continue;
                    }
                    if (valid[(i >> 6) as usize] >> (i & 63)) & 1 == 1 {
                        put(o, vals[i as usize]);
                    } else if let Some(x) = missing {
                        put(o, x);
                    }
                }
            }
        }
    }
}

/// Counts every row in the table of its ordinal.
#[inline(never)]
fn count_rows(ords: &[u32], cnt: &mut [u64]) {
    for &o in ords {
        if o != NONE {
            cnt[o as usize] += 1;
        }
    }
}

/// The state a double accumulator of sub-aggregation `j` (`keyer` some) or of the root continues from for
/// ordinal `o`: the bucket's as it stands before the segment, a new one for a bucket not made yet. `known`: the
/// buckets looked up so far.
fn carry_met<'s>(
    j: usize,
    keyer: Option<&Keyer>,
    o: u32,
    base: Option<&'s St>,
    known: &std::cell::RefCell<(FxHashMap<u32, Option<&'s Bucket>>, Words)>,
) -> EsResult<Met> {
    let Some(base) = base else {
        return Err(internal("a double sum without its state"));
    };
    let st = match keyer {
        None => Some(base),
        Some(_) if no_buckets(base) => None,
        Some(k) => {
            let (known, words) = &mut *known.borrow_mut();
            let b = match known.get(&o) {
                Some(b) => *b,
                None => {
                    let b = bucket_of(base, &k.key(o, words)?);
                    known.insert(o, b);
                    b
                }
            };
            b.map(|b| &b.subs[j])
        }
    };
    Ok(match st {
        Some(St::Met(m)) => m.clone(),
        _ => Met::default(),
    })
}

/// Whether no bucket of a bucket aggregation was made yet, where they are made for the keys met.
fn no_buckets(s: &St) -> bool {
    match s {
        St::Terms { buckets, .. } => buckets.is_empty(),
        St::Hist(h, _) => h.is_empty(),
        _ => false,
    }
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

/// The counts of a table without accumulators whose buckets are row sets (`filter`, `filters`) or every
/// selected row (`global`), taken from the bitmaps at once instead of a walk over the blocks. `false`: not
/// applicable here.
fn bitmap_counts(t: &mut Table, docs: &RoaringBitmap) -> bool {
    if !t.accs.is_empty() {
        return false;
    }
    match &t.keyer {
        Some(Keyer::Filters { docs: fs, .. }) => {
            for (o, f) in fs.iter().enumerate() {
                t.cnt[o] = docs.intersection_len(f);
            }
            true
        }
        Some(Keyer::All) => {
            t.cnt[0] = docs.len();
            true
        }
        _ => false,
    }
}

/// The pieces of a histogram [`vix_counts`] asks the index for, however few rows they have.
const MANY_PIECES: u64 = 4096;

/// Plan task 5.2: the counts of a histogram without sub-aggregations on an integer or date column, taken
/// from the column's value index instead of the rows, when the selection is every live row of the segment
/// or exactly the rows whose key is in `kr` (the query compiled for the segment, a range on that same
/// column). The values of each ordinal are cut by the keyer's own key function (the pieces of a calendar or
/// zoned histogram; the first value of each ordinal of a fixed interval from that expression, checked, or
/// by bisection over it), so buckets and keys are those of the block walk; only the pieces within the
/// query's range are counted, each with a value costs about one `ValueIndex::count` per halving, and a
/// span without values one. `sel`: the number of selected rows. Deleted rows are read and taken out of
/// their bucket. The counts must add up to the selection (the rows with a value, for every live row):
/// otherwise nothing is kept and the block walk runs. `false`: not applicable here.
fn vix_counts(t: &mut Table, st: &SegState, sel: u64, kr: Option<crate::exec::KeyRange>) -> EsResult<bool> {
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
    let all = sel + dels == rows;
    let (qlo, qhi) = match kr {
        _ if all => (i64::MIN, i64::MAX),
        Some(q) if q.col == r.col.id() && q.kind == VxKind::I64 => (q.lo, q.hi),
        _ => return Ok(false),
    };
    // deleted rows are looked up one by one: a segment with many is walked instead
    if dels > 4096 && dels * 8 > sel {
        return Ok(false);
    }
    let Some(vx) = st.seg.vix(r.col.id())? else {
        return Ok(false);
    };
    if vx.kind() != VxKind::I64 || vx.multi() {
        return Ok(false);
    }
    let Some((lo, hi)) = r.range_i64() else {
        return Ok(false);
    };
    if !((lo as f64).abs() < EXACT && (hi as f64).abs() < EXACT) {
        return Ok(false);
    }
    // the values counted: the segment's range within the query's
    let (a0, z0) = (lo.max(qlo), hi.min(qhi));
    // piece `i` of the value range (`0..np`) holds the values `first(i)..first(i + 1)` and has ordinal `ord(i)`:
    // the pieces of a calendar or zoned histogram, the ordinals of a fixed interval
    let fixed = match &*k {
        Keyer::Pieces { .. } => None,
        Keyer::Fixed {
            interval,
            offset,
            qmin,
            n,
            ..
        } => Some((*interval, *offset, *qmin, *n)),
        _ => return Ok(false),
    };
    let pieces = match &*k {
        Keyer::Pieces { p, .. } => Some(p.clone()),
        _ => None,
    };
    let np = match (fixed, &pieces) {
        (Some(f), _) => f.3 as usize,
        (_, Some(p)) => p.starts.len(),
        _ => return Ok(false),
    };
    // the smallest value in [lo, hi + 1] of piece `i` or later (`hi + 1`: none)
    let first = |i: usize| -> i64 {
        if i == 0 {
            return lo;
        }
        if i >= np {
            return hi.saturating_add(1);
        }
        match (fixed, &pieces) {
            (Some((interval, offset, qmin, _)), _) => {
                let want = qmin + i as i64;
                let q = |v: i64| ((v as f64 - offset) / interval).floor() as i64;
                // where the expression says the ordinal starts, corrected by a step or two of rounding;
                // bisection when that does not settle it
                let g = ((want as f64 * interval + offset).ceil() as i64).clamp(lo, hi.saturating_add(1));
                for x in [g, g - 1, g + 1, g - 2, g + 2] {
                    if x > lo && x <= hi && q(x) >= want && q(x - 1) < want {
                        return x;
                    }
                }
                let (mut a, mut z) = (lo, hi.saturating_add(1));
                if q(lo) >= want {
                    return lo;
                }
                while z - a > 1 {
                    let mid = a + (z - a) / 2;
                    if q(mid) >= want {
                        z = mid;
                    } else {
                        a = mid;
                    }
                }
                z
            }
            (_, Some(p)) => p.starts[i],
            _ => unreachable!(),
        }
    };
    let ord_of = |i: usize| -> u32 {
        match &pieces {
            Some(p) => p.ords[i],
            None => i as u32,
        }
    };
    // the pieces holding a0 and z0
    let piece_of = |v: i64| -> usize {
        match (fixed, &pieces) {
            (Some((interval, offset, qmin, n)), _) => {
                let mut i =
                    ((((v as f64 - offset) / interval).floor() as i64 - qmin).max(0) as usize).min(n as usize - 1);
                // the expression of the keys is monotone; `first` decides at the edges
                while i > 0 && first(i) > v {
                    i -= 1;
                }
                while i + 1 < np && first(i + 1) <= v {
                    i += 1;
                }
                i
            }
            (_, Some(p)) => p.starts.partition_point(|&s| s <= v).saturating_sub(1),
            _ => unreachable!(),
        }
    };
    // pieces with a value: (first value counted, ordinal), increasing; a span of pieces without one costs a
    // single count however many keys it covers (outliers stretch a segment's range over many empty keys)
    let mut cuts: Vec<(i64, u32)> = Vec::new();
    let (n, ords) = (t.cnt.len(), &mut t.cnt);
    let (mut asked, mut found) = (0u64, 0u64);
    if a0 <= z0 && np > 0 {
        let (pa, pz) = (piece_of(a0), piece_of(z0));
        let mut stack = vec![(pa, pz)];
        while let Some((x, y)) = stack.pop() {
            let va = first(x).max(a0);
            let vz = (first(y + 1) - 1).min(z0);
            if va > vz {
                continue;
            }
            crate::util::paced(8);
            asked += 1;
            // (pieces of few rows each: the walk over the blocks reads them sooner)
            if asked > MANY_PIECES && asked * 8 > found {
                bump!(VIX_LEFT);
                ords.iter_mut().for_each(|c| *c = 0);
                return Ok(false);
            }
            let c = vx.count(Some(va), Some(vz));
            if c == 0 {
                continue;
            }
            if x == y {
                found += c;
                let o = ord_of(x);
                if (o as usize) >= n {
                    return Ok(false);
                }
                ords[o as usize] += c;
                cuts.push((va, o));
                continue;
            }
            // the left half is popped first: cuts come out in value order
            let mid = x + (y - x) / 2;
            stack.push((mid + 1, y));
            stack.push((x, mid));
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
        crate::util::paced(1);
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
        match j
            .checked_sub(1)
            .map(|j| cuts[j].1 as usize)
            .and_then(|o| ords.get_mut(o))
        {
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
        Some(sel)
    };
    if !ok || Some(ords.iter().sum::<u64>()) != want {
        ords.iter_mut().for_each(|c| *c = 0);
        return Ok(false);
    }
    Ok(true)
}

/// The codes `[lo, hi)` of a keyword `terms` aggregation that its `include` can accept: the dictionary is
/// sorted, so the terms with the pattern's literal start are one run of codes. `None`: all codes.
fn code_range(d: &AggDef, r: &Reader) -> EsResult<Option<(u32, u32)>> {
    let Kind::Terms { filter: Some(f), .. } = &d.kind else {
        return Ok(None);
    };
    let Some(p) = f.required_prefix() else { return Ok(None) };
    let dict = r.col.dict();
    let lo = dict.rank(p.as_bytes(), false)?;
    // the least byte string above every string with this start
    let mut up = p.as_bytes().to_vec();
    while up.last() == Some(&0xff) {
        up.pop();
    }
    let hi = match up.last_mut() {
        Some(b) => {
            *b += 1;
            dict.rank(&up, false)?
        }
        None => dict.len(),
    };
    Ok(Some((lo, hi.max(lo))))
}

/// Plan task 5.2: the counts of a keyword `terms` aggregation without sub-aggregations over every live row
/// of the segment (`sel` of them), from the value index of the column: the entries per dictionary code
/// (`ValueIndex::keys`; the code is the bucket's ordinal), the rows without a value for `missing`. Deleted
/// rows are read and taken out of their bucket. The counts must add up to the selection, otherwise nothing
/// is kept and the block walk runs. `false`: not applicable here.
fn vix_terms(t: &mut Table, d: &AggDef, st: &SegState, sel: u64) -> EsResult<bool> {
    use crate::vix::VxKind;
    if !t.accs.is_empty() {
        return Ok(false);
    }
    let Some(Keyer::Code { r, missing, .. }) = t.keyer.as_mut() else {
        return Ok(false);
    };
    let rows = st.seg.rows as u64;
    let deletes = st.deletes.as_ref().filter(|x| !x.is_empty());
    let dels = deletes.map_or(0, |x| x.len());
    if sel + dels != rows || (dels > 4096 && dels * 8 > sel) {
        return Ok(false);
    }
    let Some(vx) = st.seg.vix(r.col.id())? else {
        return Ok(false);
    };
    if vx.kind() != VxKind::Code || vx.multi() {
        return Ok(false);
    }
    let missing = *missing;
    let range = code_range(d, r)?;
    let cnt = &mut t.cnt;
    let (lo, hi) = range.unwrap_or((0, u32::MAX));
    for (key, n) in vx.keys_from(lo as i64) {
        crate::util::paced(1);
        if key >= hi as i64 {
            break;
        }
        match cnt.get_mut(key as usize) {
            Some(c) if key >= 0 => *c += n,
            _ => {
                cnt.iter_mut().for_each(|c| *c = 0);
                return Ok(false);
            }
        }
    }
    let inside = |c: u32| lo <= c && c < hi;
    // deleted rows: out of their bucket
    let br = st.seg.reader.block_rows().max(1) as u32;
    let mut dead_nulls = 0u64;
    let mut ok = true;
    for row in deletes.into_iter().flat_map(|x| x.iter()) {
        crate::util::paced(1);
        r.load((row / br) as usize)?;
        let i = row % br;
        if !r.ok(i) {
            dead_nulls += 1;
            continue;
        }
        let code = r.c[i as usize];
        if !inside(code) {
            continue;
        }
        match cnt.get_mut(code as usize) {
            Some(c) if *c > 0 => *c -= 1,
            _ => {
                ok = false;
                break;
            }
        }
    }
    // the live rows without a value
    let nulls = (rows - vx.row_count()).checked_sub(dead_nulls);
    if ok && missing != NONE {
        match (nulls, cnt.get_mut(missing as usize)) {
            (Some(n), Some(c)) => *c += n,
            _ => ok = false,
        }
    }
    // with a range only the codes in it are counted; the deletes check them then
    let want = if range.is_some() {
        Some(cnt.iter().sum::<u64>())
    } else if missing != NONE {
        Some(sel)
    } else {
        nulls.map(|n| sel - n.min(sel))
    };
    if !ok || Some(cnt.iter().sum::<u64>()) != want {
        cnt.iter_mut().for_each(|c| *c = 0);
        return Ok(false);
    }
    Ok(true)
}

/// A root `cardinality` over a single-valued keyword column: the dictionary values of the selected rows,
/// marked by code in a bitset (the table's set of `(ordinal, code)` pairs holds the same codes). When every
/// row of the segment is selected they are the codes some row holds, from the segment's code counts.
fn root_keyword_cardinality(
    col: u32,
    precision: u32,
    card: &mut Card,
    st: &SegState,
    docs: &RoaringBitmap,
) -> EsResult<()> {
    bump!(ROOT_CARD);
    let dv = st.seg.dv(col)?;
    let Dv::K { codes, valid, dict } = &*dv else {
        return Ok(());
    };
    let mut bits = vec![0u64; dict.len().div_ceil(64)];
    let counts = match docs.len() == st.seg.rows as u64 {
        true => st.seg.code_counts(col)?,
        false => None,
    };
    match counts {
        Some(cc) => {
            for (c, &n) in cc.0.iter().enumerate() {
                if n > 0 {
                    bits[c >> 6] |= 1 << (c & 63);
                }
            }
        }
        None => {
            for row in docs {
                crate::util::paced(1);
                let r = row as usize;
                if r < codes.len() && valid.as_ref().is_none_or(|v| v.get(r)) {
                    let c = codes[r] as usize;
                    bits[c >> 6] |= 1 << (c & 63);
                }
            }
        }
    }
    for (w, &word) in bits.iter().enumerate() {
        crate::util::paced(1 + word.count_ones() as usize);
        let mut b = word;
        while b != 0 {
            let c = w * 64 + b.trailing_zeros() as usize;
            b &= b - 1;
            // hashed now: the estimate needs only the hashes (ES too hashes each ordinal of a segment once)
            card.add_arc(precision, &dict[c]);
        }
    }
    Ok(())
}

/// Selections below one row in this many read the codes of a root `cardinality` from the blocks instead of the whole
/// column ([`few_keyword_cardinality`]).
const CARD_FEW: u64 = 16;

/// [`root_keyword_cardinality`] over few rows of the segment: their codes from the column's blocks, the values from
/// the chunks of the dictionary that hold them; nothing is read or kept for the column as a whole.
fn few_keyword_cardinality(t: &mut Table, card: &mut Card, docs: &Rows, geo: &Geo) -> EsResult<()> {
    bump!(FEW_CARD);
    let [Acc::Card { r, precision, .. }] = t.accs.as_mut_slice() else {
        return Err(internal("a cardinality expected"));
    };
    let precision = *precision;
    let mut codes: Vec<u32> = Vec::with_capacity(docs.len() as usize);
    walk(docs, geo, 0..geo.blocks, &mut |b, sel| {
        if r.empty(b) {
            return Ok(());
        }
        r.load_rows(b, sel.rows)?;
        codes.extend(sel.rows.iter().filter(|&&i| r.ok(i)).map(|&i| r.c[i as usize]));
        Ok(())
    })?;
    codes.sort_unstable();
    codes.dedup();
    for_codes(&r.col, codes.into_iter(), |_, s| card.add_str(precision, s))
}

/// Collects a table over a segment: in parallel parts when its accumulators are order-free and the
/// segment is large, then written back (again row by row in integers' place when a sum would not be
/// exact).
fn run_table(
    mut t: Table,
    d: &AggDef,
    s: &mut St,
    ctx: &ShardCtx<'_>,
    st: &SegState,
    docs: &Rows,
    geo: &Geo,
) -> EsResult<()> {
    bump!(TABLES);
    if let (
        None,
        [Acc::Card {
            r, kw: true, precision, ..
        }],
        St::Card(card),
    ) = (&t.keyer, t.accs.as_slice(), &mut *s)
    {
        if docs.len().saturating_mul(CARD_FEW) < st.seg.rows as u64 {
            return few_keyword_cardinality(&mut t, card, docs, geo);
        }
        return root_keyword_cardinality(r.col.id(), *precision, card, st, docs);
    }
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
                mode.run(|| tab.collect(docs, geo, blocks, None))
            })?;
            for x in tables {
                t.absorb(x);
            }
            done = true;
        }
    }
    if !done && spare_threads(ctx) && t.accs.len() > 1 && docs.len() * t.accs.len() as u64 >= PAR_VALUES {
        // the accumulators on two threads, the rows in order for each of them
        if let Some(mut other) = t.split()? {
            bump!(TABLES_SPLIT);
            let mode = crate::exec::Mode::current();
            let base = &*s;
            let part = |t: &mut Table| mode.run(|| t.collect(docs, geo, 0..geo.blocks, Some(base)));
            let (a, b) = rayon::join(|| part(&mut t), || part(&mut other));
            a?;
            b?;
            t.join(other);
            done = true;
        }
    }
    if !done {
        t.collect(docs, geo, 0..geo.blocks, Some(&*s))?;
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
            Some(_) => {
                let keyer =
                    Keyer::compile(d, ctx, st, docs.len())?.ok_or_else(|| internal("keys no longer compile"))?;
                Some(keyer.for_rows(docs.len()))
            }
        };
        let n = keyer.as_ref().map_or(1, Keyer::ords);
        t = Table::new(keyer, accs, n);
        t.collect(docs, geo, 0..geo.blocks, Some(&*s))?;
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
    fn compile_with(d: &AggDef, keyer: Keyer, ctx: &ShardCtx<'_>, st: &SegState, sel: u64) -> EsResult<Option<Tree>> {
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
            let Some(k) = Keyer::compile(sd, ctx, st, sel)? else {
                return Ok(None);
            };
            match Tree::compile_with(sd, k, ctx, st, sel)? {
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
        let mut words = Words::default();
        for (o, rows, all) in groups {
            crate::util::paced(1 + rows.len() * self.subs.len());
            let key = self.keyer.key(o, &mut words)?;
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
            r.load_rows(b, sel.rows)?;
            if r.meta(b).null_count == 0 {
                met_add_run(m, *kind, &r.f, sel.rows);
                return Ok(());
            }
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
            r.load_rows(b, sel.rows)?;
            m.count += sel.rows.iter().filter(|&&i| r.ok(i)).count() as u64;
            Ok(())
        }
        (
            Acc::Card {
                r,
                kw,
                float,
                precision,
                ..
            },
            St::Card(card),
        ) => {
            if r.empty(b) {
                return Ok(());
            }
            r.load_rows(b, sel.rows)?;
            let mut bits: Vec<u64> = sel
                .rows
                .iter()
                .filter(|&&i| r.ok(i))
                .map(|&i| card_bits(r, *kw, *float, i))
                .collect();
            bits.sort_unstable();
            bits.dedup();
            for x in bits {
                card_add(card, r, *kw, *precision, x)?;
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
    fn compile(d: &AggDef, path: &str, ctx: &ShardCtx<'a>, st: &SegState, sel: u64) -> EsResult<Option<Plan<'a>>> {
        if d.subs
            .iter()
            .any(|s| !matches!(s.kind, Kind::Nested { .. }) && !leaf_or_bucket(s))
        {
            return Ok(None);
        }
        let Some(level) = crate::nested::agg_down(ctx, st, path)? else {
            return Ok(Some(Plan::Nested(Box::new(NestedPlan {
                level: None,
                plans: Vec::new(),
            }))));
        };
        // (as many objects as the selected documents have on average: it is for the size of tables only)
        let share = sel.min(st.seg.rows as u64) as f64 / st.seg.rows.max(1) as f64;
        let objects = (level.st.seg.rows as f64 * share).ceil() as u64;
        let mut plans = Vec::with_capacity(d.subs.len());
        for sd in &d.subs {
            match plan(sd, &level.ctx, &level.st, true, objects)? {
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
        let St::One(b) = s else {
            return Err(internal("nested state"));
        };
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
                crate::util::paced(1);
                let start = at + join[at..].partition_point(|r| *r < p);
                let len = join[start..].partition_point(|r| *r == p);
                if len > 0 {
                    objs.insert_range(start as u32..(start + len) as u32);
                }
                at = start + len;
            }
        }
        b.count += objs.len();
        let objs = Rows::new(&objs);
        for ((sd, p), ss) in d.subs.iter().zip(self.plans).zip(b.subs.iter_mut()) {
            run(p, sd, ss, &level.ctx, &level.st, &objs, None)?;
        }
        Ok(())
    }
}

// ------------------------------------------------------------------ auto_date_histogram

/// A root `auto_date_histogram` without sub-aggregations: documents in row order through
/// [`autodate::AutoRun`]; a block whose values round to one key at the current rounding counts at once.
pub(super) struct AutoPlan {
    r: Reader,
    missing: Option<i64>,
    float: bool,
}

impl AutoPlan {
    /// `format`: that of the aggregation.
    fn compile<'a>(
        def: &autodate::AutoDef,
        format: Option<&str>,
        ctx: &ShardCtx<'_>,
        st: &SegState,
    ) -> EsResult<Option<Plan<'a>>> {
        if def.target() > autodate::MAX_TARGET {
            return Ok(None);
        }
        let mapped = ctx.mapping.get(&def.field);
        let Some(f) = mapped.filter(|_| ctx.runtime_field(&def.field).is_none()) else {
            return Ok(None);
        };
        // (booleans are read row by row: their two values make one bucket)
        if !(f.ty.is_numeric() || matches!(f.ty, FType::Date { .. }))
            || super::scripts::is_computed(f)
            || st.seg.multi.contains_key(&f.col)
        {
            return Ok(None);
        }
        let Some(col) = Col::open(&st.seg, f.col)? else {
            return Ok(None);
        };
        let missing = def.missing_value(Some(&f.ty), format)?;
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

    /// [`AutoPlan::run`] over the live rows whose value is in `[lo, hi]` (the query of the segment is that
    /// key range on this column), read from the column's blocks instead of a row set; the same rows in the
    /// same order, so the same state.
    fn run_range(mut self, d: &AggDef, s: &mut St, st: &SegState, lo: i64, hi: i64) -> EsResult<()> {
        bump!(AUTO);
        let St::X(x) = s else {
            return Err(internal("auto_date_histogram state"));
        };
        let ext::XSt::Auto(auto) = &mut **x else {
            return Err(internal("auto_date_histogram state"));
        };
        let Kind::X(xd) = &d.kind else {
            return Err(internal("auto_date_histogram definition"));
        };
        let ext::XDef::AutoDate(def) = &**xd else {
            return Err(internal("auto_date_histogram definition"));
        };
        let monotone = matches!(def.zone(), crate::tz::Zone::Fixed(_));
        let mut run = autodate::AutoRun::new(auto, def);
        let r = &mut self.r;
        let geo = Geo::of(&st.seg);
        let dels = st.deletes.as_ref().filter(|x| !x.is_empty());
        for b in 0..geo.blocks {
            let m = *r.meta(b);
            if !m.has_minmax {
                continue;
            }
            let (a, z) = (m.min as i64, m.max as i64);
            if z < lo || a > hi {
                continue;
            }
            let (rl, rh) = geo.span(b);
            let n = (rh - rl) as usize;
            crate::memgov::check_search("<agg>")?;
            crate::util::paced(n);
            let dead = dels.map_or(0, |x| x.range_cardinality(rl..rh));
            if lo <= a && z <= hi && m.null_count == 0 && dead == 0 {
                if monotone && run.many(a, z, n as u64)? {
                    bump!(ONE_BUCKET_BLOCKS);
                    continue;
                }
                r.load(b)?;
                for &v in &r.i[..n] {
                    run.one(v);
                }
                continue;
            }
            r.load(b)?;
            for i in 0..n as u32 {
                let v = r.i[i as usize];
                if r.ok(i) && lo <= v && v <= hi && !(dead > 0 && dels.is_some_and(|x| x.contains(rl + i))) {
                    run.one(v);
                }
            }
        }
        Ok(())
    }

    fn run(mut self, d: &AggDef, s: &mut St, docs: &Rows, geo: &Geo) -> EsResult<()> {
        bump!(AUTO);
        let St::X(x) = s else {
            return Err(internal("auto_date_histogram state"));
        };
        let ext::XSt::Auto(auto) = &mut **x else {
            return Err(internal("auto_date_histogram state"));
        };
        let Kind::X(xd) = &d.kind else {
            return Err(internal("auto_date_histogram definition"));
        };
        let ext::XDef::AutoDate(def) = &**xd else {
            return Err(internal("auto_date_histogram definition"));
        };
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
            r.load_rows(b, sel.rows)?;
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
