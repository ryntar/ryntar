//! Segment scanning: predicates with pushdown into indexes (inverted index, block min/max, dictionary).
//!
//! The filter result is a Roaring bitmap of segment row numbers. The other columns are read later and
//! only for rows that passed the filter (late materialization).
use crate::expr::{CompiledExpr, Expr};
use crate::schema::{exact_i64, TableSchema, Value};
use crate::segbuild::{f64_key, i64_key};
use rdb_codec::{simd, Bitmap};
use rdb_common::metrics::METRICS;
use rdb_common::{Error, Result};
use rdb_format::segment::{ColumnMeta, SegmentReader};
use rdb_format::ColType;
use roaring::RoaringBitmap;
use std::sync::Arc;

/// Per-thread decompression buffers.
#[derive(Default)]
pub struct Scratch {
    f: Vec<f64>,
    i: Vec<i64>,
}

/// Segment + bitmap of deleted rows: what a query sees.
#[derive(Clone, Debug)]
pub struct SegmentView {
    pub reader: Arc<SegmentReader>,
    pub deletes: Option<Arc<RoaringBitmap>>,
    /// Profile of the current query: worker threads add stage times into it.
    pub profile: Option<Arc<rdb_common::stage::Profile>>,
    /// Whether work may be split into pool tasks (see `par.rs`); decided by the query executor.
    pub par: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Bound {
    pub value: Value,
    pub inclusive: bool,
}

/// Filter predicate.
#[derive(Clone, Debug, PartialEq)]
pub enum Pred {
    All,
    Eq(u32, Value),
    In(u32, Vec<Value>),
    Range {
        col: u32,
        lo: Option<Bound>,
        hi: Option<Bound>,
    },
    Exists(u32),
    And(Vec<Pred>),
    Or(Vec<Pred>),
    Not(Box<Pred>),
    /// Arbitrary boolean expression over numeric columns.
    Expr(Expr),
}

impl Pred {
    pub fn range(col: u32, lo: Option<(Value, bool)>, hi: Option<(Value, bool)>) -> Pred {
        Pred::Range {
            col,
            lo: lo.map(|(value, inclusive)| Bound { value, inclusive }),
            hi: hi.map(|(value, inclusive)| Bound { value, inclusive }),
        }
    }
    /// How deep the conditions may be nested: they are evaluated one inside the other on the stack of a thread.
    pub const MAX_DEPTH: usize = 500;

    pub fn check_depth(&self) -> Result<()> {
        self.each(|_| Ok(()))
    }

    /// Whether the schema has the columns of the predicate, and it is not nested too deep. Returns what the registers
    /// of its largest expression take for a block of `block_rows` rows.
    pub fn check(&self, schema: &TableSchema, block_rows: usize) -> Result<usize> {
        let mut registers = 0;
        self.each(|p| {
            match p {
                Pred::Eq(c, _) | Pred::In(c, _) | Pred::Exists(c) | Pred::Range { col: c, .. } => {
                    schema.ty(*c)?;
                }
                Pred::Expr(e) => {
                    registers = registers.max(CompiledExpr::compile_for(e, schema)?.memory_estimate(block_rows));
                }
                Pred::All | Pred::And(_) | Pred::Or(_) | Pred::Not(_) => {}
            }
            Ok(())
        })?;
        Ok(registers)
    }

    /// `f` for the predicate and all those in it, if they are not nested too deep.
    fn each(&self, mut f: impl FnMut(&Pred) -> Result<()>) -> Result<()> {
        let mut stack = vec![(self, 1)];
        while let Some((p, depth)) = stack.pop() {
            if depth > Self::MAX_DEPTH {
                return Err(Error::invalid(format!(
                    "the filter is nested deeper than {} levels",
                    Self::MAX_DEPTH
                )));
            }
            f(p)?;
            match p {
                Pred::And(ps) | Pred::Or(ps) => stack.extend(ps.iter().map(|p| (p, depth + 1))),
                Pred::Not(p) => stack.push((p, depth + 1)),
                _ => {}
            }
        }
        Ok(())
    }

    /// Cost estimate for conjunction evaluation order: index predicates first.
    fn cost(&self) -> u32 {
        match self {
            Pred::All => 0,
            Pred::Eq(..) => 1,
            Pred::In(..) => 2,
            Pred::Exists(..) => 3,
            Pred::Range { .. } => 4,
            Pred::And(_) | Pred::Or(_) | Pred::Not(_) => 5,
            Pred::Expr(_) => 9,
        }
    }
}

/// Without recursion, as for [`Expr`]: one that is refused for its depth is released as well.
impl Drop for Pred {
    fn drop(&mut self) {
        fn take(p: &mut Pred, stack: &mut Vec<Pred>) {
            match p {
                Pred::And(ps) | Pred::Or(ps) => stack.append(ps),
                Pred::Not(p) => stack.push(std::mem::replace(&mut **p, Pred::All)),
                _ => {}
            }
        }
        let mut stack = Vec::new();
        take(self, &mut stack);
        while let Some(mut p) = stack.pop() {
            take(&mut p, &mut stack);
        }
    }
}

/// Rows a predicate selects in a segment, gathered block by block.
///
/// Whole blocks and row lists go straight into a `RoaringBitmap`. Blocks that arrive as bit sets are first
/// collected into one plain bitmap (a word per 64 rows) and turned into containers in a single pass at the
/// end: inserting the set bits one at a time costs a container check per bit, which made the cost of a
/// predicate depend on how the compiler happened to inline that check.
struct RowSet {
    /// whole blocks and row lists, in row order
    sel: RoaringBitmap,
    /// bit sets of partially matching blocks; allocated on first use
    words: Vec<u64>,
    /// the words that were written: `lo..hi`
    lo: usize,
    hi: usize,
    rows: u32,
}

impl RowSet {
    fn new(rows: u32) -> RowSet {
        RowSet {
            sel: RoaringBitmap::new(),
            words: Vec::new(),
            lo: usize::MAX,
            hi: 0,
            rows,
        }
    }

    fn add_range(&mut self, r: std::ops::Range<u32>) {
        self.sel.insert_range(r);
    }

    /// Rows in ascending order, all after the rows added so far through `add_range` / `add_rows`.
    fn add_rows(&mut self, rows: impl IntoIterator<Item = u32>) {
        let _ = self.sel.append(rows);
    }

    fn add_row(&mut self, row: u32) {
        self.sel.push(row);
    }

    /// The set bits of `bits` are rows `base + i`.
    fn add_bits(&mut self, base: u32, bits: &Bitmap) {
        if bits.none() {
            return;
        }
        if bits.all() {
            self.sel.insert_range(base..base + bits.len() as u32);
            return;
        }
        if self.words.is_empty() {
            // one word past the end takes the spill of a block that does not start on a word boundary
            self.words = vec![0u64; (self.rows as usize).div_ceil(64) + 1];
        }
        let (first, shift) = ((base / 64) as usize, base % 64);
        let src = bits.words();
        if shift == 0 {
            for (dst, w) in self.words[first..first + src.len()].iter_mut().zip(src) {
                *dst |= *w;
            }
        } else {
            for (i, w) in src.iter().enumerate() {
                self.words[first + i] |= *w << shift;
                self.words[first + i + 1] |= *w >> (64 - shift);
            }
        }
        self.lo = self.lo.min(first);
        self.hi = self.hi.max(first + src.len() + (shift != 0) as usize);
    }

    fn finish(mut self) -> RoaringBitmap {
        if self.lo >= self.hi {
            return self.sel;
        }
        let span = &self.words[self.lo..self.hi.min(self.words.len())];
        let mut bytes = Vec::with_capacity(span.len() * 8);
        for w in span {
            bytes.extend_from_slice(&w.to_le_bytes());
        }
        self.sel |= RoaringBitmap::from_lsb0_bytes((self.lo * 64) as u32, &bytes);
        self.sel
    }
}

impl SegmentView {
    pub fn new(reader: Arc<SegmentReader>) -> Self {
        SegmentView {
            reader,
            deletes: None,
            profile: None,
            par: true,
        }
    }
    /// Segment view for a single query: stage profile and parallelism mode.
    pub fn for_query(&self, profile: Arc<rdb_common::stage::Profile>, par: bool) -> Self {
        SegmentView {
            reader: self.reader.clone(),
            deletes: self.deletes.clone(),
            profile: Some(profile),
            par,
        }
    }
    /// Run a leaf task, attributing its stage times to the query profile.
    #[inline]
    pub fn scope<T>(&self, f: impl FnOnce() -> T) -> T {
        match &self.profile {
            Some(p) => p.scope(f),
            None => f(),
        }
    }
    pub fn num_rows(&self) -> u32 {
        self.reader.num_rows() as u32
    }
    /// Live rows (excluding deleted).
    pub fn live(&self) -> RoaringBitmap {
        let mut all = RoaringBitmap::new();
        all.insert_range(0..self.num_rows());
        if let Some(d) = &self.deletes {
            all -= &**d;
        }
        all
    }
    pub fn live_count(&self) -> u64 {
        self.num_rows() as u64 - self.deletes.as_ref().map_or(0, |d| d.len())
    }

    /// Evaluate a predicate: segment rows that passed the filter (deleted ones excluded).
    pub fn filter(&self, pred: &Pred) -> Result<RoaringBitmap> {
        let mut sel = self.eval(pred, None)?;
        if let Some(d) = &self.deletes {
            sel -= &**d;
        }
        METRICS.rows_scanned_total.add(sel.len());
        Ok(sel)
    }

    fn block_range(&self, b: usize) -> std::ops::Range<u32> {
        let base = (b * self.reader.block_rows()) as u32;
        base..base + self.reader.rows_in_block(b) as u32
    }

    fn has_candidates(restrict: Option<&RoaringBitmap>, r: std::ops::Range<u32>) -> bool {
        restrict.is_none_or(|s| s.range_cardinality(r) > 0)
    }

    fn eval(&self, pred: &Pred, restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let n = self.num_rows();
        let universe = || match restrict {
            Some(r) => r.clone(),
            None => {
                let mut a = RoaringBitmap::new();
                a.insert_range(0..n);
                a
            }
        };
        Ok(match pred {
            Pred::All => universe(),
            Pred::And(ps) => {
                if ps.is_empty() {
                    return Ok(universe());
                }
                let mut order: Vec<&Pred> = ps.iter().collect();
                order.sort_by_key(|p| p.cost());
                let mut acc = self.eval(order[0], restrict)?;
                for p in &order[1..] {
                    if acc.is_empty() {
                        break;
                    }
                    // subsequent predicates look only at blocks that still have candidates
                    acc &= self.eval(p, Some(&acc))?;
                }
                if let Some(r) = restrict {
                    acc &= r;
                }
                acc
            }
            Pred::Or(ps) => {
                let mut acc = RoaringBitmap::new();
                for p in ps {
                    acc |= self.eval(p, restrict)?;
                }
                acc
            }
            Pred::Not(p) => {
                let mut u = universe();
                u -= self.eval(p, restrict)?;
                u
            }
            Pred::Exists(col) => self.eval_exists(*col, restrict)?,
            Pred::Eq(col, v) => self.eval_in(*col, std::slice::from_ref(v), restrict)?,
            Pred::In(col, vs) => self.eval_in(*col, vs, restrict)?,
            Pred::Range { col, lo, hi } => self.eval_range(*col, lo.as_ref(), hi.as_ref(), restrict)?,
            Pred::Expr(e) => self.eval_expr(e, restrict)?,
        })
    }

    fn eval_exists(&self, col: u32, restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let mut sel = RowSet::new(self.num_rows());
        let Some(meta) = self.reader.column(col)? else {
            return Ok(sel.finish());
        };
        for (b, bm) in meta.blocks.iter().enumerate() {
            let r = self.block_range(b);
            if bm.null_count == 0 {
                sel.add_range(r);
            } else if (bm.null_count as usize) < r.len() && Self::has_candidates(restrict, r.clone()) {
                let blk = self.reader.block(&meta, b)?;
                if let Some(rs) = restrict.filter(|rs| rs.range_cardinality(r.clone()) * 16 <= r.len() as u64) {
                    for row in rs.range(r.clone()) {
                        let i = (row - r.start) as usize;
                        let present = if meta.ty == ColType::F64 {
                            blk.get_f64(i)?.is_some()
                        } else {
                            blk.get_i64(i)?.is_some()
                        };
                        if present {
                            sel.add_row(row);
                        }
                    }
                } else if let Some(v) = blk.validity() {
                    sel.add_bits(r.start, &v);
                }
            }
        }
        Ok(sel.finish())
    }

    /// Column block scan with min/max pruning: `overlap(min, max)` says whether a block may
    /// contain matching values, `contains_all` — whether all match; `test` checks a decompressed
    /// block, `test_row` — a single row by point access. Blocks are checked in parallel.
    fn scan_blocks(
        &self,
        meta: &ColumnMeta,
        restrict: Option<&RoaringBitmap>,
        overlap: impl Fn(u64, u64) -> bool + Sync,
        contains_all: impl Fn(u64, u64) -> bool + Sync,
        test: impl Fn(&rdb_codec::EncodedBlock, &mut Scratch) -> Result<Bitmap> + Sync,
        test_row: impl Fn(&rdb_codec::EncodedBlock, usize) -> Result<bool> + Sync,
    ) -> Result<RoaringBitmap> {
        enum Out {
            Skip,
            Full,
            Bits(Bitmap),
            Rows(Vec<u32>),
        }
        let one = |b: usize, scratch: &mut Scratch| -> Result<Out> {
            let bm = &meta.blocks[b];
            let r = self.block_range(b);
            if !bm.has_minmax || !overlap(bm.min, bm.max) || !Self::has_candidates(restrict, r.clone()) {
                METRICS.blocks_pruned_total.inc();
                return Ok(Out::Skip);
            }
            // a block with NaN cannot be accepted whole by min/max: NaN satisfies no comparison
            if bm.null_count == 0 && !bm.has_nan && contains_all(bm.min, bm.max) {
                return Ok(Out::Full); // the whole block matches — do not read it
            }
            let blk = self.reader.block(meta, b)?;
            // few candidates in the block → check only them by point access, without decompressing the block
            if let Some(rs) = restrict.filter(|rs| rs.range_cardinality(r.clone()) * 16 <= r.len() as u64) {
                let mut rows = Vec::new();
                for row in rs.range(r.clone()) {
                    if test_row(&blk, (row - r.start) as usize)? {
                        rows.push(row);
                    }
                }
                return Ok(Out::Rows(rows));
            }
            let mut bits = test(&blk, scratch)?;
            if let Some(v) = blk.validity() {
                bits.and_assign(&v);
            }
            Ok(Out::Bits(bits))
        };
        let nb = meta.blocks.len();
        let outs: Vec<Result<Out>> = if nb >= 4 {
            // blocks are checked in batches: one decompression buffer per batch
            let chunk = if self.par {
                (nb / (rayon::current_num_threads() * 4).max(1)).clamp(1, 64)
            } else {
                nb
            };
            crate::par::map_range(self.par, nb.div_ceil(chunk), |ci| {
                self.scope(|| {
                    let mut sc = Scratch::default();
                    (ci * chunk..((ci + 1) * chunk).min(nb))
                        .map(|b| one(b, &mut sc))
                        .collect::<Vec<_>>()
                })
            })
            .into_iter()
            .flatten()
            .collect()
        } else {
            let mut sc = Scratch::default();
            (0..nb).map(|b| one(b, &mut sc)).collect()
        };
        let mut sel = RowSet::new(self.num_rows());
        for (b, o) in outs.into_iter().enumerate() {
            let r = self.block_range(b);
            match o? {
                Out::Skip => {}
                Out::Full => sel.add_range(r),
                Out::Bits(bits) => sel.add_bits(r.start, &bits),
                Out::Rows(rows) => sel.add_rows(rows),
            }
        }
        Ok(sel.finish())
    }

    /// Rows with one of the codes, given sorted and distinct.
    fn rows_of_codes(
        &self,
        meta: &ColumnMeta,
        codes: &[i64],
        restrict: Option<&RoaringBitmap>,
    ) -> Result<RoaringBitmap> {
        if codes.is_empty() {
            return Ok(RoaringBitmap::new());
        }
        if meta.kw.is_some_and(|k| k.has_inverted()) {
            let mut sel = RoaringBitmap::new();
            for c in codes {
                if let Some(p) = self.reader.postings(meta, *c as u32)? {
                    sel |= &*p;
                }
            }
            return Ok(sel);
        }
        self.scan_codes(meta, codes, restrict)
    }

    /// Rows, deleted ones too, whose string is one of `keys`, given sorted and distinct.
    pub(crate) fn rows_of_keys(&self, col: u32, keys: &[&[u8]]) -> Result<RoaringBitmap> {
        let Some(meta) = self.reader.column(col)? else {
            return Ok(RoaringBitmap::new());
        };
        // (most keys of a load are new, and the Bloom filter knows it without the dictionary)
        let mut maybe: Vec<&[u8]> = Vec::new();
        for k in keys {
            if self.reader.bloom_may_contain(&meta, k)? != Some(false) {
                maybe.push(k);
            }
        }
        let codes = self.reader.dict_lookup_sorted(&meta, &maybe)?;
        let codes: Vec<i64> = codes.into_iter().map(i64::from).collect();
        self.rows_of_codes(&meta, &codes, None)
    }

    fn eval_in(&self, col: u32, values: &[Value], restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let Some(meta) = self.reader.column(col)? else {
            return Ok(RoaringBitmap::new());
        };
        match meta.ty {
            ColType::Keyword => {
                let mut codes: Vec<i64> = Vec::new();
                if values.len() > 64 {
                    // many terms: one sorted walk through the dictionary
                    let mut keys: Vec<&[u8]> = values.iter().filter_map(|v| v.as_bytes()).collect();
                    keys.sort_unstable();
                    keys.dedup();
                    codes.extend(self.reader.dict_lookup_sorted(&meta, &keys)?.into_iter().map(i64::from));
                } else {
                    for v in values {
                        if let Some(code) = v
                            .as_bytes()
                            .map(|b| self.reader.dict_lookup(&meta, b))
                            .transpose()?
                            .flatten()
                        {
                            codes.push(code as i64);
                        }
                    }
                }
                codes.sort_unstable();
                codes.dedup();
                self.rows_of_codes(&meta, &codes, restrict)
            }
            ColType::I64 => {
                let mut want: Vec<i64> = values
                    .iter()
                    .filter_map(|v| match v {
                        Value::I64(x) => Some(*x),
                        Value::F64(x) => exact_i64(*x),
                        _ => None,
                    })
                    .collect();
                want.sort_unstable();
                want.dedup();
                if want.is_empty() {
                    return Ok(RoaringBitmap::new());
                }
                self.scan_codes(&meta, &want, restrict)
            }
            ColType::F64 => {
                let want = FloatSet::new(values.iter().filter_map(|v| v.as_f64()));
                if want.0.is_empty() {
                    return Ok(RoaringBitmap::new());
                }
                let mut keys: Vec<u64> = want.0.iter().map(|v| f64_key(*v)).collect();
                keys.sort_unstable();
                // −0.0 and +0.0 are equal by value but differ by key — widen the bounds to cover them
                let zero = want.contains(0.0);
                self.scan_blocks(
                    &meta,
                    restrict,
                    |mn, mx| {
                        let (bmin, bmax) = (f64_key(f64::from_bits(mn)), f64_key(f64::from_bits(mx)));
                        (keys
                            .get(keys.partition_point(|k| *k < bmin))
                            .is_some_and(|k| *k <= bmax))
                            || (zero && bmin <= f64_key(0.0) && bmax >= f64_key(-0.0))
                    },
                    |mn, mx| mn == mx && want.contains(f64::from_bits(mn)),
                    |blk, sc| {
                        blk.decode_f64(&mut sc.f)?;
                        Ok(Bitmap::from_fn(sc.f.len(), |i| want.contains(sc.f[i])))
                    },
                    |blk, i| Ok(blk.get_f64(i)?.is_some_and(|v| want.contains(v))),
                )
            }
        }
    }

    /// Rows where the integer value (or dictionary code) is in a sorted list.
    fn scan_codes(&self, meta: &ColumnMeta, want: &[i64], restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let (lo, hi) = (want[0], want[want.len() - 1]);
        // a large set over a moderate span of codes: a bit per code instead of a binary search per row
        let span = hi.checked_sub(lo).map(|d| d as u64 + 1).unwrap_or(u64::MAX);
        let bits: Option<Vec<u64>> = (want.len() > 64 && span <= 1 << 26).then(|| {
            let mut b = vec![0u64; (span as usize).div_ceil(64)];
            for w in want {
                let i = (w - lo) as usize;
                b[i / 64] |= 1 << (i % 64);
            }
            b
        });
        let has = |v: i64| match &bits {
            Some(b) => {
                v >= lo && v <= hi && {
                    let i = (v - lo) as usize;
                    b[i / 64] >> (i % 64) & 1 == 1
                }
            }
            None => want.binary_search(&v).is_ok(),
        };
        self.scan_blocks(
            meta,
            restrict,
            |mn, mx| {
                // `want` is sorted: the first wanted code not below the block's smallest one
                let i = want.partition_point(|w| *w < mn as i64);
                (mn as i64) <= hi && (mx as i64) >= lo && want.get(i).is_some_and(|w| *w <= mx as i64)
            },
            |mn, mx| mn == mx && want.binary_search(&(mn as i64)).is_ok(),
            |blk, sc| {
                if let Some(c) = blk.const_i64() {
                    return Ok(Bitmap::new(blk.rows(), has(c)));
                }
                blk.decode_i64(&mut sc.i)?;
                let vals = &sc.i;
                Ok(if want.len() == 1 {
                    let w = want[0];
                    Bitmap::from_fn(vals.len(), |i| vals[i] == w)
                } else {
                    Bitmap::from_fn(vals.len(), |i| has(vals[i]))
                })
            },
            |blk, i| Ok(blk.get_i64(i)?.is_some_and(has)),
        )
    }

    fn eval_range(
        &self,
        col: u32,
        lo: Option<&Bound>,
        hi: Option<&Bound>,
        restrict: Option<&RoaringBitmap>,
    ) -> Result<RoaringBitmap> {
        let Some(meta) = self.reader.column(col)? else {
            return Ok(RoaringBitmap::new());
        };
        match meta.ty {
            ColType::Keyword => {
                // row range → code range [a, b) of the sorted dictionary
                let a = match lo {
                    Some(b) => self.reader.dict_rank(
                        &meta,
                        b.value
                            .as_bytes()
                            .ok_or_else(|| Error::invalid("keyword range bound must be a string"))?,
                        !b.inclusive,
                    )?,
                    None => 0,
                } as i64;
                let b = match hi {
                    Some(b) => self.reader.dict_rank(
                        &meta,
                        b.value
                            .as_bytes()
                            .ok_or_else(|| Error::invalid("keyword range bound must be a string"))?,
                        b.inclusive,
                    )?,
                    None => meta.kw.map_or(0, |k| k.dict_count),
                } as i64;
                if a >= b {
                    return Ok(RoaringBitmap::new());
                }
                if b - a <= 64 && meta.kw.is_some_and(|k| k.has_inverted()) {
                    let mut sel = RoaringBitmap::new();
                    for c in a..b {
                        if let Some(p) = self.reader.postings(&meta, c as u32)? {
                            sel |= &*p;
                        }
                    }
                    return Ok(sel);
                }
                self.scan_int_range(&meta, a, b - 1, restrict)
            }
            ColType::I64 => {
                let conv = |b: &Bound, is_lo: bool| -> Result<Option<i64>> {
                    let from = |x: i64| match (b.inclusive, is_lo) {
                        (true, _) => Some(x),
                        (false, true) => x.checked_add(1),
                        (false, false) => x.checked_sub(1),
                    };
                    Ok(match &b.value {
                        Value::I64(x) => from(*x),
                        Value::F64(x) => match exact_i64(*x) {
                            Some(x) => from(x),
                            None if x.is_nan() => None,
                            // (`as` saturates: a bound past the longs on its own side takes them all)
                            None if is_lo => (*x < -(i64::MIN as f64)).then_some(x.ceil() as i64),
                            None => (*x >= i64::MIN as f64).then_some(x.floor() as i64),
                        },
                        _ => return Err(Error::invalid("numeric range bound must be a number")),
                    })
                };
                let a = match lo {
                    Some(b) => match conv(b, true)? {
                        Some(v) => v,
                        None => return Ok(RoaringBitmap::new()),
                    },
                    None => i64::MIN,
                };
                let z = match hi {
                    Some(b) => match conv(b, false)? {
                        Some(v) => v,
                        None => return Ok(RoaringBitmap::new()),
                    },
                    None => i64::MAX,
                };
                if a > z {
                    return Ok(RoaringBitmap::new());
                }
                self.scan_int_range(&meta, a, z, restrict)
            }
            ColType::F64 => {
                let num = |b: &Bound| {
                    b.value
                        .as_f64()
                        .ok_or_else(|| Error::invalid("numeric range bound must be a number"))
                };
                let (mut a, mut z) = (f64::NEG_INFINITY, f64::INFINITY);
                let (mut a_excl, mut z_excl) = (false, false);
                if let Some(b) = lo {
                    a = num(b)?;
                    a_excl = !b.inclusive;
                }
                if let Some(b) = hi {
                    z = num(b)?;
                    z_excl = !b.inclusive;
                }
                if a.is_nan() || z.is_nan() {
                    return Ok(RoaringBitmap::new());
                }
                self.scan_blocks(
                    &meta,
                    restrict,
                    |mn, mx| {
                        let (mn, mx) = (f64::from_bits(mn), f64::from_bits(mx));
                        mx >= a && mn <= z
                    },
                    |mn, mx| {
                        let (mn, mx) = (f64::from_bits(mn), f64::from_bits(mx));
                        (if a_excl { mn > a } else { mn >= a }) && (if z_excl { mx < z } else { mx <= z })
                    },
                    |blk, sc| {
                        blk.decode_f64(&mut sc.f)?;
                        let vals = &sc.f;
                        let mut bits = simd::range_f64(vals, a, z);
                        if a_excl || z_excl {
                            for i in bits.clone().iter_ones() {
                                if (a_excl && vals[i] == a) || (z_excl && vals[i] == z) {
                                    bits.clear(i);
                                }
                            }
                        }
                        Ok(bits)
                    },
                    |blk, i| {
                        Ok(blk.get_f64(i)?.is_some_and(|v| {
                            (if a_excl { v > a } else { v >= a }) && (if z_excl { v < z } else { v <= z })
                        }))
                    },
                )
            }
        }
    }

    fn scan_int_range(
        &self,
        meta: &ColumnMeta,
        a: i64,
        z: i64,
        restrict: Option<&RoaringBitmap>,
    ) -> Result<RoaringBitmap> {
        self.scan_blocks(
            meta,
            restrict,
            |mn, mx| (mx as i64) >= a && (mn as i64) <= z,
            |mn, mx| (mn as i64) >= a && (mx as i64) <= z,
            |blk, sc| {
                blk.decode_i64(&mut sc.i)?;
                Ok(Bitmap::from_fn(sc.i.len(), |i| sc.i[i] >= a && sc.i[i] <= z))
            },
            |blk, i| Ok(blk.get_i64(i)?.is_some_and(|v| v >= a && v <= z)),
        )
    }

    fn eval_expr(&self, e: &Expr, restrict: Option<&RoaringBitmap>) -> Result<RoaringBitmap> {
        let compiled = CompiledExpr::compile(e)?;
        if !compiled.is_bool() {
            return Err(Error::invalid("filter expression must be boolean"));
        }
        let mut ev = compiled.evaluator();
        let mut sel = RowSet::new(self.num_rows());
        for b in 0..self.reader.num_blocks() {
            let r = self.block_range(b);
            if !Self::has_candidates(restrict, r.clone()) {
                continue;
            }
            let bits = ev.eval_bool_block(self, b)?;
            sel.add_bits(r.start, &bits);
        }
        Ok(sel.finish())
    }

    /// Cell value (point access) — late materialization of the result page.
    pub fn cell(&self, col: u32, row: u32) -> Result<Value> {
        let Some(meta) = self.reader.column(col)? else {
            return Ok(Value::Null);
        };
        let br = self.reader.block_rows();
        let blk = self.reader.block(&meta, row as usize / br)?;
        let r = row as usize % br;
        Ok(match meta.ty {
            ColType::F64 => blk.get_f64(r)?.map_or(Value::Null, Value::F64),
            ColType::I64 => blk.get_i64(r)?.map_or(Value::Null, Value::I64),
            ColType::Keyword => match blk.get_i64(r)? {
                Some(code) => Value::Str(self.reader.dict_get(&meta, code as u32)?),
                None => Value::Null,
            },
        })
    }

    /// Sort key of a numeric column cell: `None` for null.
    pub fn sort_key_at(&self, meta: &ColumnMeta, row: u32) -> Result<Option<u64>> {
        let br = self.reader.block_rows();
        let blk = self.reader.block(meta, row as usize / br)?;
        let r = row as usize % br;
        Ok(match meta.ty {
            ColType::F64 => blk.get_f64(r)?.map(f64_key),
            _ => blk.get_i64(r)?.map(i64_key),
        })
    }
}

#[cfg(test)]
mod row_set_tests {
    use super::*;

    /// Any mix of whole blocks, bit sets (aligned or not) and row lists gives the rows that were added.
    #[test]
    fn row_set_matches_a_plain_set() {
        let rows = 1000u32;
        let mut expect = std::collections::BTreeSet::new();
        let mut set = RowSet::new(rows);
        // a whole block
        set.add_range(0..100);
        expect.extend(0..100u32);
        // a bit set that starts off a word boundary: every third row of 100..290
        let mut bits = Bitmap::new(190, false);
        for i in (0..190).step_by(3) {
            bits.set(i);
            expect.insert(100 + i as u32);
        }
        set.add_bits(100, &bits);
        // an empty and a full bit set
        set.add_bits(300, &Bitmap::new(64, false));
        set.add_bits(320, &Bitmap::new(64, true));
        expect.extend(320..384u32);
        // a row list, then the last partial block up to the final row
        set.add_rows([500u32, 501, 777]);
        expect.extend([500u32, 501, 777]);
        let mut tail = Bitmap::new(40, false);
        tail.set(0);
        tail.set(39);
        set.add_bits(960, &tail);
        expect.extend([960u32, 999]);
        let got: Vec<u32> = set.finish().iter().collect();
        assert_eq!(got, expect.into_iter().collect::<Vec<_>>());
        assert!(RowSet::new(10).finish().is_empty());
    }
}

/// Numbers looked for by value: −0.0 is 0.0, and nothing equals NaN.
pub struct FloatSet(Vec<f64>);

impl FloatSet {
    pub fn new(values: impl Iterator<Item = f64>) -> FloatSet {
        // (−0.0 + 0.0 = 0.0)
        let mut v: Vec<f64> = values.filter(|v| !v.is_nan()).map(|v| v + 0.0).collect();
        v.sort_unstable_by(f64::total_cmp);
        v.dedup();
        FloatSet(v)
    }

    pub fn contains(&self, x: f64) -> bool {
        if self.0.len() <= 8 {
            return self.0.contains(&x);
        }
        self.0.binary_search_by(|v| v.total_cmp(&(x + 0.0))).is_ok()
    }
}

#[test]
fn a_float_set_compares_by_value() {
    for n in [3, 100] {
        let s = FloatSet::new((0..n).map(|i| i as f64 * 0.5).chain([f64::NAN, -0.0]));
        assert!(s.contains(0.0) && s.contains(-0.0) && s.contains(1.0));
        assert!(!s.contains(0.25) && !s.contains(f64::NAN) && !s.contains(-1.0));
    }
}
