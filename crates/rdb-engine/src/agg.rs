//! Aggregations sum/min/max/avg/count/stats and approximate distinct count, grouped by
//! keyword columns. Grouping works on segment dictionary codes; key strings are restored
//! once per group when merging segments. Partial states are mergeable (shards, replicas).
use crate::expr::{CompiledExpr, Expr};
use crate::hll::Hll;
use crate::scan::SegmentView;
use rdb_codec::{simd, Bitmap};
use rdb_common::float::{higher, lower};
use rdb_common::hash::{hash_bytes, hash_u64};
use rdb_common::mem::Reservation;
use rdb_common::stage::{self, Stage};
use rdb_common::{Error, Result};
use rdb_format::segment::ColumnMeta;
use rdb_format::ColType;
use roaring::RoaringBitmap;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggFunc {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    Stats,
    /// Approximate distinct count (HyperLogLog).
    CountDistinct,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AggArg {
    /// All rows (Count only).
    Star,
    Col(u32),
    Expr(Expr),
}

#[derive(Clone, Debug, PartialEq)]
pub struct AggSpec {
    pub func: AggFunc,
    pub arg: AggArg,
}

/// Mergeable partial state of a single aggregation.
#[derive(Clone, Debug)]
pub struct AggState {
    pub count: u64,
    pub sum: f64,
    /// Exact sum for long columns.
    pub isum: i128,
    pub min: f64,
    pub max: f64,
    pub imin: i64,
    pub imax: i64,
    pub hll: Option<Box<Hll>>,
}

impl Default for AggState {
    fn default() -> Self {
        AggState {
            count: 0,
            sum: 0.0,
            isum: 0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            imin: i64::MAX,
            imax: i64::MIN,
            hll: None,
        }
    }
}

impl AggState {
    #[inline]
    fn add_f64(&mut self, v: f64) {
        self.count += 1;
        self.sum += v;
        self.min = lower(self.min, v);
        self.max = higher(self.max, v);
    }
    #[inline]
    fn add_i64(&mut self, v: i64) {
        self.count += 1;
        self.isum += v as i128;
        self.imin = self.imin.min(v);
        self.imax = self.imax.max(v);
    }
    #[inline]
    fn add_hash(&mut self, h: u64) {
        self.hll.get_or_insert_with(|| Box::new(Hll::new())).add_hash(h);
    }
    pub fn merge(&mut self, o: &AggState) {
        self.count += o.count;
        self.sum += o.sum;
        self.isum += o.isum;
        self.min = lower(self.min, o.min);
        self.max = higher(self.max, o.max);
        self.imin = self.imin.min(o.imin);
        self.imax = self.imax.max(o.imax);
        if let Some(h) = &o.hll {
            match &mut self.hll {
                Some(mine) => mine.merge(h),
                None => self.hll = Some(h.clone()),
            }
        }
    }
}

/// Final value of an aggregation.
#[derive(Clone, Debug, PartialEq)]
pub enum AggOut {
    Count(u64),
    /// `None` — there was not a single value.
    Float(Option<f64>),
    Int(Option<i64>),
    Stats {
        count: u64,
        sum: f64,
        min: Option<f64>,
        max: Option<f64>,
        avg: Option<f64>,
    },
    Distinct(f64),
}

/// Hash of an integer column value for HLL: the exact 64-bit value, no float conversion
/// (i64 values above 2^53 that differ only in the low bits stay distinct).
#[inline]
pub fn int_hash(v: i64) -> u64 {
    hash_u64(v as u64)
}

/// Hash of a floating-point value for HLL: −0 and +0 are treated as one value.
#[inline]
pub fn num_hash(v: f64) -> u64 {
    hash_u64(if v == 0.0 {
        0
    } else if v.is_nan() {
        0x7ff8_0000_0000_0000 // all NaNs are one value
    } else {
        v.to_bits()
    })
}

pub fn finalize(spec: &AggSpec, st: &AggState, int_col: bool) -> AggOut {
    let some = st.count > 0;
    match spec.func {
        AggFunc::Count => AggOut::Count(st.count),
        AggFunc::CountDistinct => AggOut::Distinct(st.hll.as_ref().map_or(0.0, |h| h.estimate())),
        AggFunc::Sum if int_col => match i64::try_from(st.isum) {
            Ok(s) => AggOut::Int(some.then_some(s)),
            // (more than a long holds)
            Err(_) => AggOut::Float(Some(st.isum as f64)),
        },
        AggFunc::Min if int_col => AggOut::Int(some.then_some(st.imin)),
        AggFunc::Max if int_col => AggOut::Int(some.then_some(st.imax)),
        AggFunc::Sum => AggOut::Float(some.then_some(st.sum)),
        AggFunc::Min => AggOut::Float((st.min <= st.max).then_some(st.min)),
        AggFunc::Max => AggOut::Float((st.min <= st.max).then_some(st.max)),
        AggFunc::Avg | AggFunc::Stats => {
            let (sum, min, max) = if int_col {
                (st.isum as f64, st.imin as f64, st.imax as f64)
            } else {
                (st.sum, st.min, st.max)
            };
            let avg = some.then(|| sum / st.count as f64);
            if spec.func == AggFunc::Avg {
                AggOut::Float(avg)
            } else {
                let mm = some && min <= max;
                AggOut::Stats {
                    count: st.count,
                    sum,
                    min: mm.then_some(min),
                    max: mm.then_some(max),
                    avg,
                }
            }
        }
    }
}

pub type GroupKey = Vec<Option<Vec<u8>>>;
/// Groups by the code of their key, with the states of their aggregates.
type ByCode = Vec<(u64, Vec<AggState>)>;

/// The length of the strings of a key.
pub fn key_bytes(k: &GroupKey) -> usize {
    k.iter().flatten().map(|s| s.len()).sum()
}

/// Partial result of a segment: groups with string keys and states.
pub struct Partial {
    pub groups: HashMap<GroupKey, Vec<AggState>>,
    /// What the groups take.
    pub mem: Reservation,
}

enum Arg {
    Star,
    Missing,
    Num(Arc<ColumnMeta>),
    Kw(Arc<ColumnMeta>),
    Expr(CompiledExpr),
}

const NULL_GROUP_BYTES: usize = 96;

/// Aggregate the `sel` rows of a segment. `budget` — the memory of the query: the tables of the segment are asked for
/// beside it, and given back at the end.
pub fn segment_agg(
    view: &SegmentView,
    sel: &RoaringBitmap,
    group_by: &[u32],
    aggs: &[AggSpec],
    budget: &Mutex<Reservation>,
    unfiltered: bool,
) -> Result<Partial> {
    let reader = &view.reader;
    let tables = Mutex::new(lock(budget)?.sibling());
    let mut args = Vec::with_capacity(aggs.len());
    for a in aggs {
        args.push(match &a.arg {
            AggArg::Star => {
                if a.func != AggFunc::Count {
                    return Err(Error::invalid("only count(*) accepts '*'"));
                }
                Arg::Star
            }
            AggArg::Col(c) => match reader.column(*c)? {
                None => Arg::Missing,
                Some(m) if m.ty == ColType::Keyword => {
                    if !matches!(a.func, AggFunc::Count | AggFunc::CountDistinct) {
                        return Err(Error::invalid("keyword columns support only count and count_distinct"));
                    }
                    Arg::Kw(m)
                }
                Some(m) => Arg::Num(m),
            },
            AggArg::Expr(e) => {
                let ce = CompiledExpr::compile(e)?;
                if ce.is_bool() {
                    return Err(Error::invalid("aggregate argument must be numeric"));
                }
                Arg::Expr(ce)
            }
        });
    }
    // grouping columns: null code = dict_count (a separate group)
    let mut gcols: Vec<(Option<Arc<ColumnMeta>>, u64)> = Vec::new();
    let mut radix: u128 = 1;
    for g in group_by {
        let m = reader.column(*g)?;
        if let Some(m) = &m {
            if m.ty != ColType::Keyword {
                return Err(Error::Unsupported("group by is supported for keyword columns".into()));
            }
        }
        let card = m.as_ref().and_then(|m| m.kw).map_or(0, |k| k.dict_count as u64) + 1;
        radix = radix.saturating_mul(card as u128);
        gcols.push((m, card));
    }
    if radix > u64::MAX as u128 {
        return Err(Error::Unsupported("group key space is too large".into()));
    }

    let nblocks = reader.num_blocks();
    let br = reader.block_rows() as u32;
    let block_range = |b: usize| (b as u32 * br)..(b as u32 * br + reader.rows_in_block(b) as u32);
    let blocks: Vec<(usize, u64)> = (0..nblocks)
        .map(|b| (b, sel.range_cardinality(block_range(b))))
        .filter(|x| x.1 > 0)
        .collect();

    // Fast grouping path: one keyword column with a small dictionary and aggregates over double columns.
    // States live in flat arrays indexed by group code (sum, count, min, max), without hash tables and without
    // a common "fat" state struct — the inner loop boils down to `sum[code[i]] += v[i]`.
    let fast: Option<ByCode> = match gcols.as_slice() {
        [(Some(gm), card)]
            if *card <= 1 << 16
                && args.iter().zip(aggs).all(|(a, s)| match a {
                    Arg::Star => true,
                    Arg::Num(m) => m.ty == ColType::F64 && s.func != AggFunc::CountDistinct,
                    _ => false,
                }) =>
        {
            dense_group(view, sel, gm, *card as usize, aggs, &args, &blocks, &tables)?
        }
        _ => None,
    };
    let all_blocks = blocks;
    let blocks: &[(usize, u64)] = if fast.is_some() { &[] } else { &all_blocks };

    // fast count_distinct path over a keyword with no filter: the dictionary is enough, rows are not read
    let dict_only: Vec<bool> = aggs
        .iter()
        .zip(&args)
        .map(|(a, arg)| {
            a.func == AggFunc::CountDistinct
                && matches!(arg, Arg::Kw(_))
                && unfiltered
                && group_by.is_empty()
                && view.deletes.as_ref().is_none_or(|d| d.is_empty())
        })
        .collect();

    // Per-thread group table: key → dense index; states are stored in one array (group × aggregate).
    struct Local {
        dense: Vec<u32>,
        hash: HashMap<u64, u32>,
        keys: Vec<u64>,
        states: Vec<AggState>,
        /// Groups whose memory is asked for.
        paid: usize,
    }
    impl Local {
        #[inline]
        fn index(&mut self, key: u64, na: usize, pay: &dyn Fn(usize) -> Result<()>) -> Result<u32> {
            if !self.dense.is_empty() {
                let slot = self.dense[key as usize];
                if slot != 0 {
                    return Ok(slot - 1);
                }
            } else if let Some(i) = self.hash.get(&key) {
                return Ok(*i);
            }
            self.add(key, na, pay)
        }
        /// A new group: the memory of its states is asked for first, for some groups at a time.
        #[cold]
        fn add(&mut self, key: u64, na: usize, pay: &dyn Fn(usize) -> Result<()>) -> Result<u32> {
            let i = self.keys.len();
            if i == self.paid {
                let more = (i / 4).clamp(16, 1 << 16);
                pay(more)?;
                self.paid += more;
            }
            self.keys.push(key);
            self.states.extend(std::iter::repeat_with(AggState::default).take(na));
            if !self.dense.is_empty() {
                self.dense[key as usize] = i as u32 + 1;
            } else {
                self.hash.insert(key, i as u32);
            }
            Ok(i as u32)
        }
    }
    let na = aggs.len();
    let chunk = crate::par::chunk_of_state(view.par, blocks.len(), 8);
    let grow = |bytes: usize| -> Result<()> {
        let mut res = (tables.lock()).map_err(|_| Error::Unavailable("budget lock poisoned".into()))?;
        res.grow(bytes)
    };
    // a table per part and one for the merge; without the memory for them the groups are looked up by hash
    let nparts = crate::par::parts_of(view.par, blocks.len(), chunk);
    let dense_ok = radix <= 1 << 20 && grow((nparts + 1) * radix as usize * 4).is_ok();
    // a group with all its states, and the registers of those that count distinct values
    let distinct = (aggs.iter().zip(&dict_only)).filter(|(a, dict)| a.func == AggFunc::CountDistinct && !**dict);
    let group_bytes = NULL_GROUP_BYTES + na * std::mem::size_of::<AggState>() + distinct.count() * crate::hll::M;
    let pay = |groups: usize| grow(groups * group_bytes);
    let parts: Vec<Result<Local>> = crate::par::map_chunks(view.par, blocks, chunk, |part| {
        view.scope(|| {
            let mut local = Local {
                dense: if dense_ok {
                    vec![0u32; radix as usize]
                } else {
                    Vec::new()
                },
                hash: HashMap::new(),
                keys: Vec::new(),
                states: Vec::new(),
                paid: 0,
            };
            let mut gidx: Vec<u32> = Vec::new();
            let mut evals: Vec<Option<crate::expr::Evaluator<'_>>> = args
                .iter()
                .map(|a| {
                    if let Arg::Expr(ce) = a {
                        Some(ce.evaluator())
                    } else {
                        None
                    }
                })
                .collect();
            let (mut fv, mut iv, mut codes) = (Vec::<f64>::new(), Vec::<i64>::new(), Vec::<i64>::new());
            let mut gkeys: Vec<u64> = Vec::new();
            let mut rows_buf: Vec<u32> = Vec::new();
            let mut kw_hash: Vec<HashMap<i64, u64>> = args.iter().map(|_| HashMap::new()).collect();
            let mut kw_seen: Vec<Option<Bitmap>> = args.iter().map(|_| None).collect();
            let mut codes32: Vec<u32> = Vec::new();
            for &(b, cnt) in part {
                let r = block_range(b);
                let n = r.len();
                let full = cnt as usize == n;
                rows_buf.clear();
                if !full {
                    rows_buf.extend(sel.range(r.clone()).map(|x| x - r.start));
                }
                // group keys for the block's rows
                let single = gcols.is_empty();
                if !single {
                    gkeys.clear();
                    gkeys.resize(n, 0);
                    let mut mult = 1u64;
                    for (m, card) in &gcols {
                        match m {
                            None => gkeys.iter_mut().for_each(|k| *k += (card - 1) * mult),
                            Some(m) => {
                                let blk = reader.block(m, b)?;
                                stage::timed(Stage::Decode, || blk.decode_i64(&mut codes))?;
                                let valid = blk.validity();
                                for i in 0..n {
                                    let c = if valid.as_ref().is_none_or(|v| v.get(i)) {
                                        let c = codes[i] as u64;
                                        if c >= card - 1 {
                                            return Err(Error::corrupt("a code is outside its dictionary"));
                                        }
                                        c
                                    } else {
                                        card - 1
                                    };
                                    gkeys[i] += c * mult;
                                }
                            }
                        }
                        mult = mult.wrapping_mul(*card);
                    }
                }
                // dense group indexes for the selected rows; without grouping — the single group 0
                if single {
                    local.index(0, na, &pay)?;
                } else {
                    gidx.clear();
                    gidx.resize(n, 0);
                    if full {
                        for i in 0..n {
                            gidx[i] = local.index(gkeys[i], na, &pay)?;
                        }
                    } else {
                        for i in &rows_buf {
                            gidx[*i as usize] = local.index(gkeys[*i as usize], na, &pay)?;
                        }
                    }
                }

                for (ai, (spec, arg)) in aggs.iter().zip(&args).enumerate() {
                    if dict_only[ai] {
                        continue;
                    }
                    // walk over the selected rows: f(index within block)
                    macro_rules! for_rows {
                        (|$i:ident| $body:block) => {
                            if full {
                                for $i in 0..n $body
                            } else {
                                for &ri in &rows_buf { let $i = ri as usize; $body }
                            }
                        };
                    }
                    macro_rules! state {
                        ($i:expr) => {
                            &mut local.states[if single { 0 } else { gidx[$i] as usize } * na + ai]
                        };
                    }
                    let distinct = spec.func == AggFunc::CountDistinct;
                    match arg {
                        Arg::Star => {
                            if single {
                                state!(0).count += cnt;
                            } else {
                                for_rows!(|i| {
                                    state!(i).count += 1;
                                });
                            }
                        }
                        Arg::Missing => {}
                        Arg::Num(m) => {
                            let bm = &m.blocks[b];
                            let is_int = m.ty == ColType::I64;
                            // block fully selected → count/sum/min/max/avg/stats come from block metadata,
                            // the data itself is neither read nor decompressed
                            if single && full && !distinct {
                                let s = state!(0);
                                s.count += (n as u32).saturating_sub(bm.null_count) as u64;
                                if is_int {
                                    s.isum += ((bm.sum[1] as u128) << 64 | bm.sum[0] as u128) as i128;
                                } else if (bm.null_count as usize) < n {
                                    s.sum += f64::from_bits(bm.sum[0]);
                                }
                                if bm.has_minmax {
                                    if is_int {
                                        s.imin = s.imin.min(bm.min as i64);
                                        s.imax = s.imax.max(bm.max as i64);
                                    } else {
                                        s.min = lower(s.min, f64::from_bits(bm.min));
                                        s.max = higher(s.max, f64::from_bits(bm.max));
                                    }
                                }
                                continue;
                            }
                            if bm.null_count as usize == n {
                                continue;
                            }
                            let blk = reader.block(m, b)?;
                            if !full && (cnt as usize) * 16 <= n && !distinct {
                                // few rows selected: point access without decompressing the block
                                for &ri in &rows_buf {
                                    let i = ri as usize;
                                    if is_int {
                                        if let Some(v) = blk.get_i64(i)? {
                                            state!(i).add_i64(v);
                                        }
                                    } else if let Some(v) = blk.get_f64(i)? {
                                        state!(i).add_f64(v);
                                    }
                                }
                                continue;
                            }
                            let valid = blk.validity();
                            if is_int {
                                stage::timed(Stage::Decode, || blk.decode_i64(&mut iv))?;
                                if distinct {
                                    // exact i64 identity: an f64 round-trip would merge distinct values above 2^53
                                    for_rows!(|i| {
                                        if valid.as_ref().is_none_or(|v| v.get(i)) {
                                            state!(i).add_hash(int_hash(iv[i]));
                                        }
                                    });
                                } else {
                                    for_rows!(|i| {
                                        if valid.as_ref().is_none_or(|v| v.get(i)) {
                                            state!(i).add_i64(iv[i]);
                                        }
                                    });
                                }
                            } else {
                                stage::timed(Stage::Decode, || blk.decode_f64(&mut fv))?;
                                if distinct {
                                    for_rows!(|i| {
                                        if valid.as_ref().is_none_or(|v| v.get(i)) {
                                            state!(i).add_hash(num_hash(fv[i]));
                                        }
                                    });
                                } else if single && full {
                                    // vector kernels over the whole block
                                    let (sum, c) = simd::sum_f64(&fv, valid.as_ref());
                                    let s = state!(0);
                                    s.sum += sum;
                                    s.count += c;
                                    if let Some((mn, mx)) = simd::min_max_f64(&fv, valid.as_ref()) {
                                        s.min = lower(s.min, mn);
                                        s.max = higher(s.max, mx);
                                    }
                                } else {
                                    for_rows!(|i| {
                                        if valid.as_ref().is_none_or(|v| v.get(i)) {
                                            state!(i).add_f64(fv[i]);
                                        }
                                    });
                                }
                            }
                        }
                        Arg::Kw(m) => {
                            let blk = reader.block(m, b)?;
                            let valid = blk.validity();
                            if distinct && single {
                                // without grouping: mark the codes seen in the dictionary bitmap, and hash the dictionary
                                // strings once per code after the pass (not per row)
                                stage::timed(Stage::Decode, || blk.decode_u32(&mut codes32))?;
                                let card = m.kw.map_or(0, |k| k.dict_count) as usize;
                                if card > 0 && codes32.iter().any(|c| *c as usize >= card) {
                                    return Err(Error::corrupt("dictionary code out of range in keyword column"));
                                }
                                let seen = kw_seen[ai].get_or_insert_with(|| Bitmap::new(card, false));
                                match (&valid, full) {
                                    (None, true) => codes32.iter().for_each(|c| seen.set(*c as usize)),
                                    _ => {
                                        for_rows!(|i| {
                                            if valid.as_ref().is_none_or(|v| v.get(i)) {
                                                seen.set(codes32[i] as usize);
                                            }
                                        });
                                    }
                                }
                            } else if distinct {
                                stage::timed(Stage::Decode, || blk.decode_i64(&mut codes))?;
                                let cache = &mut kw_hash[ai];
                                for_rows!(|i| {
                                    if valid.as_ref().is_none_or(|v| v.get(i)) {
                                        let code = codes[i];
                                        let h = match cache.get(&code) {
                                            Some(h) => *h,
                                            None => {
                                                let h = hash_bytes(&reader.dict_get(m, code as u32)?);
                                                cache.insert(code, h);
                                                h
                                            }
                                        };
                                        state!(i).add_hash(h);
                                    }
                                });
                            } else {
                                for_rows!(|i| {
                                    if valid.as_ref().is_none_or(|v| v.get(i)) {
                                        state!(i).count += 1;
                                    }
                                });
                            }
                        }
                        Arg::Expr(_) => {
                            let Some(ev) = evals[ai].as_mut() else {
                                return Err(Error::corrupt("evaluator missing"));
                            };
                            if !full && (cnt as usize) * 16 <= n {
                                // few rows selected in the block: the expression is computed only over them (point column reads)
                                let (vals, valid) = ev.eval_num_rows(view, b, &rows_buf)?;
                                for (k, ri) in rows_buf.iter().enumerate() {
                                    if valid.is_none_or(|v| v.get(k)) {
                                        if distinct {
                                            state!(*ri as usize).add_hash(num_hash(vals[k]));
                                        } else {
                                            state!(*ri as usize).add_f64(vals[k]);
                                        }
                                    }
                                }
                                continue;
                            }
                            let (vals, valid): (&[f64], Option<&Bitmap>) = ev.eval_num_block(view, b)?;
                            if distinct {
                                for_rows!(|i| {
                                    if valid.is_none_or(|v| v.get(i)) {
                                        state!(i).add_hash(num_hash(vals[i]));
                                    }
                                });
                            } else if single && full {
                                let (sum, c) = simd::sum_f64(vals, valid);
                                let s = state!(0);
                                s.sum += sum;
                                s.count += c;
                                if let Some((mn, mx)) = simd::min_max_f64(vals, valid) {
                                    s.min = lower(s.min, mn);
                                    s.max = higher(s.max, mx);
                                }
                            } else {
                                for_rows!(|i| {
                                    if valid.is_none_or(|v| v.get(i)) {
                                        state!(i).add_f64(vals[i]);
                                    }
                                });
                            }
                        }
                    }
                }
            }
            for (ai, seen) in kw_seen.iter().enumerate() {
                if let (Some(seen), Arg::Kw(m)) = (seen, &args[ai]) {
                    let g = local.index(0, na, &pay)? as usize;
                    match reader.dict_hashes(m)? {
                        Some(hashes) => {
                            for code in seen.iter_ones() {
                                if let Some(h) = hashes.get(code) {
                                    local.states[g * na + ai].add_hash(*h);
                                }
                            }
                        }
                        None => {
                            for code in seen.iter_ones() {
                                let h = hash_bytes(&reader.dict_get(m, code as u32)?);
                                local.states[g * na + ai].add_hash(h);
                            }
                        }
                    }
                }
            }
            Ok(local)
        })
    });

    // merge segment parts by group code — into the same flat table, with no per-group allocations
    let mut total = Local {
        dense: if dense_ok {
            vec![0u32; radix as usize]
        } else {
            Vec::new()
        },
        hash: HashMap::new(),
        keys: Vec::new(),
        states: Vec::new(),
        paid: 0,
    };
    for p in parts {
        let p = p?;
        for (gi, k) in p.keys.iter().enumerate() {
            let t = total.index(*k, na, &pay)? as usize;
            for ai in 0..na {
                total.states[t * na + ai].merge(&p.states[gi * na + ai]);
            }
        }
    }
    // count_distinct over the whole dictionary
    for (ai, arg) in args.iter().enumerate() {
        if let (true, Arg::Kw(m)) = (dict_only[ai], arg) {
            if !sel.is_empty() {
                let t = total.index(0, na, &pay)? as usize;
                let known = reader.dict_hashes(m).ok().flatten().unwrap_or_default();
                known.iter().for_each(|h| total.states[t * na + ai].add_hash(*h));
                for code in known.len() as u32..m.kw.map_or(0, |k| k.dict_count) {
                    total.states[t * na + ai].add_hash(hash_bytes(&reader.dict_get(m, code)?));
                }
            }
        }
    }
    let mut it = total.states.into_iter();
    let merged: ByCode = match fast {
        Some(m) => m,
        None => total
            .keys
            .iter()
            .map(|k| (*k, it.by_ref().take(na).collect()))
            .collect(),
    };
    // what leaves the segment: the groups with their states, and the strings of their keys
    let mut kept = lock(budget)?.sibling();
    kept.take_from(&mut *lock(&tables)?, merged.len() * group_bytes);
    kept.grow((merged.len() * group_bytes).saturating_sub(kept.bytes()))?;
    // (the code of a single column comes once)
    let cached = gcols.len() > 1;
    // group codes → strings (each dictionary string is read once)
    let mut dict_cache: Vec<HashMap<u64, Vec<u8>>> = gcols.iter().map(|_| HashMap::new()).collect();
    let mut groups: HashMap<GroupKey, Vec<AggState>> = HashMap::with_capacity(merged.len());
    for (mut k, states) in merged {
        let mut key: GroupKey = Vec::with_capacity(gcols.len());
        for (gi, (m, card)) in gcols.iter().enumerate() {
            let c = k % card;
            k /= card;
            key.push(match m {
                Some(m) if c < card - 1 => Some(match dict_cache[gi].get(&c) {
                    Some(v) => {
                        kept.grow(v.len())?;
                        v.clone()
                    }
                    None => {
                        let v = reader.dict_get(m, c as u32)?;
                        kept.grow(v.len())?;
                        if cached {
                            grow(NULL_GROUP_BYTES + v.len())?;
                            dict_cache[gi].insert(c, v.clone());
                        }
                        v
                    }
                }),
                _ => None,
            });
        }
        groups.insert(key, states);
    }
    Ok(Partial { groups, mem: kept })
}

fn lock(budget: &Mutex<Reservation>) -> Result<std::sync::MutexGuard<'_, Reservation>> {
    budget
        .lock()
        .map_err(|_| Error::Unavailable("budget lock poisoned".into()))
}

/// Flat accumulators of one aggregate indexed by group code.
struct DenseAcc {
    cnt: Vec<u64>,
    sum: Vec<f64>,
    min: Vec<f64>,
    max: Vec<f64>,
}

/// Grouping by a single keyword column with dense state arrays (see the call site).
/// Group `card - 1` — rows with null in the grouping column. `None` — no memory for the arrays.
#[allow(clippy::too_many_arguments)]
fn dense_group(
    view: &SegmentView,
    sel: &RoaringBitmap,
    gm: &Arc<ColumnMeta>,
    card: usize,
    aggs: &[AggSpec],
    args: &[Arg],
    blocks: &[(usize, u64)],
    budget: &Mutex<Reservation>,
) -> Result<Option<ByCode>> {
    let reader = &view.reader;
    let na = aggs.len();
    let br = reader.block_rows() as u32;
    let need_minmax: Vec<bool> = aggs
        .iter()
        .map(|a| matches!(a.func, AggFunc::Min | AggFunc::Max | AggFunc::Stats))
        .collect();
    let chunk = crate::par::chunk_of_state(view.par, blocks.len(), 16);
    // (a set per part and one they are merged into)
    let nchunks = crate::par::parts_of(view.par, blocks.len(), chunk) + 1;
    let arrays = card * (8 + na * 32);
    let before = lock(budget)?.bytes();
    if lock(budget)?.grow(nchunks * arrays).is_err() {
        return Ok(None);
    }
    type Part = (Vec<u64>, Vec<DenseAcc>);
    let parts: Vec<Result<Part>> = crate::par::map_chunks(view.par, blocks, chunk, |part| {
        view.scope(|| {
            let mut rows_cnt = vec![0u64; card];
            let mut accs: Vec<DenseAcc> = (0..na)
                .map(|ai| DenseAcc {
                    cnt: vec![0; card],
                    sum: vec![0.0; card],
                    min: if need_minmax[ai] {
                        vec![f64::INFINITY; card]
                    } else {
                        Vec::new()
                    },
                    max: if need_minmax[ai] {
                        vec![f64::NEG_INFINITY; card]
                    } else {
                        Vec::new()
                    },
                })
                .collect();
            let (mut gid, mut fv, mut rows_buf) = (Vec::<u32>::new(), Vec::<f64>::new(), Vec::<u32>::new());
            let null_g = (card - 1) as u32;
            let (mut hist, mut touched) = (Vec::<u64>::new(), Vec::<u32>::new());
            let mut runs: Vec<(u32, u32, u32)> = Vec::new();
            for &(b, cnt) in part {
                let start = b as u32 * br;
                let n = reader.rows_in_block(b);
                let full = cnt as usize == n;
                let gblk = reader.block(gm, b)?;
                stage::timed(Stage::Decode, || gblk.decode_u32(&mut gid))?;
                // codes are taken from the file: guard against values outside the dictionary so indexing does not panic
                let mut outside = false;
                match gblk.validity() {
                    Some(v) => {
                        for (i, g) in gid.iter_mut().enumerate() {
                            if v.get(i) {
                                outside |= *g >= null_g;
                            } else {
                                *g = null_g;
                            }
                        }
                    }
                    None => outside = gid.iter().any(|g| *g >= null_g),
                }
                if outside {
                    return Err(Error::corrupt("dictionary code out of range in group column"));
                }
                hist.clear();
                // runs of equal codes (data is often sorted by dimensions): if there are few runs,
                // aggregates are computed per run — the run sum in registers (vector kernel), one group state
                // update per run instead of a "write → read" dependency on every row
                runs.clear();
                if full {
                    let mut st = 0usize;
                    for i in 1..=n {
                        if i == n || gid[i] != gid[st] {
                            runs.push((gid[st], st as u32, i as u32));
                            st = i;
                        }
                        if runs.len() * 8 > n {
                            runs.clear();
                            break;
                        }
                    }
                }
                rows_buf.clear();
                if !runs.is_empty() {
                    for &(g, st, en) in &runs {
                        rows_cnt[g as usize] += (en - st) as u64;
                    }
                } else if full {
                    for g in &gid {
                        rows_cnt[*g as usize] += 1;
                    }
                } else {
                    rows_buf.extend(sel.range(start..start + n as u32).map(|r| r - start));
                    for i in &rows_buf {
                        rows_cnt[gid[*i as usize] as usize] += 1;
                    }
                }
                for (ai, arg) in args.iter().enumerate() {
                    let Arg::Num(m) = arg else { continue };
                    if m.blocks[b].null_count as usize == n {
                        continue;
                    }
                    let mut block_hist = false;
                    let blk = reader.block(m, b)?;
                    stage::timed(Stage::Decode, || blk.decode_f64(&mut fv))?;
                    let valid = blk.validity();
                    let acc = &mut accs[ai];
                    let mm = need_minmax[ai];
                    macro_rules! upd {
                        ($i:expr) => {{
                            let (g, v) = (gid[$i] as usize, fv[$i]);
                            acc.cnt[g] += 1;
                            acc.sum[g] += v;
                            if mm {
                                acc.min[g] = lower(acc.min[g], v);
                                acc.max[g] = higher(acc.max[g], v);
                            }
                        }};
                    }
                    if !runs.is_empty() {
                        for &(g, st, en) in &runs {
                            let (g, st, en) = (g as usize, st as usize, en as usize);
                            let vals = &fv[st..en];
                            let (sum, c, mn, mx) = match &valid {
                                None => {
                                    let (mn, mx) = if mm {
                                        simd::min_max_f64(vals, None).unwrap_or((f64::INFINITY, f64::NEG_INFINITY))
                                    } else {
                                        (f64::INFINITY, f64::NEG_INFINITY)
                                    };
                                    (simd::sum_f64(vals, None).0, vals.len() as u64, mn, mx)
                                }
                                Some(v) => {
                                    // gaps: branch-free selection by the bitmap bit, 4 independent accumulators
                                    let w = v.words();
                                    let (mut acc4, mut c, mut mn, mut mx) =
                                        ([0.0f64; 4], 0u64, f64::INFINITY, f64::NEG_INFINITY);
                                    for (k, x) in vals.iter().enumerate() {
                                        let i = st + k;
                                        let on = (w[i >> 6] >> (i & 63)) & 1;
                                        acc4[k & 3] += if on == 1 { *x } else { 0.0 };
                                        c += on;
                                        if mm {
                                            let (lo, hi) = if on == 1 {
                                                (*x, *x)
                                            } else {
                                                (f64::INFINITY, f64::NEG_INFINITY)
                                            };
                                            mn = lower(mn, lo);
                                            mx = higher(mx, hi);
                                        }
                                    }
                                    ((acc4[0] + acc4[2]) + (acc4[1] + acc4[3]), c, mn, mx)
                                }
                            };
                            acc.cnt[g] += c;
                            acc.sum[g] += sum;
                            if mm {
                                acc.min[g] = lower(acc.min[g], mn);
                                acc.max[g] = higher(acc.max[g], mx);
                            }
                        }
                        continue;
                    }
                    match (&valid, full) {
                        (None, true) if !mm => {
                            // with no gaps the value count equals the number of group rows in the block — the block
                            // histogram provides it, and the loop keeps just one addition per row
                            for (g, v) in gid.iter().zip(&fv) {
                                acc.sum[*g as usize] += *v;
                            }
                            block_hist = true;
                        }
                        (None, true) => {
                            for (g, v) in gid.iter().zip(&fv) {
                                let (g, v) = (*g as usize, *v);
                                acc.sum[g] += v;
                                acc.min[g] = lower(acc.min[g], v);
                                acc.max[g] = higher(acc.max[g], v);
                            }
                            block_hist = true;
                        }
                        (Some(v), true) if !mm => {
                            // gaps: the null contribution is zeroed by a mask, with no per-row branch
                            for (w, (gs, vs)) in gid.chunks(64).zip(fv.chunks(64)).enumerate() {
                                let bits = v.words()[w];
                                for (k, (g, x)) in gs.iter().zip(vs).enumerate() {
                                    let on = (bits >> k) & 1;
                                    acc.cnt[*g as usize] += on;
                                    acc.sum[*g as usize] += if on == 1 { *x } else { 0.0 };
                                }
                            }
                        }
                        (Some(v), true) => v.iter_ones().for_each(|i| upd!(i)),
                        (v, false) => {
                            for &ri in &rows_buf {
                                let i = ri as usize;
                                if v.as_ref().is_none_or(|v| v.get(i)) {
                                    upd!(i)
                                }
                            }
                        }
                    }
                    if block_hist {
                        if hist.is_empty() {
                            // the block's group histogram is computed once per block
                            hist.resize(card, 0);
                            for g in &gid {
                                hist[*g as usize] += 1;
                            }
                            touched.clear();
                            touched.extend((0..card as u32).filter(|g| hist[*g as usize] > 0));
                        }
                        for g in &touched {
                            acc.cnt[*g as usize] += hist[*g as usize];
                        }
                    }
                }
            }
            Ok((rows_cnt, accs))
        })
    });
    let mut rows_cnt = vec![0u64; card];
    let mut total: Vec<DenseAcc> = (0..na)
        .map(|_| DenseAcc {
            cnt: vec![0; card],
            sum: vec![0.0; card],
            min: vec![f64::INFINITY; card],
            max: vec![f64::NEG_INFINITY; card],
        })
        .collect();
    for p in parts {
        let (rc, accs) = p?;
        for g in 0..card {
            rows_cnt[g] += rc[g];
        }
        for (t, a) in total.iter_mut().zip(&accs) {
            for g in 0..card {
                t.cnt[g] += a.cnt[g];
                t.sum[g] += a.sum[g];
            }
            for (g, v) in a.min.iter().enumerate() {
                t.min[g] = lower(t.min[g], *v);
            }
            for (g, v) in a.max.iter().enumerate() {
                t.max[g] = higher(t.max[g], *v);
            }
        }
    }
    // (the arrays of the parts are merged and gone)
    lock(budget)?.shrink_to(before + arrays);
    let found = rows_cnt.iter().filter(|n| **n > 0).count();
    lock(budget)?.grow(found * (NULL_GROUP_BYTES + na * std::mem::size_of::<AggState>()))?;
    let mut out = Vec::with_capacity(found);
    for g in 0..card {
        if rows_cnt[g] == 0 {
            continue;
        }
        let states = (0..na)
            .map(|ai| match &args[ai] {
                Arg::Star => AggState {
                    count: rows_cnt[g],
                    ..Default::default()
                },
                _ => AggState {
                    count: total[ai].cnt[g],
                    sum: total[ai].sum[g],
                    min: total[ai].min[g],
                    max: total[ai].max[g],
                    ..Default::default()
                },
            })
            .collect();
        out.push((g as u64, states));
    }
    Ok(Some(out))
}
