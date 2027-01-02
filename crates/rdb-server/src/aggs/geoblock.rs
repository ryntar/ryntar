//! Block-mode collection of root aggregations over a `geo_point` field: `geo_centroid`, `geo_bounds`,
//! `value_count`, `geo_distance` and the grids, without sub-aggregations. The points of the matching rows are
//! read in tight loops: from the decoded columns the row-by-row collectors read too (`Seg::dv`, cached) when
//! the matches are many, else by point reads of the column blocks; they go into the accumulators in row order,
//! each row's first point and then its further ones, so the sums come out bit for bit as the row-by-row
//! collectors (`collect_one`) give them.

use super::ext::{XDef, XSt};
use super::{AggDef, Bucket, Kind, MetricKind, NumsOp, St};
use crate::col::Col;
use crate::error::EsResult;
use crate::index::{Dv, MultiCol, MvVals, Seg, SegState};
use crate::mapping::FType;
use crate::query::ShardCtx;
use rdb_common::sync::Arc;
use roaring::RoaringBitmap;

/// An aggregation this module collects in a segment, with the columns of its field.
pub(super) struct Planned {
    what: What,
    lat: Option<Col>,
    lon: Option<Col>,
    more: Option<(Arc<MultiCol>, Arc<MultiCol>)>,
    /// the further latitudes alone (what `value_count` counts)
    lat_more: Option<Arc<MultiCol>>,
    seg: Arc<Seg>,
    col: u32,
    /// the decoded columns, when the rows are read from them (see [`Planned::dense_for`])
    dense: Option<(Arc<Dv>, Arc<Dv>)>,
}

/// Matches per row of the segment from which the points are read from the decoded columns.
const DENSE: u64 = 32;
/// Points whose distances are told at a time.
const MANY: usize = 512;

impl Planned {
    /// Reads the points from the decoded columns when the matches `docs` are many.
    fn dense_for(&mut self, docs: &RoaringBitmap) -> EsResult<()> {
        self.dense_if(docs.len() * DENSE >= self.seg.rows as u64)
    }

    /// The decoded columns when the cache holds them, else (`build`) decoded into the cache.
    fn dense_if(&mut self, build: bool) -> EsResult<()> {
        if self.lat.is_none() || self.lon.is_none() {
            return Ok(());
        }
        let (a, b) = if build {
            (self.seg.dv(self.col)?, self.seg.dv(self.col + 1)?)
        } else {
            // the decoded columns only when they are at hand (the key `Seg::dv` caches them by)
            let cached = |col: u32| crate::index::STRUCTS.get::<Dv>((self.seg.reader.file_id(), 10, col));
            match (cached(self.col), cached(self.col + 1)) {
                (Some(a), Some(b)) => (a, b),
                _ => return Ok(()),
            }
        };
        if matches!((&*a, &*b), (Dv::F { .. }, Dv::F { .. })) {
            self.dense = Some((a, b));
        }
        Ok(())
    }
}

enum What {
    Nums(NumsOp),
    Count,
    Distance,
    Grid,
}

/// The plan for root aggregation `d` in segment `st`, when this module takes it.
pub(super) fn plan(d: &AggDef, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Option<Planned>> {
    if !d.subs.is_empty() {
        return Ok(None);
    }
    let (what, field) = match &d.kind {
        Kind::Nums {
            op: op @ (NumsOp::GeoCentroid | NumsOp::GeoBounds),
            fields,
            missing,
            filters,
            ..
        } if filters.is_empty() && missing.iter().all(Option::is_none) => (What::Nums(*op), &fields[0]),
        Kind::Metric {
            kind: MetricKind::ValueCount,
            field,
            missing: None,
        } => (What::Count, field),
        Kind::X(x) => match &**x {
            XDef::GeoDistance(def) if !def.ranges.is_empty() => (What::Distance, &def.field),
            XDef::GeoGrid(def) => (What::Grid, &def.field),
            _ => return Ok(None),
        },
        _ => return Ok(None),
    };
    if ctx.runtime_field(field).is_some() {
        return Ok(None);
    }
    let Some(f) = ctx.mapping.get(field).filter(|f| matches!(f.ty, FType::GeoPoint)) else {
        return Ok(None);
    };
    let seg = &st.seg;
    let more = match (seg.multi.get(&f.col), seg.multi.get(&(f.col + 1))) {
        (Some(a), Some(b)) => Some((a.clone(), b.clone())),
        _ => None,
    };
    Ok(Some(Planned {
        what,
        lat: Col::open(seg, f.col)?,
        lon: Col::open(seg, f.col + 1)?,
        more,
        lat_more: seg.multi.get(&f.col).cloned(),
        seg: seg.clone(),
        col: f.col,
        dense: None,
    }))
}

#[inline]
fn bit(valid: &[u64], i: usize) -> bool {
    valid.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 1)
}

/// Calls `f(row, first point)` for every row of `docs` in row order (`None`: the row has no first point).
fn each_row(p: &Planned, docs: &RoaringBitmap, f: impl FnMut(u32, Option<(f64, f64)>)) -> EsResult<()> {
    rows_in(p, docs, span(docs), f)
}

/// The rows from the first of `docs` to its last.
fn span(docs: &RoaringBitmap) -> std::ops::Range<u32> {
    match (docs.min(), docs.max()) {
        (Some(a), Some(z)) => a..z + 1,
        _ => 0..0,
    }
}

/// `rows` in parts, before each of which the clock is looked at: a loop over one row after another has no time for it.
fn stretches_of(rows: std::ops::Range<u32>) -> impl Iterator<Item = std::ops::Range<u32>> {
    const PART: u32 = 1 << 14;
    let end = rows.end;
    rows.step_by(PART as usize).map(move |from| {
        crate::util::in_time();
        from..from.saturating_add(PART).min(end)
    })
}

/// [`each_row`] over the rows of `docs` in `rows`.
fn rows_in(
    p: &Planned,
    docs: &RoaringBitmap,
    rows: std::ops::Range<u32>,
    mut f: impl FnMut(u32, Option<(f64, f64)>),
) -> EsResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    if let Some((a, b)) = &p.dense {
        let (Dv::F { vals: la, valid: va }, Dv::F { vals: lo, valid: vo }) = (&**a, &**b) else {
            unreachable!("dense columns are of doubles");
        };
        let mut one = |r: u32| {
            let i = r as usize;
            let ok = i < la.len()
                && i < lo.len()
                && va.as_ref().is_none_or(|v| v.get(i))
                && vo.as_ref().is_none_or(|v| v.get(i));
            f(r, ok.then(|| (la[i], lo[i])));
        };
        for rows in stretches_of(rows) {
            if docs.range_cardinality(rows.clone()) == rows.len() as u64 {
                rows.for_each(&mut one);
            } else {
                docs.range(rows).for_each(&mut one);
            }
        }
        return Ok(());
    }
    let (Some(la), Some(lo)) = (&p.lat, &p.lon) else {
        for rows in stretches_of(rows) {
            docs.range(rows).for_each(|r| f(r, None));
        }
        return Ok(());
    };
    let br = la.block_rows() as u32;
    let (mut lav, mut lov, mut va, mut vo) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    let (mut ca, mut co) = (la.cursor(), lo.cursor());
    let blocks = rows.start / br..(rows.end.div_ceil(br)).min(la.blocks() as u32);
    for b in blocks {
        let first = b * br;
        let n = la.rows_in_block(b as usize) as u32;
        let range = first.max(rows.start)..(first + n).min(rows.end);
        let k = docs.range_cardinality(range.clone());
        if k == 0 {
            continue;
        }
        crate::util::paced(k as usize);
        if k * 16 < n as u64 {
            // a few rows of the block: point reads, without unpacking it
            for r in docs.range(range) {
                let pt = match (ca.f64(r)?, co.f64(r)?) {
                    (Some(a), Some(b)) => Some((a, b)),
                    _ => None,
                };
                f(r, pt);
            }
        } else if la.block_meta(b as usize).null_count < n {
            la.decode_f64(b as usize, &mut lav, &mut va)?;
            lo.decode_f64(b as usize, &mut lov, &mut vo)?;
            let mut one = |r: u32| {
                let i = (r - first) as usize;
                f(r, (bit(&va, i) && bit(&vo, i)).then(|| (lav[i], lov[i])));
            };
            if k == (range.end - range.start) as u64 {
                range.for_each(&mut one);
            } else {
                docs.range(range).for_each(&mut one);
            }
        } else {
            docs.range(range).for_each(|r| f(r, None));
        }
    }
    Ok(())
}

/// Rows from which the work is split over several threads.
const PAR_ROWS: u64 = 1 << 14;
/// Rows of one task (a whole number of blocks).
const TASK_ROWS: u32 = 1 << 16;

/// `work` over consecutive ranges of the rows `docs` spans, on several threads when there are many rows;
/// `fold` takes the results in row order.
fn by_tasks<T: Send>(
    p: &Planned,
    docs: &RoaringBitmap,
    work: impl Fn(std::ops::Range<u32>) -> EsResult<T> + Sync,
    mut fold: impl FnMut(T),
) -> EsResult<()> {
    use rayon::prelude::*;
    let all = span(docs);
    if docs.len() < PAR_ROWS {
        fold(work(all)?);
        return Ok(());
    }
    let br = p.lat.as_ref().map_or(1, |c| c.block_rows() as u32).max(1);
    let per = (TASK_ROWS / br).max(1) * br;
    let first = all.start - all.start % per;
    let tasks: Vec<std::ops::Range<u32>> = (first..all.end)
        .step_by(per as usize)
        .map(|a| a.max(all.start)..(a + per).min(all.end))
        .collect();
    // (a few tasks per thread at a time, so that the results waiting for the fold stay small)
    let wave = rayon::current_num_threads().max(1) * 2;
    let mode = crate::exec::Mode::current();
    for group in tasks.chunks(wave) {
        let one = |r: &std::ops::Range<u32>| mode.run(|| work(r.clone()));
        let done: Vec<EsResult<T>> = group.par_iter().map(one).collect();
        for t in done {
            fold(t?);
        }
    }
    Ok(())
}

/// Calls `f` with every further point of `row`.
#[inline]
fn more_of(p: &Planned, row: u32, mut f: impl FnMut(f64, f64)) {
    if let Some((a, b)) = &p.more {
        if let (MvVals::F(la), MvVals::F(lo)) = (a.vals(), b.vals()) {
            for i in a.range(row) {
                f(la.get(i), lo.get(i));
            }
        }
    }
}

/// Collects a segment for the aggregations `defs`, when all of them are `geo_centroid`s whose points the query
/// clause `c` can total without its rows (`exec::Clause::geo_total`): the live matches. `None`: nothing collected.
pub(super) fn run_total(
    defs: &[AggDef],
    states: &mut [St],
    ctx: &ShardCtx<'_>,
    st: &SegState,
    c: &dyn crate::exec::Clause,
) -> EsResult<Option<u64>> {
    let mut totals = Vec::with_capacity(defs.len());
    for (d, s) in defs.iter().zip(states.iter()) {
        let Some(p) = plan(d, ctx, st)? else { return Ok(None) };
        let (What::Nums(NumsOp::GeoCentroid), St::Nums(acc), None) = (&p.what, s, &p.more) else {
            return Ok(None);
        };
        if exact_total(acc[0], acc[1]).is_none() || exact_total(acc[2], acc[3]).is_none() {
            return Ok(None);
        }
        let Some(t) = c.geo_total(st, p.col)? else {
            return Ok(None);
        };
        totals.push(t);
    }
    // (a clause that has a total matches rows with a point only, one point each)
    let n = totals.first().map(|t| t.n);
    for (t, s) in totals.into_iter().zip(states) {
        if let St::Nums(acc) = s {
            if let (Some(lat), Some(lon)) = (exact_total(acc[0], acc[1]), exact_total(acc[2], acc[3])) {
                add_points(acc, (lat, lon), t.lat as i128, t.lon as i128, t.n);
            }
        }
    }
    Ok(n)
}

/// Adds `n` points whose encodings add up to `ya` and `xa` to a state whose exact sums are `at`.
fn add_points(acc: &mut [f64], at: (i128, i128), ya: i128, xa: i128, n: u64) {
    if n > 0 {
        set_total(&mut acc[0..2], at.0 + ya * 45);
        set_total(&mut acc[2..4], at.1 + xa * 90);
        acc[4] += n as f64;
        acc[5] = acc[5].max(0.0);
        acc[6] += n as f64;
    }
}

/// Collects the rows `docs` of the segment into `s`.
pub(super) fn run(mut p: Planned, d: &AggDef, s: &mut St, docs: &RoaringBitmap) -> EsResult<()> {
    match (&p.what, &d.kind, s) {
        (What::Nums(op), _, St::Nums(acc)) => {
            cov(0);
            let op = *op;
            if op == NumsOp::GeoCentroid {
                if let (Some(lat), Some(lon)) = (exact_total(acc[0], acc[1]), exact_total(acc[2], acc[3])) {
                    cov(4);
                    // (one pass over the rows: the blocks are decoded in the parallel parts instead of the
                    // whole columns into the cache, where those of a large field push each other out)
                    p.dense_if(false)?;
                    centroid_exact(&p, docs, acc, lat, lon)?;
                    return Ok(());
                }
            }
            p.dense_for(docs)?;
            if let (Some((a, b)), None, NumsOp::GeoCentroid) = (&p.dense, &p.more, op) {
                if let (Dv::F { vals: la, valid: None }, Dv::F { vals: lo, valid: None }) = (&**a, &**b) {
                    if la.len() >= p.seg.rows as usize && lo.len() >= p.seg.rows as usize {
                        cov(4);
                        centroid_dense(acc, la, lo, docs);
                        return Ok(());
                    }
                }
            }
            if p.dense.is_some() && op == NumsOp::GeoCentroid {
                // one loop: the sums' chain of additions bounds it, the rest runs beside
                let mut pts: Vec<(f64, f64)> = Vec::new();
                each_row(&p, docs, |row, first| {
                    if let Some((a, b)) = first {
                        pts.push(crate::geo::quantize(a, b));
                    }
                    more_of(&p, row, |a, b| pts.push(crate::geo::quantize(a, b)));
                    if pts.len() >= 4096 {
                        centroid_sums(acc, &pts);
                        pts.clear();
                    }
                })?;
                centroid_sums(acc, &pts);
                return Ok(());
            }
            each_row(&p, docs, |row, first| {
                if let Some((a, b)) = first {
                    op.add(acc, a, b);
                }
                more_of(&p, row, |a, b| op.add(acc, a, b));
            })
        }
        (What::Count, _, St::Met(m)) => {
            cov(1);
            // a row counts its first latitude and every further point
            let mut n = 0u64;
            if let Some(la) = &p.lat {
                let br = la.block_rows() as u32;
                let mut va = Vec::new();
                for b in 0..la.blocks() {
                    let first = b as u32 * br;
                    let rows = la.rows_in_block(b) as u32;
                    let range = first..first + rows;
                    let k = docs.range_cardinality(range.clone());
                    if k == 0 {
                        continue;
                    }
                    let nulls = la.block_meta(b).null_count;
                    if nulls == 0 {
                        n += k;
                    } else if nulls < rows {
                        la.validity(b, &mut va)?;
                        n += docs.range(range).filter(|&r| bit(&va, (r - first) as usize)).count() as u64;
                    }
                }
            }
            if let Some(a) = &p.lat_more {
                for part in stretches_of(span(docs)) {
                    n += docs.range(part).map(|r| a.range(r).len() as u64).sum::<u64>();
                }
            }
            m.count += n;
            Ok(())
        }
        (What::Distance, Kind::X(x), St::X(xs)) => {
            let (XDef::GeoDistance(def), XSt::Buckets(map)) = (&**x, &mut **xs) else {
                unreachable!("planned for a geo_distance aggregation");
            };
            cov(2);
            let near = Near::new(def);
            let dist = def.origin_terms();
            let mut counts = vec![0u64; def.ranges.len()];
            // (points by the stretches between the bounds, summed up for each range: rows of one point do not go
            // through all of them)
            let (at, stretches) = def.stretches();
            let mut by_stretch = vec![0u64; at.len() + 1];
            p.dense_for(docs)?;
            by_tasks(
                &p,
                docs,
                |blocks| {
                    let mut counts = vec![0u64; def.ranges.len()];
                    let mut by_stretch = vec![0u64; at.len() + 1];
                    if p.more.is_none() {
                        // (rows of one point: many at a time)
                        let (mut la, mut lo) = (Vec::with_capacity(MANY), Vec::with_capacity(MANY));
                        let mut count = |la: &mut Vec<f64>, lo: &mut Vec<f64>| {
                            crate::geo::quantize_all(la, true);
                            crate::geo::quantize_all(lo, false);
                            for (a, b) in la.drain(..).zip(lo.drain(..)) {
                                if near.may(a, b) {
                                    let d = dist.distance(a, b);
                                    by_stretch[at.partition_point(|b| *b <= d)] += 1;
                                }
                            }
                        };
                        rows_in(&p, docs, blocks, |_, first| {
                            let Some((a, b)) = first else { return };
                            la.push(a);
                            lo.push(b);
                            if la.len() == MANY {
                                count(&mut la, &mut lo);
                            }
                        })?;
                        count(&mut la, &mut lo);
                        return Ok((counts, by_stretch));
                    }
                    let mut ds: Vec<f64> = Vec::new();
                    rows_in(&p, docs, blocks, |row, first| {
                        ds.clear();
                        // as `ext::geo_points`: the quantized points of the row
                        let mut push = |a: f64, b: f64| {
                            let (a, b) = crate::geo::quantize(a, b);
                            if near.may(a, b) {
                                ds.push(dist.distance(a, b));
                            }
                        };
                        if let Some((a, b)) = first {
                            push(a, b);
                        }
                        more_of(&p, row, &mut push);
                        if let [] | [_] = ds[..] {
                            for d in &ds {
                                by_stretch[at.partition_point(|b| b <= d)] += 1;
                            }
                            return;
                        }
                        // (the nearest point that is not too near tells whether a range has any)
                        crate::util::paced(def.ranges.len() + ds.len());
                        ds.retain(|d| !d.is_nan());
                        ds.sort_unstable_by(f64::total_cmp);
                        let far = ds.last().copied().unwrap_or(f64::NEG_INFINITY);
                        for (i, (_, from, to)) in def.ranges.iter().enumerate() {
                            // (in the order of `from`)
                            if *from > far {
                                break;
                            }
                            let first = ds.get(ds.partition_point(|d| *d < *from));
                            if first.is_some_and(|d| to.is_none_or(|to| *d < to)) {
                                counts[i] += 1;
                            }
                        }
                    })?;
                    Ok((counts, by_stretch))
                },
                |(c, s)| {
                    counts.iter_mut().zip(c).for_each(|(x, y)| *x += y);
                    by_stretch.iter_mut().zip(s).for_each(|(x, y)| *x += y);
                },
            )?;
            // (how many are in the stretches before each)
            let mut before = vec![0u64];
            before.extend(by_stretch.iter().scan(0, |sum, n| {
                *sum += n;
                Some(*sum)
            }));
            for (c, (from, to)) in counts.iter_mut().zip(&stretches) {
                *c += before[*to.max(from)] - before[*from];
            }
            for (i, c) in counts.into_iter().enumerate() {
                if c > 0 {
                    let b = map.entry(super::TKey::I(i as i64)).or_insert_with(|| Bucket {
                        count: 0,
                        subs: Vec::new(),
                    });
                    b.count += c;
                }
            }
            Ok(())
        }
        (What::Grid, Kind::X(x), St::X(xs)) => {
            let (XDef::GeoGrid(def), XSt::Buckets(map)) = (&**x, &mut **xs) else {
                unreachable!("planned for a grid aggregation");
            };
            cov(3);
            p.dense_for(docs)?;
            let mut cells: Vec<i64> = Vec::new();
            let mut full = false;
            let mut rows = def
                .tile
                .then(|| crate::geo::TileRows::new(1u32 << def.precision.min(31)));
            each_row(&p, docs, |row, first| {
                cells.clear();
                let mut push = |a: f64, b: f64| {
                    let (a, b) = crate::geo::quantize(a, b);
                    if let Some(c) = def.cell_in(a, b, rows.as_mut()) {
                        cells.push(c);
                    }
                };
                if let Some((a, b)) = first {
                    push(a, b);
                }
                more_of(&p, row, &mut push);
                if cells.len() > 1 {
                    cells.sort_unstable();
                    cells.dedup();
                }
                if map.len() % 1024 == 0 {
                    crate::memgov::tick("<agg>");
                }
                for &c in &cells {
                    full = full || super::ext::one_more(map, &super::TKey::I(c)).is_err();
                    if full {
                        return;
                    }
                    map.entry(super::TKey::I(c))
                        .or_insert_with(|| Bucket {
                            count: 0,
                            subs: Vec::new(),
                        })
                        .count += 1;
                }
            })?;
            match full {
                true => Err(super::limits::too_many_buckets(
                    super::limits::MAX_SHARD_HISTOGRAM_BUCKETS,
                )),
                false => Ok(()),
            }
        }
        _ => unreachable!("a plan of this module is made for its state"),
    }
}

/// `NumsOp::GeoCentroid.add` of the quantized points `pts` in order, the steps that do not depend on the
/// order taken once.
fn centroid_sums(acc: &mut [f64], pts: &[(f64, f64)]) {
    if pts.is_empty() {
        return;
    }
    match (exact_total(acc[0], acc[1]), exact_total(acc[2], acc[3])) {
        (Some(lat), Some(lon)) => {
            let (mut dlat, mut dlon) = (0i128, 0i128);
            for part in pts.chunks(1 << 16) {
                let (mut a, mut b) = (0i64, 0i64);
                for &(y, x) in part {
                    debug_assert!((y * GRID).fract() == 0.0 && (x * GRID).fract() == 0.0);
                    a += (y * GRID) as i64;
                    b += (x * GRID) as i64;
                }
                dlat += a as i128;
                dlon += b as i128;
            }
            set_total(&mut acc[0..2], lat + dlat);
            set_total(&mut acc[2..4], lon + dlon);
        }
        _ => {
            let (mut lat, mut lon) = ([acc[0], acc[1]], [acc[2], acc[3]]);
            for &(a, b) in pts {
                super::compensated_add(&mut lat, a);
                super::compensated_add(&mut lon, b);
            }
            acc[0..2].copy_from_slice(&lat);
            acc[2..4].copy_from_slice(&lon);
        }
    }
    // (counts of whole numbers: one sum is the same as as many additions of one)
    acc[4] += pts.len() as f64;
    acc[5] = acc[5].max(0.0);
    acc[6] += pts.len() as f64;
}

static NO_ROWS: rdb_common::sync::LazyLock<RoaringBitmap> = rdb_common::sync::LazyLock::new(RoaringBitmap::new);

/// The `geo_centroid` of the rows `docs` from a state whose sums are exact (`lat`, `lon`: their totals in units
/// of 2⁻³⁰, see [`exact_total`]): every point's quantized coordinates are `enc_lat · 45` and `enc_lon · 90` such
/// units, and every addition keeps the sums exact (totals far below 2⁶⁰), so the state the additions one by one
/// leave is that of the integer total, whatever the order. The rows are summed in parallel parts.
fn centroid_exact(p: &Planned, docs: &RoaringBitmap, acc: &mut [f64], lat: i128, lon: i128) -> EsResult<()> {
    let (mut ya, mut xa, mut n) = (0i128, 0i128, 0u64);
    let firsts = crate::geototals::total(&p.seg, p.col, docs)?;
    if let Some(t) = firsts {
        (ya, xa, n) = (t.lat as i128, t.lon as i128, t.n);
    }
    let by_rows = match (firsts, &p.more) {
        (Some(_), None) => false,
        // (only the further points are left)
        (Some(_), Some(_)) => {
            for row in stretches_of(span(docs)).flat_map(|part| docs.range(part)) {
                more_of(p, row, |a, b| {
                    ya += crate::geo::enc_lat(a) as i128;
                    xa += crate::geo::enc_lon(b) as i128;
                    n += 1;
                });
            }
            false
        }
        (None, _) => true,
    };
    by_tasks(
        p,
        if by_rows { docs } else { &NO_ROWS },
        |rows| {
            let (mut ya, mut xa, mut n) = (0i128, 0i128, 0u64);
            rows_in(p, docs, rows, |row, first| {
                if let Some((a, b)) = first {
                    ya += crate::geo::enc_lat(a) as i128;
                    xa += crate::geo::enc_lon(b) as i128;
                    n += 1;
                }
                more_of(p, row, |a, b| {
                    ya += crate::geo::enc_lat(a) as i128;
                    xa += crate::geo::enc_lon(b) as i128;
                    n += 1;
                });
            })?;
            Ok((ya, xa, n))
        },
        |(a, b, k)| {
            ya += a;
            xa += b;
            n += k;
        },
    )?;
    add_points(acc, (lat, lon), ya, xa, n);
    Ok(())
}

/// Quantized coordinates are whole multiples of 2⁻³⁰ degrees (`k · 180 / 2³²`, `k · 360 / 2³²`).
const GRID: f64 = (1u64 << 30) as f64;

/// The exact total that a compensated sum `(s, c)` (see `compensated_add`) of quantized coordinates stands for,
/// in units of 2⁻³⁰.
///
/// Values on that lattice of at most 2⁸ in size keep every step of the compensated sum exact but one: `v - c`
/// is exact (both on the lattice, small), `s + corrected` is the exact running total rounded once, and
/// `(t - s) - corrected` is exactly that rounding's error (Fast2Sum: a sum on the lattice is inexact only above
/// 2²³, far above `corrected`). So after any sequence of additions `s` is the total rounded to the nearest
/// double and `c = s - total`, whatever the order: the sum of the values as integers gives the same state.
/// (Below 2⁶⁰ a rounding error stays within 2⁸.) `None`: a state off the lattice or beyond the bounds (the additions then go one by one).
fn exact_total(s: f64, c: f64) -> Option<i128> {
    let (a, b) = (s * GRID, c * GRID);
    let whole = |x: f64| x.is_finite() && x.fract() == 0.0 && x.abs() < 2f64.powi(100);
    (whole(a) && whole(b) && s.abs() < 2f64.powi(60) && c.abs() <= 256.0).then(|| a as i128 - b as i128)
}

/// The state of a compensated sum whose exact total is `t` units of 2⁻³⁰ (see [`exact_total`]).
fn set_total(acc: &mut [f64], t: i128) {
    let s = t as f64;
    acc[0] = s / GRID;
    acc[1] = ((s as i128) - t) as f64 / GRID;
}

/// [`centroid_sums`] of the rows `docs` of columns without nulls and further points: runs of consecutive
/// rows are quantized a slice at a time (a loop without branches) before the sums take them.
///
/// A run whose sums are exact (see [`exact_total`]) adds the encodings as integers straight from the columns:
/// a quantized latitude is `enc_lat · 45` units of 2⁻³⁰, a longitude `enc_lon · 90`, exactly the integers
/// [`centroid_sums`] takes from the quantized doubles.
fn centroid_dense(acc: &mut [f64], la: &[f64], lo: &[f64], docs: &RoaringBitmap) {
    const RUN: u32 = 4096;
    let mut q: Vec<(f64, f64)> = Vec::with_capacity(RUN as usize);
    let all = span(docs);
    let mut a = all.start;
    while a < all.end {
        crate::util::in_time();
        let b = a.saturating_add(RUN).min(all.end);
        let n = docs.range_cardinality(a..b);
        if n == 0 {
            a = b;
            continue;
        }
        if let (Some(lat), Some(lon)) = (exact_total(acc[0], acc[1]), exact_total(acc[2], acc[3])) {
            // (a run's sums of 32-bit encodings stay far inside i64)
            let (mut ya, mut xa) = (0i64, 0i64);
            if n == (b - a) as u64 {
                let (sa, so) = (&la[a as usize..b as usize], &lo[a as usize..b as usize]);
                for (&y, &x) in sa.iter().zip(so) {
                    ya += crate::geo::enc_lat(y);
                    xa += crate::geo::enc_lon(x);
                }
            } else {
                for r in docs.range(a..b) {
                    ya += crate::geo::enc_lat(la[r as usize]);
                    xa += crate::geo::enc_lon(lo[r as usize]);
                }
            }
            set_total(&mut acc[0..2], lat + ya as i128 * 45);
            set_total(&mut acc[2..4], lon + xa as i128 * 90);
            acc[4] += n as f64;
            acc[5] = acc[5].max(0.0);
            acc[6] += n as f64;
            a = b;
            continue;
        }
        q.clear();
        if n == (b - a) as u64 {
            let (sa, so) = (&la[a as usize..b as usize], &lo[a as usize..b as usize]);
            q.extend(sa.iter().zip(so).map(|(&y, &x)| crate::geo::quantize(y, x)));
        } else if n > 0 {
            q.extend(
                docs.range(a..b)
                    .map(|r| crate::geo::quantize(la[r as usize], lo[r as usize])),
            );
        }
        centroid_sums(acc, &q);
        a = b;
    }
}

/// A conservative test that a point may lie within the farthest bound of the ranges of a `geo_distance`
/// aggregation (every range bounded): a point it rejects is in no range. The box around the origin is that
/// of the circle on the sphere, widened by half a percent and a hundredth of a degree, far more than the
/// error of the distance the ranges are tested with.
struct Near {
    on: bool,
    lat0: f64,
    lat1: f64,
    lon0: f64,
    lon1: f64,
}

impl Near {
    fn new(def: &super::geoagg::DistDef) -> Near {
        let off = Near {
            on: false,
            lat0: 0.0,
            lat1: 0.0,
            lon0: 0.0,
            lon1: 0.0,
        };
        let Some(max) = def
            .ranges
            .iter()
            .map(|r| r.2)
            .try_fold(0.0f64, |m, t| t.map(|t| m.max(t)))
        else {
            return off;
        };
        if def.plane || !max.is_finite() || !def.lat.is_finite() || !def.lon.is_finite() || def.lon.abs() > 180.0 {
            return off;
        }
        let meters = max / def.per_meter;
        let r = meters / crate::geo::EARTH_MEAN_RADIUS_M * 1.005 + 0.01f64.to_radians();
        let lat = def.lat.to_radians();
        let (lat0, lat1) = (lat - r, lat + r);
        if r >= std::f64::consts::FRAC_PI_4
            || lat0 <= -std::f64::consts::FRAC_PI_2
            || lat1 >= std::f64::consts::FRAC_PI_2
        {
            return off;
        }
        let dlon = (r.sin() / lat.cos()).min(1.0).asin();
        Near {
            on: true,
            lat0: lat0.to_degrees(),
            lat1: lat1.to_degrees(),
            lon0: def.lon - dlon.to_degrees(),
            lon1: def.lon + dlon.to_degrees(),
        }
    }

    #[inline]
    fn may(&self, lat: f64, lon: f64) -> bool {
        if !self.on {
            return true;
        }
        if lat < self.lat0 || lat > self.lat1 {
            return false;
        }
        // (longitudes compared on the turn nearest the origin)
        let mut x = lon;
        let mid = (self.lon0 + self.lon1) * 0.5;
        if x - mid > 180.0 {
            x -= 360.0;
        } else if mid - x > 180.0 {
            x += 360.0;
        }
        x >= self.lon0 && x <= self.lon1
    }
}

#[cfg(test)]
fn cov(i: usize) {
    use crate::exec::leaf_geo::cov;
    cov::bump(
        [
            &cov::AGG_NUMS,
            &cov::AGG_COUNT,
            &cov::AGG_DIST,
            &cov::AGG_GRID,
            &cov::AGG_SLICES,
        ][i],
        1,
    );
}
#[cfg(not(test))]
#[inline(always)]
fn cov(_: usize) {}

#[cfg(test)]
mod tests {
    use super::*;

    /// `centroid_dense` leaves exactly the state of the quantized points summed by `centroid_sums` run by run
    /// (the path before the integer sums of the encodings), from exact and from inexact starting states.
    #[test]
    fn centroid_dense_matches_quantized_sums() {
        let mut x = 0x0123_4567_89ab_cdefu64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let reference = |acc: &mut [f64], la: &[f64], lo: &[f64], docs: &RoaringBitmap| {
            let all = span(docs);
            let mut a = all.start;
            while a < all.end {
                let b = a.saturating_add(4096).min(all.end);
                let q: Vec<(f64, f64)> = docs
                    .range(a..b)
                    .map(|r| crate::geo::quantize(la[r as usize], lo[r as usize]))
                    .collect();
                centroid_sums(acc, &q);
                a = b;
            }
        };
        for case in 0..24 {
            let rows = 1 + (next() % 40_000) as usize;
            let f = |r: u64| (r % 2_000_001) as f64 / 1_000_000.0 - 1.0;
            let (la, lo): (Vec<f64>, Vec<f64>) = (0..rows)
                .map(|_| match case % 3 {
                    0 => (55.0 + 3.0 * f(next()), 7.0 + 3.0 * f(next())),
                    1 => (90.0 * f(next()), 180.0 * f(next())),
                    _ => (89.99 + 0.01 * f(next()).abs(), 179.99 + 0.01 * f(next()).abs()),
                })
                .unzip();
            let docs: RoaringBitmap = match case % 4 {
                0 => (0..rows as u32).collect(),
                1 => (0..rows as u32).filter(|_| next() % 3 != 0).collect(),
                2 => (0..rows as u32).filter(|_| next() % 50 == 0).collect(),
                _ => (rows as u32 / 3..rows as u32).collect(),
            };
            let starts: [[f64; 7]; 3] = [
                [0.0; 7],
                // an earlier segment's exact state
                [1234.5, 0.0, -987.25, 0.0, 10.0, 0.0, 10.0],
                // a state off the lattice: the compensated additions one by one
                [0.1, 1e-18, 0.3, 0.0, 3.0, 0.0, 3.0],
            ];
            for s in starts {
                let (mut one, mut two) = (s.to_vec(), s.to_vec());
                centroid_dense(&mut one, &la, &lo, &docs);
                reference(&mut two, &la, &lo, &docs);
                for i in 0..7 {
                    assert_eq!(
                        one[i].to_bits(),
                        two[i].to_bits(),
                        "case {case} slot {i}: {one:?} {two:?}"
                    );
                }
            }
        }
    }

    /// The distance from the origin's precomputed terms is the definition's distance, bit for bit.
    #[test]
    fn distance_origin_terms_matches_the_definition() {
        let mut x = 0x5851_f42d_4c95_7f2du64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            (x >> 11) as f64 / (1u64 << 53) as f64
        };
        for (origin, kind) in [
            ("55.0, 7.0", "arc"),
            ("-33.9, 151.2", "arc"),
            ("52.37, 4.8951", "plane"),
        ] {
            let v = serde_json::json!({"field": "location", "origin": origin, "unit": "km", "distance_type": kind,
                "ranges": [{"to": 100}]});
            let def = super::super::geoagg::DistDef::parse("d", &v).unwrap();
            let from = def.origin_terms();
            for _ in 0..100_000 {
                let (a, b) = crate::geo::quantize(next() * 180.0 - 90.0, next() * 360.0 - 180.0);
                assert_eq!(
                    from.distance(a, b).to_bits(),
                    def.distance(a, b).to_bits(),
                    "{origin} {a} {b}"
                );
            }
        }
    }

    /// The integer sums leave exactly the state the compensated additions one by one do.
    #[test]
    fn centroid_sums_match_compensated_additions() {
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for case in 0..40 {
            // clustered or spread points, some cases far from zero so the totals round early
            let (base, spread) = match case % 4 {
                0 => ((55.0, 7.0), 2.0),
                1 => ((-89.9, 179.9), 0.1),
                2 => ((0.0, 0.0), 90.0),
                _ => ((89.0, -179.0), 1.0),
            };
            let mut one = vec![0.0; 7];
            let mut bulk = vec![0.0; 7];
            for _ in 0..(1 + next() % 6) {
                let n = (next() % 300_000) as usize;
                let pts: Vec<(f64, f64)> = (0..n)
                    .map(|_| {
                        let f = |r: u64| (r % 2_000_001) as f64 / 1_000_000.0 - 1.0;
                        let la = (base.0 + spread * f(next())).clamp(-90.0, 90.0);
                        let lo = (base.1 + spread * f(next())).clamp(-180.0, 180.0);
                        crate::geo::quantize(la, lo)
                    })
                    .collect();
                for &(a, b) in &pts {
                    crate::aggs::compensated_add(&mut one[0..2], a);
                    crate::aggs::compensated_add(&mut one[2..4], b);
                }
                centroid_sums(&mut bulk, &pts);
                for i in 0..4 {
                    assert_eq!(
                        one[i].to_bits(),
                        bulk[i].to_bits(),
                        "case {case} slot {i}: {one:?} {bulk:?}"
                    );
                }
            }
        }
    }
}
