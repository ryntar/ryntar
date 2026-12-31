//! Totals of the points of a `geo_point` column by block, for centroids.
//!
//! The coordinates Elasticsearch adds up are whole multiples of 2⁻³⁰ degrees (`45 · enc_lat`, `90 · enc_lon`), and the
//! state its compensated sums end in is that of the exact total, whatever the order (`aggs::geoblock::exact_total`).
//! A segment does not change, so the totals of the encodings of every block are gathered once, 24 bytes a block, and
//! kept in the structure cache: a selection that has all rows of a block takes its total, one that lacks a few rows
//! takes them off again, and only other blocks are read.
use crate::col::Col;
use crate::error::EsResult;
use crate::geo::{enc_lat, enc_lon};
use crate::index::{Seg, STRUCTS};
use crate::vix::ValueIndex;
use rayon::prelude::*;
use roaring::RoaringBitmap;

/// The totals of the encodings of some points, and their number.
#[derive(Default, Clone, Copy, Debug, PartialEq)]
pub struct Total {
    pub lat: i64,
    pub lon: i64,
    pub n: u64,
}

impl Total {
    #[inline]
    pub fn point(&mut self, lat: f64, lon: f64) {
        self.lat += enc_lat(lat);
        self.lon += enc_lon(lon);
        self.n += 1;
    }

    /// (A segment has at most 2³² rows and an encoding 32 bits: a total stays within 63 bits.)
    pub fn add(&mut self, o: Total) {
        self.lat += o.lat;
        self.lon += o.lon;
        self.n += o.n;
    }

    pub fn sub(&mut self, o: Total) {
        self.lat -= o.lat;
        self.lon -= o.lon;
        self.n -= o.n;
    }

    /// `n` entries of the geo index with this key.
    #[inline]
    fn key(&mut self, k: i64, n: u64) {
        let (lat, lon) = crate::gix::point(k);
        self.lat += lat as i64 * n as i64;
        self.lon += lon as i64 * n as i64;
        self.n += n;
    }
}

/// Blocks of one parallel task.
const TASK: usize = 16;
/// A selection of at least one row in so many has the totals built when they are not there yet.
const BUILD: u64 = 16;
/// Rows of a block per row read singly instead of decoding the block.
const SPARSE: u64 = 16;

/// The first points of the rows `docs` of a segment (further values of a row are not counted). `None`: the totals
/// are not at hand and the selection is too small to build them for.
pub fn total(seg: &Seg, col: u32, docs: &RoaringBitmap) -> EsResult<Option<Total>> {
    let (Some(lat), Some(lon)) = (Col::open(seg, col)?, Col::open(seg, col + 1)?) else {
        return Ok(None);
    };
    if lat.block_rows() != lon.block_rows() || lat.blocks() != lon.blocks() {
        return Ok(None);
    }
    let key = (seg.reader.file_id(), 21, col);
    let blocks = match STRUCTS.get::<Vec<Total>>(key) {
        Some(t) => t,
        None if docs.len() * BUILD < seg.rows as u64 => return Ok(None),
        // (built before the cache is asked to keep them: it holds a lock meanwhile, and waiting for other threads
        // under a lock can wait for ever)
        None => {
            let all = by_blocks(lat.blocks(), |b| read(&lat, &lon, b, None))?;
            STRUCTS.get_or_build(key, || {
                let bytes = all.len() * std::mem::size_of::<Total>() + 64;
                Ok((all, bytes))
            })?
        }
    };
    let sum = |parts: &[Total]| {
        let mut t = Total::default();
        parts.iter().for_each(|p| t.add(*p));
        t
    };
    if docs.len() == seg.rows as u64 {
        return Ok(Some(sum(&blocks)));
    }
    let br = lat.block_rows() as u32;
    let parts = by_blocks(blocks.len(), |b| {
        let first = b as u32 * br;
        let rows = lat.rows_in_block(b) as u32;
        let have = docs.range_cardinality(first..first + rows);
        let lack = rows as u64 - have;
        if have == 0 {
            return Ok(Total::default());
        }
        if lack == 0 {
            return Ok(blocks[b]);
        }
        if lack * SPARSE >= rows as u64 {
            return read(&lat, &lon, b, Some(docs));
        }
        let mut gone = RoaringBitmap::new();
        gone.insert_range(first..first + rows);
        gone -= docs;
        let off = read(&lat, &lon, b, Some(&gone))?;
        let mut left = blocks[b];
        left.sub(off);
        Ok(left)
    })?;
    Ok(Some(sum(&parts)))
}

/// The totals of the entries of a segment's geo index (`gix.rs`) with a key in one of the ranges `ivs`, `entries` of
/// them. Points near each other are neighbours in the index, so nearly all of a region's points are in whole blocks,
/// whose running totals are kept as those of the column blocks are; for a small region the keys are read.
pub fn of_ranges(seg: &Seg, col: u32, vx: &ValueIndex, ivs: &[(i64, i64)], entries: u64) -> EsResult<Total> {
    let key = (seg.reader.file_id(), 22, col);
    let mut sums = STRUCTS.get::<Vec<Total>>(key);
    if sums.is_none() && entries * BUILD >= vx.count(None, None) {
        let mut all = by_blocks(vx.blocks(), |b| {
            let mut t = Total::default();
            vx.block_keys(b, |k, n| t.key(k, n));
            Ok(t)
        })?;
        // (entry i: the total of the blocks before block i)
        let mut run = Total::default();
        for t in all.iter_mut() {
            let own = std::mem::replace(t, run);
            run.add(own);
        }
        all.push(run);
        let bytes = all.len() * std::mem::size_of::<Total>() + 64;
        sums = Some(STRUCTS.get_or_build(key, || Ok((all, bytes)))?);
    }
    let (mut whole, mut single) = (Total::default(), Total::default());
    for &(lo, hi) in ivs {
        vx.split_range(
            lo,
            hi,
            |blocks| match &sums {
                Some(s) => {
                    whole.add(s[blocks.end]);
                    whole.sub(s[blocks.start]);
                }
                None => blocks.for_each(|b| vx.block_keys(b, |k, n| whole.key(k, n))),
            },
            |k, n| single.key(k, n),
        );
    }
    whole.add(single);
    Ok(whole)
}

/// `f` of every block, in parallel.
fn by_blocks(blocks: usize, f: impl Fn(usize) -> EsResult<Total> + Sync) -> EsResult<Vec<Total>> {
    // (the threads know the time and the client of the request)
    let mode = crate::exec::Mode::current();
    let f = |b: usize| mode.run(|| f(b).inspect(|_| crate::util::in_time()));
    let parts: Vec<Vec<Total>> = (0..blocks.div_ceil(TASK))
        .into_par_iter()
        .map(|t| (t * TASK..((t + 1) * TASK).min(blocks)).map(&f).collect())
        .collect::<EsResult<_>>()?;
    Ok(parts.concat())
}

/// The total of the rows of block `b` (of those in `docs`).
fn read(lat: &Col, lon: &Col, b: usize, docs: Option<&RoaringBitmap>) -> EsResult<Total> {
    let mut t = Total::default();
    let first = b as u32 * lat.block_rows() as u32;
    let rows = lat.rows_in_block(b) as u32;
    if let Some(docs) = docs {
        let range = first..first + rows;
        if docs.range_cardinality(range.clone()) * SPARSE < rows as u64 {
            let (mut ca, mut co) = (lat.cursor(), lon.cursor());
            for r in docs.range(range) {
                if let (Some(a), Some(o)) = (ca.f64(r)?, co.f64(r)?) {
                    t.point(a, o);
                }
            }
            return Ok(t);
        }
    }
    if lat.block_meta(b).null_count >= rows {
        return Ok(t);
    }
    let (mut la, mut lo, mut va, mut vo) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
    lat.decode_f64(b, &mut la, &mut va)?;
    lon.decode_f64(b, &mut lo, &mut vo)?;
    let bit = |v: &[u64], i: usize| v.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 1);
    let mut one = |i: usize| {
        if bit(&va, i) && bit(&vo, i) {
            t.point(la[i], lo[i]);
        }
    };
    match docs {
        None => (0..rows as usize).for_each(&mut one),
        Some(d) => d.range(first..first + rows).for_each(|r| one((r - first) as usize)),
    }
    Ok(t)
}
