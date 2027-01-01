//! The value indexes of a segment as a segment part (plan task 2.2): `{base}.{tag}vx{col}` (`vix.rs`) for every
//! covered column the segment has, written at flush and at merge, read through [`Seg::vix`].
//!
//! Columns covered ([`covered`]): the columns of numeric (integer, floating point, `scaled_float`,
//! `unsigned_long`), date, `date_nanos`, boolean, keyword, ip and version fields, the bound columns of range
//! fields, in documents and in tables of nested objects alike. Left out: fields mapped with both `index: false`
//! and `doc_values: false` (nothing may search, sort or aggregate them), and geo, vector and text fields. A
//! column the segment does not have (no row has a value) gets no file. The key kind follows the column type in
//! the segment: an integer column gives `i64` keys, a double column `f64_key` keys, a keyword column dictionary
//! codes.
//!
//! Flush: integer and double keys come from the batch's values (`BuildCx::cols`, `BuildCx::extra`) exactly as
//! the column writer stored them; dictionary codes are not handed out by the column writer (it assigns the
//! rank of each value among the distinct values of the column plus the further values of multi-valued rows),
//! so they are read back from the column just written and from the multi-value structure of the batch, which
//! holds codes of the same dictionary. The columns are built in parallel on the global thread pool, each
//! through a sorter that keeps at most 32 MB in memory and spills sorted runs to temporary files beyond that.
//! Files are fsynced and renamed into place without a directory sync of their own: the shard manifest that
//! publishes the segment syncs the directory.
//!
//! Merge: per column (as many in parallel as the memory for merges allows), a k-way merge of the sources' indexes by key, with rows renumbered through the merge's `RowMap`
//! (dropped rows left out). Dictionary codes are translated per source by a remap computed here: the column
//! merge (`merge_keyword`) had one, but those of all columns together would be held until the last is written, so each source's
//! sorted dictionary is walked against the merged segment's sorted dictionary (one pass each, `u32` per source
//! dictionary entry). Since both dictionaries are sorted, the remap is monotone and every source's stream stays
//! in key order. With a monotone row map (no index sort) the rows of a key arrive in ascending order when the
//! sources are taken in order and are appended directly; with an index sort the rows of each key are gathered
//! (a vector sorted in memory, switching to a bitmap past 65 536 rows, so a key never costs more than the
//! bitmap of the merged rows) and written in order. A source without an index (a segment written before value
//! indexes) is indexed from its column into a temporary file of the merged segment first; the old segment is
//! never written.
//!
//! Open: nothing is written into a published segment. A segment opened without value indexes simply has none
//! ([`Seg::vix`] returns `None`) until it is merged; a merged segment whose files are missing (not expected) gets
//! them before publication ([`Rebuild::Merged`]).

use crate::col::Col;
use crate::error::{EsError, EsResult};
use crate::index::{Seg, Val};
use crate::mapping::FieldDef;
use crate::multival::{MultiCol, MvVals};
use crate::segparts::{BuildCx, MergeCx, PartOut, Rebuild, RebuildCx, RowMap, SegPart};
use crate::vix::{f64_key, KeyCounts, ValueIndex, VxCursor, VxKind, VxWriter};
use rdb_common::sync::{Arc, Mutex};
use rdb_format::storage::{Mapped, Storage};
use rdb_format::{ColType, SegmentReader};
use roaring::RoaringBitmap;
use serde_json::Value as J;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
#[cfg(test)]
use std::sync::atomic::Ordering;

/// The value indexes a segment has opened, by column (`None`: the segment has no index of that column).
pub type VixCache = Mutex<HashMap<u32, Option<Arc<ValueIndex>>>>;

/// Rows of one key gathered in a vector before they move to a bitmap (non-monotone merges).
const GROUP_VEC: usize = 1 << 16;

fn corrupt(what: &str, m: impl std::fmt::Display) -> EsError {
    EsError::new(500, "corrupt_index_exception", format!("value index [{what}]: {m}"))
}

/// Whether the columns of a field get a value index (see the module documentation).
pub fn covered(d: &FieldDef) -> bool {
    let off = |k: &str| d.extra.get(k) == Some(&J::Bool(false));
    if !d.index && off("doc_values") {
        return false;
    }
    d.ty.is_keyword_column() || d.ty.is_integer() || d.ty.is_float()
}

fn kind_of(t: ColType) -> VxKind {
    match t {
        ColType::I64 => VxKind::I64,
        ColType::F64 => VxKind::F64,
        ColType::Keyword => VxKind::Code,
    }
}

/// The covered columns a segment has, with their key kinds, ascending by column.
fn columns(defs: &[FieldDef], reader: &SegmentReader) -> Vec<(u32, VxKind)> {
    let mut out: Vec<(u32, VxKind)> = defs
        .iter()
        .filter(|d| covered(d))
        .filter_map(|d| reader.column_type(d.col).map(|t| (d.col, kind_of(t))))
        .collect();
    out.sort_unstable_by_key(|x| x.0);
    out.dedup_by_key(|x| x.0);
    out
}

fn ext(col: u32) -> String {
    format!("vx{col}")
}

/// Path of the value index of a column of a segment or table.
pub fn path_of(seg: &Seg, col: u32) -> String {
    format!("{}.{}", seg.base, seg.suffix(&ext(col)))
}

/// Whether `-0.0` is a key of the index. Where it is read as `0.0` (`SegmentReader::open_one_zero`), such an index is
/// not used: its rows of the one key would come in two runs. The column answers until a merge writes the index anew.
fn two_zeros(v: &ValueIndex) -> bool {
    let negative = Some(f64_key(-0.0));
    v.kind() == VxKind::F64 && v.count(negative, negative) > 0
}

/// The value index of a column of a segment (opened once, then cached in the segment).
pub(crate) fn open_vix(seg: &Seg, col: u32) -> EsResult<Option<Arc<ValueIndex>>> {
    if let Some(v) = seg.vix_cache.lock().unwrap_or_else(|e| e.into_inner()).get(&col) {
        return Ok(v.clone());
    }
    let path = path_of(seg, col);
    let v = if seg.storage().exists(&path)? {
        match ValueIndex::open(seg.storage(), &path) {
            Ok(v) => Some(Arc::new(v)).filter(|v| !(seg.reader.one_zero(col) && two_zeros(v))),
            // (the column has all that is in it: the segment is as one without the index, and a merge makes a new one)
            Err(e) if e.typ == "corrupt_index_exception" => {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn,
                    "an index of values is damaged: the column is read instead"; file = path.as_str(), error = e.reason.as_str());
                None
            }
            Err(e) => return Err(e),
        }
    } else {
        None
    };
    let mut c = seg.vix_cache.lock().unwrap_or_else(|e| e.into_inner());
    Ok(c.entry(col).or_insert(v).clone())
}

// ---------------------------------------------------------------------------------------------------------------
// Test switch

#[cfg(test)]
static DISABLED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Turns the part off for the segments whose base starts with `prefix` (an index uuid): benchmarks compare
/// loads with and without it.
#[cfg(test)]
pub(crate) fn disable_for(prefix: &str) {
    DISABLED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(prefix.to_string());
}

#[cfg(test)]
fn off(base: &str) -> bool {
    DISABLED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .any(|p| base.starts_with(p.as_str()))
}

#[cfg(not(test))]
#[inline]
fn off(_base: &str) -> bool {
    false
}

/// Nanoseconds spent in the part's flush and merge work (benchmark).
#[cfg(test)]
static PART_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[cfg(test)]
struct Timed(std::time::Instant);

#[cfg(test)]
impl Timed {
    fn new() -> Timed {
        Timed(std::time::Instant::now())
    }
}

#[cfg(test)]
impl Drop for Timed {
    fn drop(&mut self) {
        PART_NANOS.fetch_add(self.0.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Sorter with spill

/// Sorts (key, row) pairs for a writer in bounded memory: up to `memgov::Sizes::sort_entries` pairs (1M, less with little memory) in memory (and as many in
/// the radix sort's second buffer), sorted runs of 12-byte records in temporary files `{path}.r{i}.tmp` beyond
/// that, merged at the end.
pub(crate) struct Sorter<'a> {
    storage: &'a Arc<dyn Storage>,
    path: String,
    buf: Vec<(i64, u32)>,
    tmp: Vec<(i64, u32)>,
    cap: usize,
    runs: Vec<String>,
    /// the rows of `buf` were pushed in non-decreasing order (the sort then only orders keys, stably)
    rows_sorted: bool,
    last_row: u32,
}

const REC: usize = 12;
const SIGN: u64 = 1 << 63;

/// One stable counting pass of an LSD radix sort on the byte `digit` gives.
#[inline]
fn radix_pass(v: &[(i64, u32)], out: &mut [(i64, u32)], digit: impl Fn(&(i64, u32)) -> usize) {
    let mut cnt = [0usize; 256];
    for e in v {
        cnt[digit(e) & 0xff] += 1;
    }
    let mut acc = 0;
    for c in cnt.iter_mut() {
        let n = *c;
        *c = acc;
        acc += n;
    }
    for e in v {
        let d = digit(e) & 0xff;
        out[cnt[d]] = *e;
        cnt[d] += 1;
    }
}

/// Sorts by (key, row): an LSD radix sort over the bytes that differ between entries (the row bytes only when
/// rows were not pushed in order).
fn radix_sort(v: &mut Vec<(i64, u32)>, tmp: &mut Vec<(i64, u32)>, rows_sorted: bool) {
    if v.len() <= 64 {
        v.sort_unstable();
        return;
    }
    let (k0, r0) = (v[0].0 as u64, v[0].1);
    let (mut kx, mut rx) = (0u64, 0u32);
    for &(k, r) in v.iter() {
        kx |= k as u64 ^ k0;
        rx |= r ^ r0;
    }
    tmp.clear();
    tmp.resize(v.len(), (0, 0));
    if !rows_sorted {
        for sh in (0..32).step_by(8) {
            if (rx >> sh) & 0xff != 0 {
                radix_pass(v, tmp, |e| (e.1 >> sh) as usize);
                std::mem::swap(v, tmp);
            }
        }
    }
    for sh in (0..64).step_by(8) {
        if (kx >> sh) & 0xff != 0 {
            radix_pass(v, tmp, |e| ((e.0 as u64 ^ SIGN) >> sh) as usize);
            std::mem::swap(v, tmp);
        }
    }
}

impl<'a> Sorter<'a> {
    pub(crate) fn new(storage: &'a Arc<dyn Storage>, path: &str) -> Sorter<'a> {
        Sorter {
            storage,
            path: path.to_string(),
            buf: Vec::new(),
            tmp: Vec::new(),
            cap: crate::memgov::sizes().sort_entries,
            runs: Vec::new(),
            rows_sorted: true,
            last_row: 0,
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, key: i64, row: u32) -> EsResult<()> {
        if row < self.last_row {
            self.rows_sorted = false;
        }
        self.last_row = row;
        self.buf.push((key, row));
        if self.buf.len() >= self.cap {
            self.spill()?;
        }
        Ok(())
    }

    fn sort(&mut self) {
        radix_sort(&mut self.buf, &mut self.tmp, self.rows_sorted);
        self.rows_sorted = true;
        self.last_row = 0;
    }

    fn spill(&mut self) -> EsResult<()> {
        self.sort();
        let p = format!("{}.r{}.tmp", self.path, self.runs.len());
        self.runs.push(p.clone());
        // (a run is read back by the same build and deleted)
        let mut w = self.storage.create_scratch(&p)?;
        let mut bytes = Vec::with_capacity(REC << 13);
        for (k, r) in self.buf.drain(..) {
            bytes.extend_from_slice(&k.to_le_bytes());
            bytes.extend_from_slice(&r.to_le_bytes());
            if bytes.len() >= REC << 13 {
                w.write_all(&bytes)?;
                bytes.clear();
            }
        }
        w.write_all(&bytes)?;
        w.finish()?;
        Ok(())
    }

    /// Feeds every pair, sorted, to `out`.
    pub(crate) fn finish(mut self, out: &mut VxWriter) -> EsResult<()> {
        if self.runs.is_empty() {
            self.sort();
            self.tmp = Vec::new();
            for &(k, r) in &self.buf {
                out.push(k, r)?;
            }
            return Ok(());
        }
        if !self.buf.is_empty() {
            self.spill()?;
        }
        self.buf = Vec::new();
        self.tmp = Vec::new();
        let maps: Vec<Arc<dyn Mapped>> = self
            .runs
            .iter()
            .map(|p| self.storage.map(p))
            .collect::<Result<_, _>>()?;
        let rec = |m: &[u8], i: usize| -> Option<(i64, u32)> {
            let b = m.get(i * REC..i * REC + REC)?;
            let k = i64::from_le_bytes(b[..8].try_into().ok()?);
            let r = u32::from_le_bytes(b[8..].try_into().ok()?);
            Some((k, r))
        };
        let mut pos = vec![0usize; maps.len()];
        let mut heap = BinaryHeap::with_capacity(maps.len());
        for (i, m) in maps.iter().enumerate() {
            if m.bytes().len() % REC != 0 {
                return Err(corrupt(&self.runs[i], "torn sort run"));
            }
            if let Some(e) = rec(m.bytes(), 0) {
                heap.push(Reverse((e, i)));
            }
        }
        while let Some(Reverse(((k, r), i))) = heap.pop() {
            out.push(k, r)?;
            pos[i] += 1;
            if let Some(e) = rec(maps[i].bytes(), pos[i]) {
                heap.push(Reverse((e, i)));
            }
        }
        Ok(())
    }
}

impl Drop for Sorter<'_> {
    fn drop(&mut self) {
        for p in &self.runs {
            let _ = self.storage.delete(p);
        }
    }
}

// ---------------------------------------------------------------------------------------------------------------
// Pairs from a column

#[inline]
fn bit(valid: &[u64], i: usize) -> bool {
    valid.get(i / 64).is_some_and(|w| w >> (i % 64) & 1 == 1)
}

/// The further values of multi-valued rows as keys, walked along with the rows of the column (so that the
/// pairs reach the sorter in row order).
struct MvKeys<'a> {
    m: Option<&'a MultiCol>,
    vals: Option<MvVals<'a>>,
    /// integer values under `f64` keys
    widen: bool,
    /// index of the next multi-valued row
    i: usize,
    n: usize,
}

impl<'a> MvKeys<'a> {
    fn new(m: Option<&'a MultiCol>, kind: VxKind) -> EsResult<MvKeys<'a>> {
        let mut out = MvKeys {
            m,
            vals: None,
            widen: false,
            i: 0,
            n: 0,
        };
        let Some(m) = m else { return Ok(out) };
        let vals = m.vals();
        match (&vals, kind) {
            (MvVals::I(_), VxKind::I64) | (MvVals::F(_), VxKind::F64) | (MvVals::K(_), VxKind::Code) => {}
            (MvVals::I(_), VxKind::F64) => out.widen = true,
            (_, k) => {
                return Err(corrupt(
                    &format!("{k:?}"),
                    format!("multi-valued data of kind {:?} for keys {k:?}", m.kind()),
                ))
            }
        }
        out.vals = Some(vals);
        out.n = m.multi_rows();
        Ok(out)
    }

    #[inline]
    fn key(&self, j: usize) -> i64 {
        match &self.vals {
            Some(MvVals::I(p)) if self.widen => f64_key(p.get(j) as f64),
            Some(MvVals::I(p)) => p.get(j),
            Some(MvVals::F(p)) => f64_key(p.get(j)),
            Some(MvVals::K(p)) => p.get(j) as i64,
            None => 0,
        }
    }

    /// Pushes the values of the multi-valued rows up to `row` (inclusive; `u32::MAX`: all that are left).
    #[inline]
    fn drain(&mut self, row: u32, s: &mut Sorter<'_>) -> EsResult<()> {
        let Some(m) = self.m else { return Ok(()) };
        while self.i < self.n {
            let (r, range) = m.entry(self.i);
            if r > row {
                break;
            }
            for j in range {
                s.push(self.key(j), r)?;
            }
            self.i += 1;
        }
        Ok(())
    }
}

/// Every (key, row) of a column of a segment: the column's values and the further values of multi-valued rows.
fn pairs_from_col(col: &Col, mv: Option<&MultiCol>, kind: VxKind, s: &mut Sorter<'_>) -> EsResult<()> {
    let br = col.block_rows();
    let mut mk = MvKeys::new(mv, kind)?;
    let mut valid = Vec::new();
    let (mut iv, mut fv, mut cv) = (Vec::new(), Vec::new(), Vec::new());
    for b in 0..col.blocks() {
        let n = col.rows_in_block(b);
        if col.block_meta(b).null_count as usize >= n {
            continue;
        }
        let first = (b * br) as u32;
        macro_rules! rows {
            ($vals:expr, $key:expr) => {
                for (i, v) in $vals.iter().enumerate().take(n) {
                    if bit(&valid, i) {
                        let row = first + i as u32;
                        s.push($key(*v), row)?;
                        mk.drain(row, s)?;
                    }
                }
            };
        }
        match kind {
            VxKind::I64 => {
                col.decode_i64(b, &mut iv, &mut valid)?;
                rows!(iv, |v: i64| v);
            }
            VxKind::F64 => {
                col.decode_f64(b, &mut fv, &mut valid)?;
                rows!(fv, f64_key);
            }
            VxKind::Code => {
                col.decode_codes(b, &mut cv, &mut valid)?;
                rows!(cv, |v: u32| v as i64);
            }
        }
    }
    mk.drain(u32::MAX, s)
}

/// Writes the value index of a column of an existing segment (or table) from its column to `path`.
fn derive(storage: &Arc<dyn Storage>, path: &str, col: &Col, mv: Option<&MultiCol>, kind: VxKind) -> EsResult<()> {
    let mut s = Sorter::new(storage, path);
    pairs_from_col(col, mv, kind, &mut s)?;
    let mut w = VxWriter::new(storage, path, kind)?;
    s.finish(&mut w)?;
    w.finish()
}

// ---------------------------------------------------------------------------------------------------------------
// Merge

/// A walk over a sorted dictionary chunk by chunk.
struct DictWalk<'a> {
    dict: crate::col::KwDict<'a>,
    chunks: usize,
    c: usize,
    ch: Option<Arc<rdb_format::StrVec>>,
    i: usize,
    code: usize,
}

impl<'a> DictWalk<'a> {
    fn new(dict: crate::col::KwDict<'a>) -> EsResult<DictWalk<'a>> {
        let chunks = dict.chunks()?;
        let ch = if chunks > 0 { Some(dict.chunk(0)?) } else { None };
        Ok(DictWalk {
            dict,
            chunks,
            c: 0,
            ch,
            i: 0,
            code: 0,
        })
    }

    #[inline]
    fn peek(&self) -> Option<&[u8]> {
        self.ch.as_ref().map(|c| c.get(self.i))
    }

    #[inline]
    fn advance(&mut self) -> EsResult<()> {
        self.i += 1;
        self.code += 1;
        if self.ch.as_ref().is_some_and(|c| self.i >= c.len()) {
            self.c += 1;
            self.i = 0;
            self.ch = if self.c < self.chunks {
                Some(self.dict.chunk(self.c)?)
            } else {
                None
            };
        }
        Ok(())
    }
}

/// old code → merged code (`u32::MAX`: the value is not in the merged dictionary, i.e. only dropped rows had
/// it), by walking both sorted dictionaries once.
fn code_remap(src: &Col, dst: &Col) -> EsResult<Vec<u32>> {
    let mut out = vec![u32::MAX; src.dict().len() as usize];
    let mut sw = DictWalk::new(src.dict())?;
    let mut dw = DictWalk::new(dst.dict())?;
    while let (Some(sv), Some(dv)) = (sw.peek(), dw.peek()) {
        match dv.cmp(sv) {
            std::cmp::Ordering::Less => dw.advance()?,
            std::cmp::Ordering::Equal => {
                if let Some(slot) = out.get_mut(sw.code) {
                    *slot = dw.code as u32;
                }
                sw.advance()?;
                dw.advance()?;
            }
            std::cmp::Ordering::Greater => sw.advance()?,
        }
    }
    Ok(out)
}

/// One source of a merge: its key groups (peeked through `keys`, read through `cur`), its row map and code
/// remap.
struct Src<'a> {
    keys: KeyCounts<'a>,
    cur: VxCursor<'a>,
    map: &'a [u32],
    remap: Option<&'a [u32]>,
    /// the old key of the group the next `cur.next_group()` returns
    old: i64,
    what: &'a str,
}

impl Src<'_> {
    /// The merged key of the next group that has one (groups of values that only dropped rows had are
    /// skipped, after checking that they are dropped indeed).
    fn next_key(&mut self) -> EsResult<Option<i64>> {
        loop {
            let Some((old, _)) = self.keys.next() else {
                return Ok(None);
            };
            self.old = old;
            let Some(rm) = self.remap else {
                return Ok(Some(old));
            };
            let nk = usize::try_from(old)
                .ok()
                .and_then(|o| rm.get(o))
                .copied()
                .unwrap_or(u32::MAX);
            if nk != u32::MAX {
                return Ok(Some(nk as i64));
            }
            let map = self.map;
            let Some((k, rows)) = self.cur.next_group() else {
                return Err(corrupt(self.what, "cursor ended before the key counts"));
            };
            if k != old {
                return Err(corrupt(self.what, format!("cursor at key {k}, key counts at {old}")));
            }
            for r in rows {
                if map.get(r as usize).is_some_and(|n| *n != RowMap::DROPPED) {
                    return Err(corrupt(
                        self.what,
                        format!("row {r} is kept but its code {old} is not in the merged dictionary"),
                    ));
                }
            }
        }
    }
}

/// The rows of one key of a non-monotone merge.
struct Group {
    /// from so many rows on they are in the bitmap
    most: usize,
    v: Vec<u32>,
    bm: Option<RoaringBitmap>,
}

impl Group {
    #[inline]
    fn add(&mut self, r: u32) {
        match self.bm.as_mut() {
            Some(b) => {
                b.insert(r);
            }
            None => {
                self.v.push(r);
                if self.v.len() >= self.most {
                    self.bm = Some(self.v.drain(..).collect());
                }
            }
        }
    }

    fn drain_into(&mut self, key: i64, w: &mut VxWriter) -> EsResult<()> {
        if let Some(b) = self.bm.take() {
            for r in b.iter() {
                w.push(key, r)?;
            }
        } else {
            self.v.sort_unstable();
            for &r in &self.v {
                w.push(key, r)?;
            }
            self.v.clear();
        }
        Ok(())
    }
}

/// Removes temporary files when dropped.
struct Temps<'a> {
    storage: &'a Arc<dyn Storage>,
    paths: Vec<String>,
}

impl Drop for Temps<'_> {
    fn drop(&mut self) {
        for p in &self.paths {
            let _ = self.storage.delete(p);
            let _ = self.storage.delete(&format!("{p}.tmp"));
        }
    }
}

fn merge_col(cx: &MergeCx<'_>, col: u32, kind: VxKind) -> EsResult<()> {
    let path = cx.file(&ext(col));
    let map = cx.row_map();
    let mut temps = Temps {
        storage: cx.storage,
        paths: Vec::new(),
    };
    // per source: its column (None: no row of the source has a value) and its index
    let mut cols: Vec<Option<Col>> = Vec::with_capacity(cx.sources.len());
    let mut vxs: Vec<Option<Arc<ValueIndex>>> = Vec::with_capacity(cx.sources.len());
    for (i, src) in cx.sources.iter().enumerate() {
        let scol = Col::open(&src.seg, col)?;
        let live = map.source(i).iter().any(|n| *n != RowMap::DROPPED);
        let v = match &scol {
            Some(c) if live => match src.seg.vix(col)?.filter(|v| v.kind() == kind) {
                Some(v) => Some(v),
                None => {
                    // a segment from before value indexes: indexed into a temporary file of the merged segment
                    let tmp = format!("{path}.s{i}");
                    temps.paths.push(tmp.clone());
                    derive(cx.storage, &tmp, c, src.seg.multi.get(&col).map(|m| &**m), kind)?;
                    Some(Arc::new(ValueIndex::open(cx.storage, &tmp)?))
                }
            },
            _ => None,
        };
        cols.push(scol);
        vxs.push(v);
    }
    let remaps: Vec<Option<Vec<u32>>> = if kind == VxKind::Code {
        let dst = Col::from_reader(cx.reader, col, map.rows())?
            .ok_or_else(|| corrupt(&path, "the merged segment has no such column"))?;
        cols.iter()
            .zip(&vxs)
            .map(|(c, v)| match (c, v) {
                (Some(c), Some(_)) => code_remap(c, &dst).map(Some),
                _ => Ok(None),
            })
            .collect::<EsResult<_>>()?
    } else {
        vec![None; vxs.len()]
    };
    drop(cols);
    let mut srcs: Vec<Src<'_>> = Vec::new();
    let mut heap: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::new();
    for (i, v) in vxs.iter().enumerate() {
        let Some(v) = v else { continue };
        let mut s = Src {
            keys: v.keys(),
            cur: v.cursor(false),
            map: map.source(i),
            remap: remaps[i].as_deref(),
            old: 0,
            what: &path,
        };
        if let Some(k) = s.next_key()? {
            heap.push(Reverse((k, srcs.len())));
        }
        srcs.push(s);
    }
    let mono = map.monotone();
    let mut w = VxWriter::of_segment(cx.storage, &path, kind)?;
    let mut group = Group {
        most: GROUP_VEC,
        v: Vec::new(),
        bm: None,
    };
    // (key, source) in (key, source) order: a source keeps the lead while its next key is still the smallest,
    // so runs of keys from one source cost no heap operation, and otherwise one sift (`peek_mut`)
    let mut cur = heap.pop().map(|Reverse(x)| x);
    while let Some((key, si)) = cur {
        let s = &mut srcs[si];
        let (rmap, old) = (s.map, s.old);
        let Some((ok, rows)) = s.cur.next_group() else {
            return Err(corrupt(s.what, "cursor ended before the key counts"));
        };
        if ok != old {
            return Err(corrupt(s.what, format!("cursor at key {ok}, key counts at {old}")));
        }
        for r in rows {
            let n = rmap.get(r as usize).copied().unwrap_or(RowMap::DROPPED);
            if n == RowMap::DROPPED {
                continue;
            }
            if mono {
                w.push(key, n)?;
            } else {
                group.add(n);
            }
        }
        cur = match s.next_key()? {
            Some(nk) => match heap.peek_mut() {
                Some(mut top) if top.0 < (nk, si) => Some(std::mem::replace(&mut *top, Reverse((nk, si))).0),
                _ => Some((nk, si)),
            },
            None => heap.pop().map(|Reverse(x)| x),
        };
        if !mono && cur.is_none_or(|(k, _)| k != key) {
            group.drain_into(key, &mut w)?;
        }
    }
    drop(srcs);
    w.finish()?;
    drop(vxs);
    drop(temps);
    Ok(())
}

// ---------------------------------------------------------------------------------------------------------------
// The part

pub struct VixPart;

impl VixPart {
    fn build_col(&self, cx: &BuildCx<'_>, col: u32, kind: VxKind) -> EsResult<()> {
        let path = cx.file(&ext(col));
        let mut s = Sorter::new(cx.storage, &path);
        match kind {
            // as `Index::build_rows` writes the column: a value of another type stands for 0
            VxKind::I64 | VxKind::F64 => {
                let key = |v: &Val| -> i64 {
                    match (kind, v) {
                        (VxKind::I64, Val::I(x)) => *x,
                        (VxKind::F64, Val::F(x)) => f64_key(*x),
                        (VxKind::F64, _) => f64_key(0.0),
                        _ => 0,
                    }
                };
                // further values: only of the column's type (as `Index::build_rows` keeps them)
                let fits = |v: &Val| matches!((kind, v), (VxKind::I64, Val::I(_)) | (VxKind::F64, Val::F(_)));
                let extra = cx.extra.get(&col).map_or(&[][..], |e| e.as_slice());
                let mut e = 0;
                if let Some(vals) = cx.cols.get(col) {
                    for (r, v) in vals.iter().enumerate() {
                        let Some(v) = v else { continue };
                        let r = r as u32;
                        s.push(key(v), r)?;
                        while e < extra.len() && extra[e].0 <= r {
                            if fits(extra[e].1) {
                                s.push(key(extra[e].1), extra[e].0)?;
                            }
                            e += 1;
                        }
                    }
                }
                for &(r, v) in &extra[e..] {
                    if fits(v) {
                        s.push(key(v), r)?;
                    }
                }
            }
            VxKind::Code => {
                let c = Col::from_reader(cx.reader, col, cx.rows)?
                    .ok_or_else(|| corrupt(&path, "the new segment has no such column"))?;
                pairs_from_col(&c, cx.multi.get(&col).map(|m| &**m), kind, &mut s)?;
            }
        }
        let mut w = VxWriter::of_segment(cx.storage, &path, kind)?;
        s.finish(&mut w)?;
        w.finish()
    }
}

impl SegPart for VixPart {
    fn name(&self) -> &'static str {
        "vix"
    }

    fn suffixes(&self, seg: &Seg) -> EsResult<Vec<String>> {
        crate::segparts::numbered(seg, "vx", "")
    }

    fn build(&self, cx: &BuildCx<'_>) -> EsResult<PartOut> {
        if off(cx.base) {
            return Ok(PartOut::default());
        }
        #[cfg(test)]
        let _t = Timed::new();
        // the columns in parallel on the global pool (the flush holds the shard lock: bulk requests wait for
        // it); each sorter holds a bounded number of pairs and spills beyond
        use rayon::prelude::*;
        columns(cx.defs, cx.reader)
            .par_iter()
            .try_for_each(|&(col, kind)| self.build_col(cx, col, kind))?;
        Ok(PartOut::default())
    }

    fn merge(&self, cx: &MergeCx<'_>) -> EsResult<PartOut> {
        if off(cx.base) {
            return Ok(PartOut::default());
        }
        #[cfg(test)]
        let _t = Timed::new();
        // the columns in parallel; the row map is built once, before
        use rayon::prelude::*;
        cx.row_map();
        // (with little memory a few at a time: each holds a number per value of the sources' dictionaries)
        let cols = columns(cx.defs, cx.reader);
        let at_once = crate::memgov::cols_at_once(cols.len(), cx.sources.iter().map(|s| s.seg.rows as usize).sum());
        for wave in cols.chunks(at_once.max(1)) {
            crate::memgov::settle();
            wave.par_iter().try_for_each(|&(col, kind)| merge_col(cx, col, kind))?;
        }
        Ok(PartOut::default())
    }

    fn rebuild(&self, cx: &RebuildCx<'_>) -> EsResult<()> {
        // opening never writes into a published segment: old segments get value indexes when merged
        if cx.why != Rebuild::Merged || off(&cx.seg.base) {
            return Ok(());
        }
        let seg = cx.seg;
        let defs = crate::index::column_defs(&cx.index.mapping());
        for (col, kind) in columns(&defs, &seg.reader) {
            let path = path_of(seg, col);
            if seg.storage().exists(&path)? {
                continue;
            }
            if let Some(c) = Col::open(seg, col)? {
                derive(seg.storage(), &path, &c, seg.multi.get(&col).map(|m| &**m), kind)?;
                seg.vix_cache.lock().unwrap_or_else(|e| e.into_inner()).remove(&col);
            }
        }
        Ok(())
    }

    fn remove(&self, seg: &Seg, files: &crate::segparts::DirFiles<'_>) {
        // the indexes and whatever an interrupted build or merge left behind (temporary files, sort runs)
        let Some((dir, name, list)) = files.get() else {
            return;
        };
        let lead = format!("{name}.{}", seg.suffix("vx"));
        for f in list {
            let file = f.rsplit('/').next().unwrap_or(f);
            if !file.starts_with(&lead) {
                continue;
            }
            let p = if f.contains('/') {
                f.clone()
            } else {
                format!("{dir}/{f}")
            };
            let _ = seg.storage().delete(&p);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{Server, ServerConf};
    use crate::btree::BTreeSet;
    use crate::index::{Dv, Index};
    use crate::oracle::http;
    use rdb_format::storage::MemStorage;
    use serde_json::{json, Map, Value as J};

    /// The rows of a key come out in order, whether they are few or so many that they are kept in a bitmap.
    #[test]
    fn a_group_of_many_rows_is_kept_in_a_bitmap() {
        let st: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let mut w = VxWriter::new(&st, "g.vx", VxKind::I64).unwrap();
        let mut g = Group {
            most: 8,
            v: Vec::new(),
            bm: None,
        };
        for (key, n) in [(1, 7u32), (2, 8), (3, 100), (4, 1)] {
            (0..n).for_each(|i| g.add((i * 37) % 101));
            assert_eq!(g.bm.is_some(), n >= 8);
            g.drain_into(key, &mut w).unwrap();
            assert!(g.v.is_empty() && g.bm.is_none());
        }
        w.finish().unwrap();
        let vx = ValueIndex::open(&st, "g.vx").unwrap();
        let counts: Vec<_> = vx.keys().collect();
        assert_eq!(counts, [(1, 7), (2, 8), (3, 100), (4, 1)]);
        let mut all = Vec::new();
        vx.for_each(2, 2, |_, r| all.push(r));
        assert_eq!(all, [0, 10, 20, 37, 47, 57, 74, 84]);
    }

    /// An index of values that is damaged is no loss: the column has them.
    #[test]
    fn a_damaged_index_of_values_is_passed_over() {
        let st = Arc::new(MemStorage::new());
        let s = server(st.clone());
        ok(
            &s,
            "PUT",
            "/i",
            &json!({"mappings": {"properties": {"l": {"type": "long"}}}}),
        );
        for i in 0..50 {
            ok(&s, "PUT", &format!("/i/_doc/{i}"), &json!({"l": i % 10}));
        }
        ok(&s, "POST", "/i/_flush", &J::Null);
        drop(s);
        let files: Vec<String> = st.list("").unwrap().into_iter().filter(|f| f.contains(".vx")).collect();
        assert!(!files.is_empty());
        for f in files {
            let mut b = st.read_all(&f).unwrap().to_vec();
            let n = b.len();
            b[n - 16..].fill(0xff);
            st.put(&f, &b).unwrap();
        }
        let s = server(st);
        s.load_catalog().unwrap();
        let q = json!({"query": {"range": {"l": {"gte": 3, "lt": 5}}}, "sort": [{"l": "desc"}]});
        let r = ok(&s, "POST", "/i/_search", &q);
        assert_eq!(r["hits"]["total"]["value"], 10, "{r}");
        ok(&s, "POST", "/i/_forcemerge?max_num_segments=1", &J::Null);
        assert_eq!(ok(&s, "POST", "/i/_search", &q)["hits"]["total"]["value"], 10);
    }

    fn server(storage: Arc<dyn Storage>) -> Server {
        let budget = rdb_common::mem::MemoryBudget::new(1 << 30, 256 << 20, 256 << 20, 256 << 20);
        let cache = rdb_format::BlockCache::new(64 << 20, budget.clone());
        let pool = Arc::new(rayon::ThreadPoolBuilder::new().num_threads(2).build().expect("pool"));
        let conf = ServerConf {
            version: "9.5.7".into(),
            cluster_name: "t".into(),
            node_name: "n".into(),
        };
        Server::new(conf, storage, cache, pool, budget)
    }

    fn ok(s: &Server, method: &str, path: &str, body: &J) -> J {
        let raw = if body.is_null() {
            String::new()
        } else {
            body.to_string()
        };
        let (st, r) = http(s, method, path, raw.as_bytes());
        assert!(st == 200 || st == 201, "{method} {path} {body}: {st} {r}");
        r
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
        fn pct(&mut self, p: u64) -> bool {
            self.below(100) < p
        }
    }

    fn mapping() -> J {
        json!({"properties": {
            "l": {"type": "long"}, "i": {"type": "integer"}, "sh": {"type": "short"}, "by": {"type": "byte"},
            "d": {"type": "double"}, "f": {"type": "float"}, "hf": {"type": "half_float"},
            "sf": {"type": "scaled_float", "scaling_factor": 100},
            "ul": {"type": "unsigned_long"}, "dt": {"type": "date"}, "dn": {"type": "date_nanos"},
            "b": {"type": "boolean"}, "k": {"type": "keyword"}, "ip": {"type": "ip"}, "v": {"type": "version"},
            "ir": {"type": "integer_range"}, "dr": {"type": "double_range"}, "ipr": {"type": "ip_range"},
            "dtr": {"type": "date_range"},
            "noidx": {"type": "long", "index": false},
            "none": {"type": "long", "index": false, "doc_values": false},
            "g": {"type": "geo_point"},
            "t": {"type": "text"},
            "ne": {"type": "nested", "properties": {"x": {"type": "keyword"}, "y": {"type": "long"},
                "z": {"type": "double"}}}
        }})
    }

    /// A random document: every field absent, null, one value or an array (with repeats) at random.
    fn doc(r: &mut Rng, i: u64) -> J {
        fn put(m: &mut Map<String, J>, r: &mut Rng, k: &str, f: &mut dyn FnMut(&mut Rng) -> J) {
            match r.below(10) {
                0 => {}
                1 => {
                    m.insert(k.into(), J::Null);
                }
                2 | 3 => {
                    let n = 1 + r.below(4);
                    let mut v: Vec<J> = (0..n).map(|_| f(r)).collect();
                    if r.pct(30) {
                        v.push(v[0].clone());
                    }
                    m.insert(k.into(), J::Array(v));
                }
                _ => {
                    let v = f(r);
                    m.insert(k.into(), v);
                }
            }
        }
        let mut m = Map::new();
        put(&mut m, r, "l", &mut |r| json!((r.next() as i64) >> r.below(64)));
        put(&mut m, r, "i", &mut |r| json!(r.below(50) as i64 - 25));
        put(&mut m, r, "sh", &mut |r| json!(r.below(1000) as i64 - 500));
        put(&mut m, r, "by", &mut |r| json!(r.below(5) as i64));
        put(&mut m, r, "d", &mut |r| match r.below(8) {
            0 => json!(-0.0),
            1 => json!(0.0),
            _ => json!((r.below(2000) as f64 - 1000.0) / 7.0),
        });
        put(&mut m, r, "f", &mut |r| json!(r.below(100) as f64 / 4.0));
        put(&mut m, r, "hf", &mut |r| json!(r.below(100) as f64 / 8.0));
        put(&mut m, r, "sf", &mut |r| json!(r.below(10000) as f64 / 1000.0));
        put(&mut m, r, "ul", &mut |r| json!(r.next() >> 2));
        put(&mut m, r, "dt", &mut |r| {
            json!(1_600_000_000_000i64 + r.below(1 << 30) as i64)
        });
        put(&mut m, r, "dn", &mut |r| {
            json!(format!(
                "2021-0{}-1{}T00:00:00.{:09}Z",
                1 + r.below(9),
                r.below(10),
                r.below(1_000_000_000)
            ))
        });
        put(&mut m, r, "b", &mut |r| json!(r.pct(50)));
        put(&mut m, r, "k", &mut |r| json!(format!("k{}", r.below(40))));
        put(&mut m, r, "ip", &mut |r| {
            if r.pct(20) {
                json!(format!("2001:db8::{:x}", r.below(100)))
            } else {
                json!(format!("10.0.{}.{}", r.below(4), r.below(20)))
            }
        });
        put(&mut m, r, "v", &mut |r| {
            json!(format!("{}.{}.{}", r.below(3), r.below(12), r.below(5)))
        });
        put(&mut m, r, "ir", &mut |r| {
            let a = r.below(100) as i64;
            json!({"gte": a, "lte": a + r.below(50) as i64})
        });
        put(&mut m, r, "dr", &mut |r| {
            let a = r.below(100) as f64 / 3.0;
            json!({"gte": a, "lt": a + 1.5})
        });
        put(&mut m, r, "ipr", &mut |r| json!(format!("10.{}.0.0/16", r.below(8))));
        put(&mut m, r, "dtr", &mut |r| {
            let a = 1_600_000_000_000i64 + r.below(1 << 20) as i64;
            json!({"gte": a, "lte": a + 1000})
        });
        put(&mut m, r, "noidx", &mut |r| json!(r.below(10)));
        put(&mut m, r, "none", &mut |r| json!(r.below(10)));
        put(
            &mut m,
            r,
            "g",
            &mut |r| json!({"lat": r.below(80) as f64, "lon": r.below(170) as f64}),
        );
        m.insert("t".into(), json!(format!("doc {i}")));
        if !r.pct(30) {
            let n = r.below(4);
            let objs: Vec<J> = (0..n)
                .map(|_| {
                    let mut o = Map::new();
                    put(&mut o, r, "x", &mut |r| json!(format!("x{}", r.below(15))));
                    put(&mut o, r, "y", &mut |r| json!(r.below(30) as i64));
                    put(&mut o, r, "z", &mut |r| json!(r.below(30) as f64 / 2.0));
                    J::Object(o)
                })
                .collect();
            m.insert("ne".into(), J::Array(objs));
        }
        J::Object(m)
    }

    /// All (key, row) pairs of a column of a segment from its column and multi-value structure, sorted and
    /// distinct (the model).
    fn model(seg: &Seg, col: u32, kind: VxKind) -> Vec<(i64, u32)> {
        let dv = seg.dv(col).expect("dv");
        let mut out = Vec::new();
        for r in 0..seg.rows {
            let k = match (&*dv, kind) {
                (Dv::I { .. }, VxKind::I64) => dv.i64(r as usize),
                (Dv::F { .. } | Dv::I { .. }, VxKind::F64) => dv.f64(r as usize).map(f64_key),
                (Dv::K { .. }, VxKind::Code) => dv.code(r as usize).map(|c| c as i64),
                (Dv::Missing, _) => None,
                (d, k) => panic!("column {col}: {k:?} keys for {}", matches!(d, Dv::I { .. })),
            };
            if let Some(k) = k {
                out.push((k, r));
            }
        }
        if let Some(m) = seg.multi.get(&col) {
            for (row, rg) in m.iter() {
                match m.vals() {
                    MvVals::I(p) => out.extend(
                        p.slice(rg)
                            .map(|x| (if kind == VxKind::F64 { f64_key(x as f64) } else { x }, row)),
                    ),
                    MvVals::F(p) => out.extend(p.slice(rg).map(|x| (f64_key(x), row))),
                    MvVals::K(p) => out.extend(p.slice(rg).map(|x| (x as i64, row))),
                }
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    fn all_entries(v: &ValueIndex) -> Vec<(i64, u32)> {
        let mut out = Vec::new();
        let mut c = v.cursor(false);
        while let Some((k, rows)) = c.next_group() {
            out.extend(rows.map(|r| (k, r)));
        }
        out
    }

    /// Checks every value index of a segment and its tables against the model; returns the number of indexes
    /// checked.
    fn check_seg(index: &Index, seg: &Seg, label: &str) -> usize {
        let defs = crate::index::column_defs(&index.mapping());
        let mut n = 0;
        for s in std::iter::once(seg).chain(seg.nested.iter().map(|t| &*t.seg)) {
            let mut listed: BTreeSet<String> = BTreeSet::new();
            let mut seen = BTreeSet::new();
            for d in &defs {
                if !seen.insert(d.col) {
                    continue;
                }
                let ct = s.reader.column_type(d.col);
                let v = s.vix(d.col).expect("vix");
                let want = covered(d) && ct.is_some();
                assert_eq!(v.is_some(), want, "{label}: {} (col {}) in {}", d.path, d.col, s.base);
                let Some(v) = v else { continue };
                let kind = kind_of(ct.expect("type"));
                assert_eq!(v.kind(), kind, "{label}: {}", d.path);
                let m = model(s, d.col, kind);
                let got = all_entries(&v);
                assert_eq!(got, m, "{label}: {} (col {}) in {}", d.path, d.col, s.base);
                let mut per_row: HashMap<u32, usize> = HashMap::new();
                for (_, r) in &m {
                    *per_row.entry(*r).or_default() += 1;
                }
                assert_eq!(v.entries(), m.len() as u64, "{label}: {}", d.path);
                assert_eq!(v.row_count(), per_row.len() as u64, "{label}: {}", d.path);
                assert_eq!(v.multi(), per_row.values().any(|c| *c > 1), "{label}: {}", d.path);
                assert_eq!(v.min(), m.first().map(|x| x.0));
                assert_eq!(v.max(), m.last().map(|x| x.0));
                listed.insert(s.suffix(&ext(d.col)));
                n += 1;
            }
            // exactly the indexes of the covered columns are listed with the segment
            let suffixes: BTreeSet<String> = VixPart.suffixes(s).unwrap().into_iter().collect();
            assert_eq!(suffixes, listed, "{label}: {}", s.base);
        }
        n
    }

    fn index_of(s: &Server, name: &str) -> Arc<Index> {
        s.cat().write_index(name).expect("index").expect("index")
    }

    fn fill(s: &Server, name: &str, sorted: bool, seed: u64) {
        let mut settings = json!({"number_of_shards": 1});
        if sorted {
            settings["index.sort.field"] = json!(["i", "k"]);
            settings["index.sort.order"] = json!(["desc", "asc"]);
        }
        ok(
            s,
            "PUT",
            &format!("/{name}"),
            &json!({"settings": settings, "mappings": mapping()}),
        );
        let mut r = Rng(seed);
        for i in 0..300u64 {
            ok(s, "PUT", &format!("/{name}/_doc/{i}"), &doc(&mut r, i));
            if i % 100 == 99 {
                ok(s, "POST", &format!("/{name}/_refresh"), &J::Null);
            }
        }
        // deletes and updates (the old rows become deletes)
        for i in (0..300u64).step_by(7) {
            ok(s, "DELETE", &format!("/{name}/_doc/{i}"), &J::Null);
        }
        for i in (3..300u64).step_by(11) {
            ok(s, "PUT", &format!("/{name}/_doc/{i}"), &doc(&mut r, i));
        }
        ok(s, "POST", &format!("/{name}/_refresh"), &J::Null);
    }

    /// After flush and after a force-merge, for every segment, table and covered column the value index holds
    /// exactly the (key, row) pairs of the column and its further values; uncovered columns have none; under
    /// an index sort too.
    #[test]
    fn value_indexes_match_columns_after_flush_and_merge() {
        let storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let s = server(storage.clone());
        for (name, sorted) in [("vu", false), ("vs", true)] {
            fill(&s, name, sorted, 0x9e37_79b9_7f4a_7c15 ^ sorted as u64);
            let index = index_of(&s, name);
            let segs = index.shard_segments(0);
            assert_eq!(segs.len(), 4, "{name}");
            let mut n = 0;
            for (seg, _) in &segs {
                assert!(!seg.nested.is_empty());
                n += check_seg(&index, seg, &format!("{name} flushed"));
            }
            assert!(n > 4 * 20, "{n}");
            drop(segs);
            ok(&s, "POST", &format!("/{name}/_forcemerge?max_num_segments=1"), &J::Null);
            let segs = index.shard_segments(0);
            assert_eq!(segs.len(), 1);
            let seg = segs[0].0.clone();
            drop(segs);
            assert!(seg.multi.len() > 5, "multi-valued columns: {}", seg.multi.len());
            let n = check_seg(&index, &seg, &format!("{name} merged"));
            assert!(n > 20, "{n}");
            // the uncovered fields
            let m = index.mapping();
            for f in ["none", "g", "t"] {
                let col = m.get(f).expect("field").col;
                assert!(seg.vix(col).expect("vix").is_none(), "{f}");
            }
            drop(m);
            // the files in storage are exactly the listed ones
            let dir = format!("{}/0", index.uuid);
            let name_of = seg.base.rsplit_once('/').expect("base").1.to_string();
            let want: BTreeSet<String> = seg
                .file_suffixes()
                .unwrap()
                .iter()
                .map(|x| format!("{name_of}.{x}"))
                .collect();
            let have: BTreeSet<String> = storage
                .list(&dir)
                .expect("list")
                .iter()
                .filter_map(|f| f.rsplit('/').next())
                .filter(|f| f.starts_with("seg-"))
                .map(str::to_string)
                .collect();
            assert_eq!(have, want, "{name}");
            assert!(want.iter().any(|f| f.contains(".vx")) && want.iter().any(|f| f.contains(".n0vx")));
        }
    }

    /// A segment without value indexes (written before them) opens without getting any, and merges with a
    /// segment that has them into a correct merged index; nothing is left of the temporary files.
    #[test]
    fn merge_with_a_segment_lacking_value_indexes() {
        for sorted in [false, true] {
            let storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
            let s = server(storage.clone());
            fill(&s, "old", sorted, 0x1234_5678 + sorted as u64);
            let index = index_of(&s, "old");
            let segs = index.shard_segments(0);
            assert_eq!(segs.len(), 4);
            // the first two segments lose their value indexes (tables included)
            let mut removed = Vec::new();
            for (seg, _) in segs.iter().take(2) {
                for t in std::iter::once(&**seg).chain(seg.nested.iter().map(|t| &*t.seg)) {
                    for sfx in VixPart.suffixes(t).unwrap() {
                        let p = format!("{}.{sfx}", t.base);
                        storage.delete(&p).expect("delete");
                        removed.push(p);
                    }
                }
            }
            assert!(removed.len() > 20, "{removed:?}");
            let bases: Vec<String> = segs.iter().map(|(s, _)| s.base.clone()).collect();
            drop(segs);
            drop(index);
            // restart: the segments are opened from storage
            s.save_catalog().expect("save");
            let s2 = server(storage.clone());
            s2.load_catalog().expect("load");
            // (the first server's handles go: the merged-away files are deleted with the last handle)
            drop(s);
            let index = index_of(&s2, "old");
            let segs = index.shard_segments(0);
            for (seg, _) in segs.iter() {
                let old = bases[..2].contains(&seg.base);
                for t in std::iter::once(&**seg).chain(seg.nested.iter().map(|t| &*t.seg)) {
                    assert_eq!(VixPart.suffixes(t).unwrap().is_empty(), old, "{}", t.base);
                    for c in t.reader.column_ids() {
                        assert!(!old || t.vix(c).expect("vix").is_none(), "{} {c}", t.base);
                    }
                }
                if !old {
                    check_seg(&index, seg, "reopened");
                }
            }
            // opening wrote nothing
            for p in &removed {
                assert!(!storage.exists(p).expect("exists"), "{p}");
            }
            drop(segs);
            ok(&s2, "POST", "/old/_forcemerge?max_num_segments=1", &J::Null);
            let segs = index.shard_segments(0);
            assert_eq!(segs.len(), 1);
            let seg = segs[0].0.clone();
            drop(segs);
            assert!(check_seg(&index, &seg, "merged from old") > 20);
            let dir = format!("{}/0", index.uuid);
            let name_of = seg.base.rsplit_once('/').expect("base").1.to_string();
            let want: BTreeSet<String> = seg
                .file_suffixes()
                .unwrap()
                .iter()
                .map(|x| format!("{name_of}.{x}"))
                .collect();
            let have: BTreeSet<String> = storage
                .list(&dir)
                .expect("list")
                .iter()
                .filter_map(|f| f.rsplit('/').next())
                .filter(|f| f.starts_with("seg-"))
                .map(str::to_string)
                .collect();
            assert_eq!(have, want);
            drop(seg);
            drop(index);
            drop(s2);
        }
    }

    /// The sorter gives the same sorted stream in memory and with spilled runs, and removes its runs.
    #[test]
    fn sorter_spills_and_merges_runs() {
        let storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let mut r = Rng(77);
        let pairs: Vec<(i64, u32)> = (0..5000)
            .map(|_| ((r.below(300) as i64) - 150, r.below(2000) as u32))
            .collect();
        let mut want = pairs.clone();
        want.sort_unstable();
        want.dedup();
        for cap in [1usize, 7, 100, 1 << 20] {
            let path = format!("d/vx{cap}");
            let mut s = Sorter::new(&storage, &path);
            s.cap = cap;
            for &(k, row) in &pairs {
                s.push(k, row).expect("push");
            }
            let spilled = s.runs.len();
            assert_eq!(spilled > 0, cap < pairs.len(), "{cap}");
            let mut w = VxWriter::new(&storage, &path, VxKind::I64).expect("writer");
            s.finish(&mut w).expect("finish");
            w.finish().expect("finish");
            let v = ValueIndex::open(&storage, &path).expect("open");
            assert_eq!(all_entries(&v), want, "{cap}");
            let files = storage.list("d").expect("list");
            assert_eq!(
                files.iter().filter(|f| f.contains(&format!("vx{cap}"))).count(),
                1,
                "{files:?}"
            );
        }
    }

    /// Flush and merge of `RYNTAR_VX_BENCH_DOCS` (default 2 000 000) documents with 8 indexed columns, with and
    /// without the value index part: load and merge times, the part's own time, bytes per value.
    /// `cargo test --release -p rdb-server bench_value_index -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench_value_index() {
        let n: u64 = std::env::var("RYNTAR_VX_BENCH_DOCS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(2_000_000);
        let per_seg = n.div_ceil(8);
        for with in [false, true, false, true] {
            let storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
            let s = server(storage.clone());
            ok(
                &s,
                "PUT",
                "/bench",
                &json!({"settings": {"number_of_shards": 1, "refresh_interval": "-1"}, "mappings": {"properties": {
                    "@timestamp": {"type": "date"}, "status": {"type": "integer"}, "size": {"type": "long"},
                    "lat": {"type": "double"}, "host": {"type": "keyword"}, "url": {"type": "keyword"},
                    "clientip": {"type": "ip"}, "ok": {"type": "boolean"}
                }}}),
            );
            let index = index_of(&s, "bench");
            if !with {
                disable_for(&index.uuid);
            }
            let mut r = Rng(0xdead_beef);
            let statuses = [200, 200, 200, 200, 200, 200, 304, 404, 500, 302];
            let t0 = std::time::Instant::now();
            PART_NANOS.store(0, Ordering::Relaxed);
            let mut body = String::new();
            for i in 0..n {
                body.push_str("{\"index\":{}}\n");
                let st = statuses[r.below(10) as usize];
                body.push_str(&format!(
                    "{{\"@timestamp\":{},\"status\":{st},\"size\":{},\"lat\":{},\"host\":\"h{}\",\"url\":\"/p/{}\",\"clientip\":\"10.{}.{}.{}\",\"ok\":{}}}\n",
                    893_964_617_000i64 + i as i64 * 40 + r.below(40) as i64,
                    r.below(100_000),
                    r.below(1_000_000) as f64 / 1000.0,
                    r.below(1000),
                    r.below(200_000),
                    r.below(4),
                    r.below(256),
                    r.below(100),
                    st < 400,
                ));
                if i % 10_000 == 9_999 || i + 1 == n {
                    let (st, resp) = http(&s, "POST", "/bench/_bulk", body.as_bytes());
                    assert_eq!(st, 200, "{resp}");
                    assert_eq!(resp["errors"], J::Bool(false));
                    body.clear();
                }
                if i % per_seg == per_seg - 1 || i + 1 == n {
                    ok(&s, "POST", "/bench/_refresh", &J::Null);
                }
            }
            let load = t0.elapsed();
            let part_load = PART_NANOS.swap(0, Ordering::Relaxed);
            let segs = index.shard_segments(0).len();
            let t1 = std::time::Instant::now();
            ok(&s, "POST", "/bench/_forcemerge?max_num_segments=1", &J::Null);
            let merge = t1.elapsed();
            let part_merge = PART_NANOS.swap(0, Ordering::Relaxed);
            let dir = format!("{}/0", index.uuid);
            let (mut vx, mut all) = (0u64, 0u64);
            for f in storage.list(&dir).expect("list") {
                let p = if f.contains('/') {
                    f.clone()
                } else {
                    format!("{dir}/{f}")
                };
                let sz = storage.size(&p).unwrap_or(0);
                all += sz;
                if f.contains(".vx") {
                    vx += sz;
                }
            }
            let seg = index.shard_segments(0)[0].0.clone();
            let entries: u64 = seg
                .reader
                .column_ids()
                .filter_map(|c| seg.vix(c).ok().flatten())
                .map(|v| v.entries())
                .sum();
            eprintln!(
                "value index {}: {n} docs, {segs} segments: load {:.2} s (part {:.2} s), force-merge {:.2} s \
                 (part {:.2} s); store {:.1} MB, value indexes {:.1} MB, {entries} entries, {:.2} B/value",
                if with { "on " } else { "off" },
                load.as_secs_f64(),
                part_load as f64 / 1e9,
                merge.as_secs_f64(),
                part_merge as f64 / 1e9,
                all as f64 / 1e6,
                vx as f64 / 1e6,
                if entries > 0 { vx as f64 / entries as f64 } else { 0.0 },
            );
            drop(seg);
            drop(index);
            drop(s);
        }
    }
}
