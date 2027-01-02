//! Immutable columnar segment.
//!
//! ```text
//! [magic 8] [data: column blocks, dictionary chunks, inverted indexes, bloom]
//! [column metadata: one blob per column]
//! [catalog: 24-byte entries, sorted by col_id]
//! [footer 48 bytes: version, block_rows, num_rows, num_cols, crc and catalog offset, magic]
//! ```
//! Opening a segment = one read of the file tail (footer + catalog). Column access: binary search
//! (or a direct hit for dense ids) over the catalog of fixed-size entries + one read of its metadata
//! blob; the other 2000 columns are not parsed. A completely empty column is not written to the file at all.
use crate::cache::{BlockCache, CacheKey};
use crate::storage::{Storage, StorageWrite};
use crate::strvec::StrVec;
use rdb_codec::compress::{self, Compression};
use rdb_codec::{encode_block_f64, encode_block_i64, Bitmap, BlockStats, EncodedBlock, Kind, Rd};
use rdb_common::hash::hash_bytes;
use rdb_common::metrics::METRICS;
use rdb_common::sync::Arc;
use rdb_common::{Error, Result};
use roaring::RoaringBitmap;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::time::Instant;

pub const MAGIC_HEAD: &[u8; 8] = b"CDBSEG\x00\x01";
pub const MAGIC_FOOT: &[u8; 8] = b"CDBSEGFT";
pub const FORMAT_VERSION: u32 = 2;
/// The mark of a double column (in its directory entry, after the type) whose `-0.0` is a value apart from `0.0`.
/// Before 1.4.0 it was not written: there `-0` was read as `-0.0`, and the two zeros were one value to every query.
/// Older versions read a file with the mark as before: they do not look at the byte.
const ZEROS_KEPT: u8 = 1;
const FOOTER_LEN: usize = 48;
const DIR_ENTRY: usize = 24;
const BLOCK_ENTRY: usize = 53;
const DICT_CHUNK: usize = 1024;
/// Smallest entry of the dictionary chunk index: offset (8), length (4), crc (4), first-key length (4).
const DICT_INDEX_ENTRY: u64 = 20;
const KW_HEADER: usize = 52;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum ColType {
    F64 = 0,
    I64 = 1,
    Keyword = 2,
}
impl ColType {
    fn from_u8(v: u8) -> Result<Self> {
        Ok(match v {
            0 => ColType::F64,
            1 => ColType::I64,
            2 => ColType::Keyword,
            t => return Err(Error::corrupt(format!("unknown column type {t}"))),
        })
    }
    pub fn kind(self) -> Kind {
        if self == ColType::F64 {
            Kind::F64
        } else {
            Kind::I64
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct WriteOpts {
    pub block_rows: u32,
    pub compression: Compression,
}
impl Default for WriteOpts {
    fn default() -> Self {
        WriteOpts {
            block_rows: 8192,
            compression: Compression::Lz4,
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct KeywordOpts {
    /// Inverted index: `None` — automatic (cardinality ≤ max(1024, rows/16)).
    pub inverted: Option<bool>,
    pub bloom: bool,
}

fn crc(b: &[u8]) -> u32 {
    crc32fast::hash(b)
}

// ============================================================ write

struct ColEntry {
    id: u32,
    ty: ColType,
    meta: Vec<u8>,
}

/// A column encoded by `SegmentWriter::prepare_*`, not yet in a file.
pub struct PreparedCol {
    rows: usize,
    body: Prepared,
}

enum Prepared {
    /// every value null: nothing is written
    Empty,
    Num(ColType, Vec<(Vec<u8>, BlockStats)>),
    Keyword(Box<PreparedKw>),
}

struct PreparedKw {
    card: usize,
    /// stored dictionary chunks with their first keys
    dict: Vec<(Vec<u8>, Vec<u8>)>,
    inverted: Option<Vec<u8>>,
    bloom: Option<Vec<u8>>,
    blocks: Vec<(Vec<u8>, BlockStats)>,
}

pub struct SegmentWriter {
    w: Box<dyn StorageWrite>,
    pos: u64,
    opts: WriteOpts,
    cols: Vec<ColEntry>,
    rows: Option<usize>,
    hasher: crc32fast::Hasher,
}

#[derive(Clone, Debug, Default)]
pub struct SegmentSummary {
    pub rows: u64,
    pub bytes: u64,
    pub columns: u32,
    /// CRC32 of the whole file — checked during replication.
    pub crc32: u32,
}

impl SegmentWriter {
    pub fn create(storage: &dyn Storage, path: &str, opts: WriteOpts) -> Result<Self> {
        if !(16..=1 << 20).contains(&opts.block_rows) {
            return Err(Error::invalid(format!("block_rows {} out of range", opts.block_rows)));
        }
        let mut w = storage.create(path)?;
        w.write_all(MAGIC_HEAD)?;
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(MAGIC_HEAD);
        Ok(SegmentWriter {
            w,
            pos: 8,
            opts,
            cols: Vec::new(),
            rows: None,
            hasher,
        })
    }

    /// How many bytes have been written so far.
    pub fn position(&self) -> u64 {
        self.pos
    }

    fn emit(&mut self, bytes: &[u8]) -> Result<(u64, u32, u32)> {
        let off = self.pos;
        let len = u32::try_from(bytes.len()).map_err(|_| Error::corrupt("segment chunk exceeds 4 GiB"))?;
        self.w.write_all(bytes)?;
        self.hasher.update(bytes);
        self.pos += bytes.len() as u64;
        Ok((off, len, crc(bytes)))
    }

    fn check_rows(&mut self, id: u32, n: usize) -> Result<()> {
        if n > u32::MAX as usize {
            return Err(Error::invalid("segment too large: more than 2^32-1 rows"));
        }
        if self.cols.iter().any(|c| c.id == id) {
            return Err(Error::invalid(format!("column {id} written twice")));
        }
        match self.rows {
            Some(r) if r != n => Err(Error::invalid(format!("column {id} has {n} rows, expected {r}"))),
            _ => {
                self.rows = Some(n);
                Ok(())
            }
        }
    }

    /// Encodes the blocks of a column (no I/O): what `write_prepared` emits, in order.
    fn encode_blocks<T: Copy>(
        opts: &WriteOpts,
        values: &[T],
        validity: Option<&Bitmap>,
        enc: impl Fn(&[T], Option<&Bitmap>, Compression, &mut Vec<u8>) -> BlockStats,
    ) -> Vec<(Vec<u8>, BlockStats)> {
        let br = opts.block_rows as usize;
        let nblocks = values.len().div_ceil(br);
        let mut out = Vec::with_capacity(nblocks);
        for b in 0..nblocks {
            let (s, e) = (b * br, ((b + 1) * br).min(values.len()));
            let sub = validity.map(|v| Bitmap::from_fn(e - s, |i| v.get(s + i)));
            let sub = sub.as_ref().filter(|m| !m.all());
            let mut buf = Vec::new();
            let st = enc(&values[s..e], sub, opts.compression, &mut buf);
            out.push((buf, st));
        }
        out
    }

    /// [`Self::encode_blocks`] of a column given by a function: only the values of one block are in memory.
    fn encode_blocks_with<T: Copy>(
        opts: &WriteOpts,
        n: usize,
        validity: Option<&Bitmap>,
        get: impl Fn(usize) -> T,
        enc: impl Fn(&[T], Option<&Bitmap>, Compression, &mut Vec<u8>) -> BlockStats,
    ) -> Vec<(Vec<u8>, BlockStats)> {
        let br = opts.block_rows as usize;
        let mut vals: Vec<T> = Vec::with_capacity(br.min(n));
        let mut buf = Vec::new();
        let mut out = Vec::with_capacity(n.div_ceil(br));
        for s in (0..n).step_by(br) {
            let e = (s + br).min(n);
            vals.clear();
            vals.extend((s..e).map(&get));
            let sub = validity.map(|v| Bitmap::from_fn(e - s, |i| v.get(s + i)));
            let sub = sub.as_ref().filter(|m| !m.all());
            buf.clear();
            let st = enc(&vals, sub, opts.compression, &mut buf);
            // (a copy of the exact size: the blocks of the whole column are held until it is written)
            out.push((buf.as_slice().to_vec(), st));
        }
        out
    }

    /// Emits encoded blocks; their count and entries go to `meta`.
    fn write_blocks(&mut self, blocks: &[(Vec<u8>, BlockStats)], meta: &mut Vec<u8>) -> Result<()> {
        meta.extend_from_slice(&(blocks.len() as u32).to_le_bytes());
        meta.reserve(blocks.len() * BLOCK_ENTRY);
        for (buf, st) in blocks {
            let (off, len, c) = self.emit(buf)?;
            meta.extend_from_slice(&off.to_le_bytes());
            meta.extend_from_slice(&len.to_le_bytes());
            meta.extend_from_slice(&c.to_le_bytes());
            meta.extend_from_slice(&st.null_count.to_le_bytes());
            meta.push(st.has_minmax as u8 | (st.has_nan as u8) << 1);
            meta.extend_from_slice(&st.min.to_le_bytes());
            meta.extend_from_slice(&st.max.to_le_bytes());
            meta.extend_from_slice(&st.sum[0].to_le_bytes());
            meta.extend_from_slice(&st.sum[1].to_le_bytes());
        }
        Ok(())
    }

    fn all_null(validity: Option<&Bitmap>, n: usize) -> bool {
        n > 0 && validity.is_some_and(|v| v.none())
    }

    /// Write a double column. A completely empty column takes nothing in the file.
    pub fn write_f64(&mut self, id: u32, values: &[f64], validity: Option<&Bitmap>) -> Result<()> {
        let p = Self::prepare_f64(&self.opts, values, validity);
        self.write_prepared(id, p)
    }

    pub fn write_i64(&mut self, id: u32, values: &[i64], validity: Option<&Bitmap>) -> Result<()> {
        let p = Self::prepare_i64(&self.opts, values, validity);
        self.write_prepared(id, p)
    }

    /// Write a keyword column: the segment's sorted dictionary (code order = byte order),
    /// code blocks, optionally an inverted index and a bloom filter.
    pub fn write_keyword(
        &mut self,
        id: u32,
        values: &StrVec,
        validity: Option<&Bitmap>,
        kopts: KeywordOpts,
    ) -> Result<()> {
        self.write_keyword_with_dict(id, values, validity, &[], kopts)
    }

    /// Like [`Self::write_keyword`], with `extra` values added to the column dictionary (and its bloom filter)
    /// although no row stores them. A caller that keeps further values of a row outside the column (multi-valued
    /// fields) can then address all of them by dictionary code, in one code space with the stored values.
    pub fn write_keyword_with_dict(
        &mut self,
        id: u32,
        values: &StrVec,
        validity: Option<&Bitmap>,
        extra: &[&[u8]],
        kopts: KeywordOpts,
    ) -> Result<()> {
        let p = Self::prepare_keyword(&self.opts, values, validity, extra, kopts)?;
        self.write_prepared(id, p)
    }

    /// The options the columns of this writer are encoded with (for [`Self::prepare_f64`] and the others).
    pub fn opts(&self) -> WriteOpts {
        self.opts
    }

    /// A double column encoded without writing it (columns can be encoded in parallel, then written in order
    /// by [`Self::write_prepared`]: the file is the same as from [`Self::write_f64`]).
    pub fn prepare_f64(opts: &WriteOpts, values: &[f64], validity: Option<&Bitmap>) -> PreparedCol {
        let rows = values.len();
        if Self::all_null(validity, rows) {
            return PreparedCol {
                rows,
                body: Prepared::Empty,
            };
        }
        let blocks = Self::encode_blocks(opts, values, validity, encode_block_f64);
        PreparedCol {
            rows,
            body: Prepared::Num(ColType::F64, blocks),
        }
    }

    /// An integer column encoded without writing it (see [`Self::prepare_f64`]).
    pub fn prepare_i64(opts: &WriteOpts, values: &[i64], validity: Option<&Bitmap>) -> PreparedCol {
        let rows = values.len();
        if Self::all_null(validity, rows) {
            return PreparedCol {
                rows,
                body: Prepared::Empty,
            };
        }
        let blocks = Self::encode_blocks(opts, values, validity, encode_block_i64);
        PreparedCol {
            rows,
            body: Prepared::Num(ColType::I64, blocks),
        }
    }

    /// [`Self::prepare_f64`] of `n` values given by a function (a merge gathers them from its sources): the
    /// same bytes, without the values in memory. `get` is asked for rows without a value too.
    pub fn prepare_f64_with(
        opts: &WriteOpts,
        n: usize,
        validity: Option<&Bitmap>,
        get: impl Fn(usize) -> f64,
    ) -> PreparedCol {
        let body = if Self::all_null(validity, n) {
            Prepared::Empty
        } else {
            let blocks = Self::encode_blocks_with(opts, n, validity, get, encode_block_f64);
            Prepared::Num(ColType::F64, blocks)
        };
        PreparedCol { rows: n, body }
    }

    /// [`Self::prepare_i64`] of `n` values given by a function (see [`Self::prepare_f64_with`]).
    pub fn prepare_i64_with(
        opts: &WriteOpts,
        n: usize,
        validity: Option<&Bitmap>,
        get: impl Fn(usize) -> i64,
    ) -> PreparedCol {
        let body = if Self::all_null(validity, n) {
            Prepared::Empty
        } else {
            let blocks = Self::encode_blocks_with(opts, n, validity, get, encode_block_i64);
            Prepared::Num(ColType::I64, blocks)
        };
        PreparedCol { rows: n, body }
    }

    /// The keyword column of `n` rows gathered from columns of other segments, encoded without writing it: the
    /// same bytes as [`Self::prepare_keyword`] gives for the strings, which are never in memory together. The
    /// dictionaries of the inputs are merged chunk by chunk into `dict` ([`merge_dicts`]); `code(row)` is the
    /// code of a row's value in it (asked only for rows that have one).
    pub fn prepare_keyword_merged(
        opts: &WriteOpts,
        n: usize,
        validity: Option<&Bitmap>,
        dict: MergedDict,
        code: impl Fn(usize) -> u32,
        kopts: KeywordOpts,
    ) -> Result<PreparedCol> {
        if Self::all_null(validity, n) {
            return Ok(PreparedCol {
                rows: n,
                body: Prepared::Empty,
            });
        }
        let MergedDict { card, chunks } = dict;
        let bloom = if kopts.bloom && card > 0 {
            let mut b = Bloom::empty(card);
            for (stored, _) in &chunks {
                for s in parse_dict_chunk(stored)?.iter() {
                    b.add(s);
                }
            }
            Some(b.to_bytes())
        } else {
            None
        };
        Self::keyword_of_codes(opts, n, validity, (card, chunks), bloom, code, kopts)
    }

    /// The rest of a keyword column once its dictionary is known: the inverted index and the code blocks.
    fn keyword_of_codes(
        opts: &WriteOpts,
        n: usize,
        validity: Option<&Bitmap>,
        (card, dict): (usize, DictChunks),
        bloom: Option<Vec<u8>>,
        code: impl Fn(usize) -> u32,
        kopts: KeywordOpts,
    ) -> Result<PreparedCol> {
        let is_valid = |i: usize| validity.is_none_or(|v| v.get(i));
        // inverted index: code → Roaring bitmap of rows
        let want_inv = kopts.inverted.unwrap_or(card <= 1024.max(n / 16));
        let mut inverted = None;
        if want_inv && card > 0 {
            // the rows of every code, grouped by a counting sort (rows ascending within a code); each bitmap is
            // built from its sorted rows in one pass (`RoaringBitmap::push` looks for the maximum of a bitmap
            // container from its end on every call)
            let mut start_of = vec![0u32; card + 1];
            for i in (0..n).filter(|i| is_valid(*i)) {
                start_of[code(i) as usize + 1] += 1;
            }
            for c in 0..card {
                start_of[c + 1] += start_of[c];
            }
            let mut next = start_of.clone();
            let mut grouped = vec![0u32; start_of[card] as usize];
            for i in (0..n).filter(|i| is_valid(*i)) {
                let c = code(i) as usize;
                grouped[next[c] as usize] = i as u32;
                next[c] += 1;
            }
            drop(next);
            let mut blob = vec![0u8; (card + 1) * 8];
            for c in 0..card {
                let rows = &grouped[start_of[c] as usize..start_of[c + 1] as usize];
                let bm = RoaringBitmap::from_sorted_iter(rows.iter().copied())
                    .map_err(|_| Error::invalid("inverted index rows out of order"))?;
                let start = blob.len() as u64;
                blob[c * 8..c * 8 + 8].copy_from_slice(&start.to_le_bytes());
                let mut ser = Vec::with_capacity(bm.serialized_size());
                bm.serialize_into(&mut ser)
                    .map_err(|e| Error::io("serialize roaring", e))?;
                blob.extend_from_slice(&crc(&ser).to_le_bytes());
                blob.extend_from_slice(&ser);
            }
            let end = blob.len() as u64;
            blob[card * 8..card * 8 + 8].copy_from_slice(&end.to_le_bytes());
            inverted = Some(blob);
        }
        let get = |i: usize| if is_valid(i) { code(i) as i64 } else { 0 };
        let blocks = Self::encode_blocks_with(opts, n, validity, get, encode_block_i64);
        Ok(PreparedCol {
            rows: n,
            body: Prepared::Keyword(Box::new(PreparedKw {
                card,
                dict,
                inverted,
                bloom,
                blocks,
            })),
        })
    }

    /// A keyword column encoded without writing it (see [`Self::prepare_f64`] and
    /// [`Self::write_keyword_with_dict`]).
    pub fn prepare_keyword(
        opts: &WriteOpts,
        values: &StrVec,
        validity: Option<&Bitmap>,
        extra: &[&[u8]],
        kopts: KeywordOpts,
    ) -> Result<PreparedCol> {
        let n = values.len();
        if Self::all_null(validity, n) {
            return Ok(PreparedCol {
                rows: n,
                body: Prepared::Empty,
            });
        }
        let is_valid = |i: usize| validity.is_none_or(|v| v.get(i));
        // the distinct values in the order met (each value hashed once), the number of each row's value among
        // them, then the values sorted: a row's code is the rank of its value
        let mut uniq: HashMap<&[u8], u32, rustc_hash::FxBuildHasher> = HashMap::default();
        let mut met: Vec<&[u8]> = Vec::new();
        let mut row_val = vec![0u32; n];
        for i in (0..n).filter(|i| is_valid(*i)) {
            let v = values.get(i);
            row_val[i] = *uniq.entry(v).or_insert_with(|| {
                met.push(v);
                (met.len() - 1) as u32
            });
        }
        for &v in extra {
            uniq.entry(v).or_insert_with(|| {
                met.push(v);
                (met.len() - 1) as u32
            });
        }
        drop(uniq);
        let mut order: Vec<u32> = (0..met.len() as u32).collect();
        order.sort_unstable_by(|a, b| met[*a as usize].cmp(met[*b as usize]));
        let sorted: Vec<&[u8]> = order.iter().map(|&k| met[k as usize]).collect();
        let mut code_of = vec![0u32; met.len()];
        for (code, &k) in order.iter().enumerate() {
            code_of[k as usize] = code as u32;
        }
        drop(order);
        let card = sorted.len();
        // dictionary in chunks
        let mut dict = Vec::with_capacity(card.div_ceil(DICT_CHUNK));
        let mut raw = Vec::new();
        for chunk in sorted.chunks(DICT_CHUNK) {
            dict.push((dict_chunk_bytes(opts, chunk, &mut raw), chunk[0].to_vec()));
        }
        // bloom over dictionary values
        let bloom = (kopts.bloom && card > 0).then(|| Bloom::build(sorted.iter().copied(), card).to_bytes());
        let code = |i: usize| code_of[row_val[i] as usize];
        Self::keyword_of_codes(opts, n, validity, (card, dict), bloom, code, kopts)
    }

    /// Writes a column encoded by one of the `prepare_*` functions (with these writer options).
    pub fn write_prepared(&mut self, id: u32, p: PreparedCol) -> Result<()> {
        self.check_rows(id, p.rows)?;
        let (ty, meta) = match p.body {
            Prepared::Empty => return Ok(()),
            Prepared::Num(ty, blocks) => {
                let mut meta = Vec::new();
                self.write_blocks(&blocks, &mut meta)?;
                (ty, meta)
            }
            Prepared::Keyword(kw) => {
                let PreparedKw {
                    card,
                    dict,
                    inverted,
                    bloom,
                    blocks,
                } = *kw;
                let mut index = Vec::new();
                index.extend_from_slice(&(dict.len() as u32).to_le_bytes());
                for (stored, first) in &dict {
                    let (off, len, c) = self.emit(stored)?;
                    index.extend_from_slice(&off.to_le_bytes());
                    index.extend_from_slice(&len.to_le_bytes());
                    index.extend_from_slice(&c.to_le_bytes());
                    index.extend_from_slice(&(first.len() as u32).to_le_bytes());
                    index.extend_from_slice(first);
                }
                let (idx_off, idx_len, idx_crc) = self.emit(&index)?;
                let (mut inv_off, mut inv_len) = (0u64, 0u64);
                if let Some(blob) = &inverted {
                    let (o, _, _) = self.emit(blob)?;
                    inv_off = o;
                    inv_len = blob.len() as u64;
                }
                let (mut bloom_off, mut bloom_len, mut bloom_crc) = (0u64, 0u32, 0u32);
                if let Some(blob) = &bloom {
                    (bloom_off, bloom_len, bloom_crc) = self.emit(blob)?;
                }
                let mut kwh = Vec::with_capacity(KW_HEADER);
                kwh.extend_from_slice(&(card as u32).to_le_bytes());
                kwh.extend_from_slice(&idx_off.to_le_bytes());
                kwh.extend_from_slice(&idx_len.to_le_bytes());
                kwh.extend_from_slice(&idx_crc.to_le_bytes());
                kwh.extend_from_slice(&inv_off.to_le_bytes());
                kwh.extend_from_slice(&inv_len.to_le_bytes());
                kwh.extend_from_slice(&bloom_off.to_le_bytes());
                kwh.extend_from_slice(&bloom_len.to_le_bytes());
                kwh.extend_from_slice(&bloom_crc.to_le_bytes());
                let mut bl = Vec::new();
                self.write_blocks(&blocks, &mut bl)?;
                // layout: num_blocks, kw header, block entries
                let mut meta = Vec::with_capacity(bl.len() + kwh.len());
                meta.extend_from_slice(&bl[..4]);
                meta.extend_from_slice(&kwh);
                meta.extend_from_slice(&bl[4..]);
                (ColType::Keyword, meta)
            }
        };
        self.cols.push(ColEntry { id, ty, meta });
        Ok(())
    }

    pub fn finish(mut self) -> Result<SegmentSummary> {
        let rows = self.rows.unwrap_or(0) as u64;
        self.cols.sort_by_key(|c| c.id);
        let cols = std::mem::take(&mut self.cols);
        let mut dir = Vec::with_capacity(cols.len() * DIR_ENTRY);
        for c in &cols {
            let (off, len, crc) = self.emit(&c.meta)?;
            dir.extend_from_slice(&c.id.to_le_bytes());
            dir.extend_from_slice(&len.to_le_bytes());
            dir.extend_from_slice(&off.to_le_bytes());
            dir.extend_from_slice(&crc.to_le_bytes());
            dir.push(c.ty as u8);
            dir.extend_from_slice(&[ZEROS_KEPT * (c.ty == ColType::F64) as u8, 0, 0]);
        }
        let (dir_off, _, dir_crc) = self.emit(&dir)?;
        let mut f = Vec::with_capacity(FOOTER_LEN);
        f.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        f.extend_from_slice(&self.opts.block_rows.to_le_bytes());
        f.extend_from_slice(&rows.to_le_bytes());
        f.extend_from_slice(&(cols.len() as u32).to_le_bytes());
        f.extend_from_slice(&dir_crc.to_le_bytes());
        f.extend_from_slice(&dir_off.to_le_bytes());
        let fcrc = crc(&f);
        f.extend_from_slice(&fcrc.to_le_bytes());
        f.extend_from_slice(&[0; 4]);
        f.extend_from_slice(MAGIC_FOOT);
        self.emit(&f)?;
        let bytes = self.w.finish()?;
        METRICS.segments_written_total.inc();
        Ok(SegmentSummary {
            rows,
            bytes,
            columns: cols.len() as u32,
            crc32: self.hasher.finalize(),
        })
    }
}

// ============================================================ dictionaries

/// A dictionary chunk as it is stored; `raw` is scratch space.
fn dict_chunk_bytes(opts: &WriteOpts, values: &[&[u8]], raw: &mut Vec<u8>) -> Vec<u8> {
    raw.clear();
    raw.extend_from_slice(&(values.len() as u32).to_le_bytes());
    for s in values {
        raw.extend_from_slice(&(s.len() as u32).to_le_bytes());
    }
    for s in values {
        raw.extend_from_slice(s);
    }
    let mut stored = Vec::new();
    compress::wrap(opts.compression, raw, &mut stored);
    stored.shrink_to_fit();
    stored
}

/// The values of a stored dictionary chunk.
fn parse_dict_chunk(stored: &[u8]) -> Result<StrVec> {
    let raw = compress::unwrap(stored)?;
    let mut r = Rd::new(&raw);
    let n = r.u32()? as usize;
    let lens: Vec<usize> = (0..n).map(|_| r.u32().map(|v| v as usize)).collect::<Result<_>>()?;
    let mut sv = StrVec::with_capacity(n, r.remaining());
    for l in lens {
        sv.try_push(r.take(l)?)?;
    }
    Ok(sv)
}

/// A dictionary chunk being filled, in the form [`dict_chunk_bytes`] gives it: its values may be long, and there is one
/// copy of them.
struct OpenChunk {
    /// the head (the number of values and their lengths, as a full chunk has them) and the values
    raw: Vec<u8>,
    n: usize,
    /// where the last value begins
    last: usize,
}

impl OpenChunk {
    const HEAD: usize = 4 + 4 * DICT_CHUNK;

    fn new() -> OpenChunk {
        OpenChunk {
            raw: vec![0; Self::HEAD],
            n: 0,
            last: Self::HEAD,
        }
    }

    fn last(&self) -> Option<&[u8]> {
        (self.n > 0).then(|| &self.raw[self.last..])
    }

    /// Adds a value to a chunk that is not full. (More than a chunk can be read back with is an error.)
    fn push(&mut self, v: &[u8]) -> Result<()> {
        if self.raw.len() - Self::HEAD + v.len() > u32::MAX as usize {
            return Err(Error::Unsupported(
                "more than 4 GiB of values in a dictionary chunk".into(),
            ));
        }
        self.last = self.raw.len();
        self.raw.extend_from_slice(v);
        let at = 4 + 4 * self.n;
        self.raw[at..at + 4].copy_from_slice(&(v.len() as u32).to_le_bytes());
        self.n += 1;
        Ok(())
    }

    /// The chunk as it is stored and its first value; the next one begins empty.
    fn close(&mut self, opts: &WriteOpts) -> (Vec<u8>, Vec<u8>) {
        self.raw[..4].copy_from_slice(&(self.n as u32).to_le_bytes());
        let first = u32::from_le_bytes([self.raw[4], self.raw[5], self.raw[6], self.raw[7]]) as usize;
        let first = self.raw[Self::HEAD..Self::HEAD + first].to_vec();
        self.raw.drain(4 + 4 * self.n..Self::HEAD);
        let mut stored = Vec::new();
        compress::wrap(opts.compression, &self.raw, &mut stored);
        stored.shrink_to_fit();
        self.raw.clear();
        self.raw.shrink_to(1 << 20);
        self.raw.resize(Self::HEAD, 0);
        (self.n, self.last) = (0, Self::HEAD);
        (stored, first)
    }
}

/// The chunks of a dictionary: the encoded bytes and the first value of each.
type DictChunks = Vec<(Vec<u8>, Vec<u8>)>;

/// The dictionary of a merged keyword column, encoded (see [`merge_dicts`]).
pub struct MergedDict {
    card: usize,
    /// stored chunks with their first keys
    chunks: DictChunks,
}

impl MergedDict {
    /// Number of values.
    pub fn len(&self) -> usize {
        self.card
    }
    pub fn is_empty(&self) -> bool {
        self.card == 0
    }
}

/// A keyword column whose dictionary is merged: its segment, its metadata and the codes that are used (the
/// other values do not get into the merged dictionary).
pub struct DictInput<'a> {
    pub reader: &'a SegmentReader,
    pub meta: &'a ColumnMeta,
    pub used: &'a Bitmap,
}

/// Where the merge of the dictionaries is in one of them.
struct DictCursor<'a> {
    input: &'a DictInput<'a>,
    chunk: Arc<StrVec>,
    /// number of the chunk, the value in it, and the value's prefix
    c: usize,
    i: usize,
    pfx: u64,
}

impl<'a> DictCursor<'a> {
    fn value(&self) -> &[u8] {
        self.chunk.get(self.i)
    }

    fn code(&self) -> usize {
        self.c * DICT_CHUNK + self.i
    }

    /// Moves to the first used value at `(c, i)` or after it; `false` at the end of the dictionary.
    fn seek(&mut self) -> Result<bool> {
        let count = self.input.used.len();
        loop {
            if self.code() >= count {
                return Ok(false);
            }
            if self.i >= self.chunk.len() {
                self.c += 1;
                self.i = 0;
                self.chunk = self.input.reader.dict_chunk_at(self.input.meta, self.c)?;
                continue;
            }
            if self.input.used.get(self.code()) {
                self.pfx = prefix8(self.value());
                return Ok(true);
            }
            self.i += 1;
        }
    }
}

/// Merges the used values of sorted dictionaries into one, a chunk of each in memory at a time. Returns it with
/// the new code of every old one per input (0 for codes that are not used).
pub fn merge_dicts(opts: &WriteOpts, inputs: &[DictInput<'_>]) -> Result<(MergedDict, Vec<Vec<u32>>)> {
    let mut remaps: Vec<Vec<u32>> = inputs.iter().map(|x| vec![0u32; x.used.len()]).collect();
    let mut curs: Vec<Option<DictCursor<'_>>> = Vec::with_capacity(inputs.len());
    for input in inputs {
        let mut cur = None;
        if !input.used.is_empty() {
            let mut c = DictCursor {
                input,
                chunk: input.reader.dict_chunk_at(input.meta, 0)?,
                c: 0,
                i: 0,
                pfx: 0,
            };
            if c.seek()? {
                cur = Some(c);
            }
        }
        curs.push(cur);
    }
    // a binary heap of input numbers by their current value
    fn less(curs: &[Option<DictCursor<'_>>], a: usize, b: usize) -> bool {
        match (&curs[a], &curs[b]) {
            (Some(x), Some(y)) => cmp_prefixed(x.value(), x.pfx, y.value(), y.pfx) == Ordering::Less,
            _ => false,
        }
    }
    fn down(curs: &[Option<DictCursor<'_>>], heap: &mut [usize], mut at: usize) {
        loop {
            let mut least = at;
            for k in [2 * at + 1, 2 * at + 2] {
                if k < heap.len() && less(curs, heap[k], heap[least]) {
                    least = k;
                }
            }
            if least == at {
                return;
            }
            heap.swap(at, least);
            at = least;
        }
    }
    let mut heap: Vec<usize> = (0..curs.len()).filter(|i| curs[*i].is_some()).collect();
    for at in (0..heap.len() / 2).rev() {
        down(&curs, &mut heap, at);
    }
    let mut card = 0usize;
    let mut chunks: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    let mut open = OpenChunk::new();
    while let Some(&k) = heap.first() {
        let Some(cur) = curs[k].as_mut() else { break };
        let v = cur.value();
        // the same value may be at the top several times: once per input that has it
        if open.last() != Some(v) {
            if open.n == DICT_CHUNK {
                chunks.push(open.close(opts));
            }
            open.push(v)?;
            card += 1;
        }
        remaps[k][cur.code()] = (card - 1) as u32;
        cur.i += 1;
        if !cur.seek()? {
            curs[k] = None;
            heap.swap_remove(0);
        }
        down(&curs, &mut heap, 0);
    }
    if open.n > 0 {
        chunks.push(open.close(opts));
    }
    Ok((MergedDict { card, chunks }, remaps))
}

// ============================================================ bloom

/// Bloom filter: ~10 bits per value, 7 hashes (double hashing), ~1% false positives.
pub struct Bloom {
    nbits: u64,
    k: u8,
    words: Vec<u64>,
}
impl Bloom {
    /// A filter sized for `n` values, without any yet.
    fn empty(n: usize) -> Self {
        let nbits = ((n as u64 * 10).max(64)).div_ceil(64) * 64;
        Bloom {
            nbits,
            k: 7,
            words: vec![0; (nbits / 64) as usize],
        }
    }
    fn add(&mut self, key: &[u8]) {
        let h = hash_bytes(key);
        let (h1, h2) = (h, (h >> 32) | 1);
        for i in 0..self.k as u64 {
            let bit = h1.wrapping_add(i.wrapping_mul(h2)) % self.nbits;
            self.words[(bit / 64) as usize] |= 1 << (bit % 64);
        }
    }
    fn build<'a>(keys: impl Iterator<Item = &'a [u8]>, n: usize) -> Self {
        let mut b = Bloom::empty(n);
        keys.for_each(|k| b.add(k));
        b
    }
    fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(9 + self.words.len() * 8);
        out.extend_from_slice(&self.nbits.to_le_bytes());
        out.push(self.k);
        for w in &self.words {
            out.extend_from_slice(&w.to_le_bytes());
        }
        out
    }
    fn parse(b: &[u8]) -> Result<Self> {
        let mut r = Rd::new(b);
        let nbits = r.u64()?;
        let k = r.u8()?;
        if nbits == 0 || nbits % 64 != 0 || k == 0 || k > 32 || (nbits / 8) as usize != r.remaining() {
            return Err(Error::corrupt("bloom filter header invalid"));
        }
        let words = r
            .rest()
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]))
            .collect();
        Ok(Bloom { nbits, k, words })
    }
    pub fn may_contain(&self, key: &[u8]) -> bool {
        let h = hash_bytes(key);
        let (h1, h2) = (h, (h >> 32) | 1);
        (0..self.k as u64).all(|i| {
            let bit = h1.wrapping_add(i.wrapping_mul(h2)) % self.nbits;
            self.words
                .get((bit / 64) as usize)
                .is_some_and(|w| w >> (bit % 64) & 1 == 1)
        })
    }
}

// ============================================================ read

#[derive(Clone, Copy, Debug)]
pub struct BlockMeta {
    pub off: u64,
    pub len: u32,
    pub crc: u32,
    pub null_count: u32,
    pub has_minmax: bool,
    pub has_nan: bool,
    /// Sum of the set values (f64 bits or i128, see `BlockStats::sum`).
    pub sum: [u64; 2],
    pub min: u64,
    pub max: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct KwMeta {
    pub dict_count: u32,
    idx: (u64, u32, u32),
    inv: (u64, u64),
    bloom: (u64, u32, u32),
}
impl KwMeta {
    pub fn has_inverted(&self) -> bool {
        self.inv.1 > 0
    }
    pub fn has_bloom(&self) -> bool {
        self.bloom.1 > 0
    }
}

/// The bytes of a column in the file of its segment.
#[derive(Clone, Copy, Default, Debug)]
pub struct ColumnSizes {
    /// its blocks, its dictionary and where these are
    pub values: u64,
    pub inverted: u64,
    pub bloom: u64,
}

#[derive(Debug)]
pub struct ColumnMeta {
    pub id: u32,
    pub ty: ColType,
    pub blocks: Vec<BlockMeta>,
    pub kw: Option<KwMeta>,
    /// Dictionary index (first keys of chunks) — loaded once and lives together with the metadata.
    dict_index: rdb_common::sync::OnceLock<Arc<DictIndex>>,
}

#[derive(Debug)]
struct DictIndex {
    chunks: Vec<(u64, u32, u32)>,
    first: StrVec,
    /// See [`SegmentReader::dict_text_bytes`].
    text: rdb_common::sync::OnceLock<usize>,
}

#[derive(Clone, Copy)]
struct DirEnt {
    id: u32,
    meta_len: u32,
    meta_off: u64,
    meta_crc: u32,
    ty: ColType,
    /// `-0.0` of the column is read as `0.0` (see [`SegmentReader::open_one_zero`])
    one_zero: bool,
}

const K_BLOCK: u8 = 0;
const K_DICT_CHUNK: u8 = 3;
const K_BLOOM: u8 = 4;
const K_POSTINGS: u8 = 5;
const K_DICT_HASH: u8 = 6;

/// A dictionary value borrowed from its cached dictionary chunk (see [`SegmentReader::dict_entry`]).
#[derive(Clone, Debug)]
pub struct DictEntry {
    chunk: Arc<StrVec>,
    i: usize,
}

impl DictEntry {
    #[inline]
    pub fn bytes(&self) -> &[u8] {
        self.chunk.get(self.i)
    }
}

impl std::ops::Deref for DictEntry {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        self.bytes()
    }
}

impl AsRef<[u8]> for DictEntry {
    fn as_ref(&self) -> &[u8] {
        self.bytes()
    }
}

pub struct SegmentReader {
    storage: Arc<dyn Storage>,
    path: String,
    file_id: u64,
    cache: Arc<BlockCache>,
    version: u32,
    block_rows: u32,
    num_rows: u64,
    data_end: u64,
    dir: Vec<DirEnt>,
    /// Own file handle (if the storage provides one): reads without path lookup and shared locks.
    file: Option<Arc<dyn crate::storage::ReadAt>>,
    /// Column metadata: loaded on first access and read without locks afterwards.
    metas: Vec<rdb_common::sync::OnceLock<Arc<ColumnMeta>>>,
    /// Metadata bytes accounted in the memory budget (returned when the segment is closed).
    pinned: std::sync::atomic::AtomicUsize,
}

impl Drop for SegmentReader {
    fn drop(&mut self) {
        self.cache.unpin(self.pinned.load(std::sync::atomic::Ordering::Relaxed));
    }
}

impl std::fmt::Debug for SegmentReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "SegmentReader({}, rows={}, cols={})",
            self.path,
            self.num_rows,
            self.dir.len()
        )
    }
}

impl SegmentReader {
    /// Open a segment: one read of the file tail (footer + column catalog).
    pub fn open(storage: Arc<dyn Storage>, path: &str, cache: Arc<BlockCache>) -> Result<Arc<Self>> {
        Self::open_as(storage, path, cache, false)
    }

    /// [`Self::open`] for those to whom `-0.0` and `0.0` are two values: the double columns written when they were
    /// one ([`ZEROS_KEPT`]) have only `0.0`, in their blocks and in the bounds of these.
    pub fn open_one_zero(storage: Arc<dyn Storage>, path: &str, cache: Arc<BlockCache>) -> Result<Arc<Self>> {
        Self::open_as(storage, path, cache, true)
    }

    fn open_as(storage: Arc<dyn Storage>, path: &str, cache: Arc<BlockCache>, one_zero: bool) -> Result<Arc<Self>> {
        let file = storage.open_read(path)?;
        let size = storage.size(path)?;
        if size < (8 + FOOTER_LEN) as u64 {
            return Err(Error::corrupt(format!(
                "{path}: file too small for a segment ({size} bytes)"
            )));
        }
        let tail_len = size.min(64 * 1024) as usize;
        let tail_off = size - tail_len as u64;
        let tail = match &file {
            Some(f) => f.read_at(tail_off, tail_len)?,
            None => storage.read_at(path, tail_off, tail_len)?,
        };
        let f = &tail[tail_len - FOOTER_LEN..];
        if &f[40..48] != MAGIC_FOOT {
            return Err(Error::corrupt(format!("{path}: bad footer magic")));
        }
        let mut r = Rd::new(f);
        let version = r.u32()?;
        let block_rows = r.u32()?;
        let num_rows = r.u64()?;
        let num_cols = r.u32()? as usize;
        let dir_crc = r.u32()?;
        let dir_off = r.u64()?;
        let fcrc = r.u32()?;
        // Dispatch by format version: old versions are read by their own branches.
        match version {
            // version 1 (without block sums and the NaN flag) existed only in an unreleased prototype and is not supported
            2 => {}
            v => {
                return Err(Error::Unsupported(format!(
                    "{path}: segment format version {v} (supported: {FORMAT_VERSION})"
                )))
            }
        }
        if fcrc != crc(&f[..32]) {
            METRICS.checksum_failures_total.inc();
            return Err(Error::corrupt(format!("{path}: footer checksum mismatch")));
        }
        let dir_len = num_cols
            .checked_mul(DIR_ENTRY)
            .ok_or_else(|| Error::corrupt("directory size overflow"))?;
        let footer_off = size - FOOTER_LEN as u64;
        if !(16..=1 << 20).contains(&block_rows)
            || num_rows > u32::MAX as u64
            || dir_off < 8
            || dir_off.checked_add(dir_len as u64) != Some(footer_off)
        {
            return Err(Error::corrupt(format!("{path}: footer fields out of range")));
        }
        let dir_bytes: std::borrow::Cow<'_, [u8]> = if dir_off >= tail_off {
            let s = (dir_off - tail_off) as usize;
            std::borrow::Cow::Borrowed(&tail[s..s + dir_len])
        } else {
            // (through the same handle: another one would stay open)
            std::borrow::Cow::Owned(match &file {
                Some(f) => f.read_at(dir_off, dir_len)?,
                None => storage.read_at(path, dir_off, dir_len)?,
            })
        };
        if crc(&dir_bytes) != dir_crc {
            METRICS.checksum_failures_total.inc();
            return Err(Error::corrupt(format!("{path}: column directory checksum mismatch")));
        }
        let mut dir = Vec::with_capacity(num_cols);
        let mut prev: Option<u32> = None;
        for e in dir_bytes.as_chunks::<DIR_ENTRY>().0 {
            let mut r = Rd::new(e);
            let mut ent = DirEnt {
                id: r.u32()?,
                meta_len: r.u32()?,
                meta_off: r.u64()?,
                meta_crc: r.u32()?,
                ty: ColType::from_u8(r.u8()?)?,
                one_zero: false,
            };
            ent.one_zero = one_zero && ent.ty == ColType::F64 && r.u8()? != ZEROS_KEPT;
            if prev.is_some_and(|p| p >= ent.id)
                || ent.meta_off < 8
                || ent
                    .meta_off
                    .checked_add(ent.meta_len as u64)
                    .is_none_or(|e| e > dir_off)
            {
                return Err(Error::corrupt(format!("{path}: column directory entry invalid")));
            }
            prev = Some(ent.id);
            dir.push(ent);
        }
        let pinned = dir.len() * 40 + 256;
        cache.pin(pinned);
        let file_id = hash_bytes(path.as_bytes()) ^ rdb_common::hash::hash_u64(size ^ ((dir_crc as u64) << 32));
        Ok(Arc::new(SegmentReader {
            storage,
            path: path.to_string(),
            file_id,
            version,
            block_rows,
            num_rows,
            data_end: dir_off,
            metas: (0..dir.len()).map(|_| rdb_common::sync::OnceLock::new()).collect(),
            pinned: std::sync::atomic::AtomicUsize::new(pinned),
            dir,
            file,
            cache,
        }))
    }

    pub fn path(&self) -> &str {
        &self.path
    }
    /// File identifier in the block cache.
    pub fn file_id(&self) -> u64 {
        self.file_id
    }
    pub fn version(&self) -> u32 {
        self.version
    }
    pub fn num_rows(&self) -> u64 {
        self.num_rows
    }
    pub fn block_rows(&self) -> usize {
        self.block_rows as usize
    }
    pub fn num_blocks(&self) -> usize {
        (self.num_rows as usize).div_ceil(self.block_rows as usize)
    }
    /// Number of rows in block `b`.
    pub fn rows_in_block(&self, b: usize) -> usize {
        let br = self.block_rows as usize;
        (self.num_rows as usize).saturating_sub(b * br).min(br)
    }
    pub fn column_ids(&self) -> impl Iterator<Item = u32> + '_ {
        self.dir.iter().map(|d| d.id)
    }

    #[inline]
    fn dir_index(&self, id: u32) -> Option<usize> {
        // dense ids: direct hit in O(1); otherwise binary search over fixed-size entries
        if self.dir.get(id as usize).is_some_and(|e| e.id == id) {
            return Some(id as usize);
        }
        self.dir.binary_search_by_key(&id, |e| e.id).ok()
    }
    fn dir_entry(&self, id: u32) -> Option<&DirEnt> {
        self.dir_index(id).map(|i| &self.dir[i])
    }
    fn read_raw(&self, off: u64, len: usize) -> Result<Vec<u8>> {
        match &self.file {
            Some(f) => f.read_at(off, len),
            None => self.storage.read_at(&self.path, off, len),
        }
    }
    fn pin(&self, bytes: usize) {
        self.cache.pin(bytes);
        self.pinned.fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
    }
    pub fn column_type(&self, id: u32) -> Option<ColType> {
        self.dir_entry(id).map(|e| e.ty)
    }

    fn key(&self, kind: u8, a: u32, b: u32) -> CacheKey {
        CacheKey {
            file: self.file_id,
            kind,
            a,
            b,
        }
    }

    /// What is wrong with a column of this file.
    fn corrupt(&self, meta: &ColumnMeta, what: &str) -> Error {
        Error::corrupt(format!("{}: column {}: {what}", self.path, meta.id))
    }

    fn read_checked(&self, off: u64, len: usize, want_crc: u32, what: &str) -> Result<Vec<u8>> {
        if off < 8 || off.checked_add(len as u64).is_none_or(|e| e > self.data_end) {
            return Err(Error::corrupt(format!("{}: {what} range out of bounds", self.path)));
        }
        let t = Instant::now();
        let b = self.read_raw(off, len)?;
        rdb_common::stage::add(rdb_common::stage::Stage::Read, t.elapsed().as_nanos() as u64);
        if crc(&b) != want_crc {
            METRICS.checksum_failures_total.inc();
            return Err(Error::corrupt(format!(
                "{}: {what} checksum mismatch at offset {off}",
                self.path
            )));
        }
        Ok(b)
    }

    /// Column metadata; `None` — the column is absent from the segment (all values are null).
    pub fn column(&self, id: u32) -> Result<Option<Arc<ColumnMeta>>> {
        let Some(di) = self.dir_index(id) else {
            return Ok(None);
        };
        if let Some(m) = self.metas[di].get() {
            return Ok(Some(m.clone()));
        }
        let ent = self.dir[di];
        let b = self.read_checked(ent.meta_off, ent.meta_len as usize, ent.meta_crc, "column metadata")?;
        let mut r = Rd::new(&b);
        let nblocks = r.u32()? as usize;
        if nblocks != self.num_blocks() {
            return Err(Error::corrupt(format!(
                "{}: column {id} has {nblocks} blocks, expected {}",
                self.path,
                self.num_blocks()
            )));
        }
        let kw = if ent.ty == ColType::Keyword {
            Some(KwMeta {
                dict_count: r.u32()?,
                idx: (r.u64()?, r.u32()?, r.u32()?),
                inv: (r.u64()?, r.u64()?),
                bloom: (r.u64()?, r.u32()?, r.u32()?),
            })
        } else {
            None
        };
        // The dictionary may hold values no row stores (`write_keyword_with_dict`), so it is not bounded by the
        // row count. What bounds it is its own chunk index: one entry of at least DICT_INDEX_ENTRY bytes per
        // DICT_CHUNK values — a count that does not fit the index is corruption, caught before anything is
        // allocated by it.
        if kw
            .as_ref()
            .is_some_and(|k: &KwMeta| k.dict_count as u64 > (k.idx.1 as u64 / DICT_INDEX_ENTRY + 1) * DICT_CHUNK as u64)
        {
            return Err(Error::corrupt(format!(
                "{}: column {id} dictionary is larger than its index allows",
                self.path
            )));
        }
        if r.remaining() != nblocks * BLOCK_ENTRY {
            return Err(Error::corrupt(format!(
                "{}: column {id} metadata size mismatch",
                self.path
            )));
        }
        let mut blocks = Vec::with_capacity(nblocks);
        for _ in 0..nblocks {
            let (off, len, crc, null_count, flags) = (r.u64()?, r.u32()?, r.u32()?, r.u32()?, r.u8()?);
            blocks.push(BlockMeta {
                off,
                len,
                crc,
                null_count,
                has_minmax: flags & 1 != 0,
                has_nan: flags & 2 != 0,
                min: r.u64()?,
                max: r.u64()?,
                sum: [r.u64()?, r.u64()?],
            });
        }
        if ent.one_zero {
            let negative = (-0.0f64).to_bits();
            for b in &mut blocks {
                for v in [&mut b.min, &mut b.max, &mut b.sum[0]] {
                    *v = if *v == negative { 0 } else { *v };
                }
            }
        }
        let m = Arc::new(ColumnMeta {
            id,
            ty: ent.ty,
            blocks,
            kw,
            dict_index: rdb_common::sync::OnceLock::new(),
        });
        if self.metas[di].set(m).is_ok() {
            self.pin(96 + nblocks * std::mem::size_of::<BlockMeta>());
        }
        Ok(self.metas[di].get().cloned())
    }

    /// Where the bytes of a column are; `None`: the segment has no such column.
    pub fn column_sizes(&self, id: u32) -> Result<Option<ColumnSizes>> {
        let (Some(meta), Some(ent)) = (self.column(id)?, self.dir_entry(id)) else {
            return Ok(None);
        };
        let mut out = ColumnSizes {
            values: meta.blocks.iter().map(|b| b.len as u64).sum::<u64>() + ent.meta_len as u64 + DIR_ENTRY as u64,
            ..ColumnSizes::default()
        };
        if let Some(kw) = &meta.kw {
            let chunks: u64 = self.dict_index(&meta)?.chunks.iter().map(|c| c.1 as u64).sum();
            out.values += chunks + kw.idx.1 as u64;
            (out.inverted, out.bloom) = (kw.inv.1, kw.bloom.1 as u64);
        }
        Ok(Some(out))
    }

    /// Whether `-0.0` of the column is read as `0.0` (see [`Self::open_one_zero`]).
    pub fn one_zero(&self, id: u32) -> bool {
        self.dir_index(id).is_some_and(|di| self.dir[di].one_zero)
    }

    /// Column block (encoded, without common compression) — from the cache or from disk with a CRC check.
    pub fn block(&self, meta: &ColumnMeta, b: usize) -> Result<Arc<EncodedBlock>> {
        let key = self.key(K_BLOCK, meta.id, b as u32);
        if let Some(blk) = self.cache.get_as::<EncodedBlock>(&key) {
            return Ok(blk);
        }
        let bm = meta
            .blocks
            .get(b)
            .ok_or_else(|| Error::invalid(format!("block {b} out of range")))?;
        let stored = self.read_checked(bm.off, bm.len as usize, bm.crc, "block")?;
        METRICS.blocks_read_total.inc();
        let t = Instant::now();
        let mut blk = EncodedBlock::parse(meta.ty.kind(), self.rows_in_block(b), &stored)?;
        // (only a block that reaches zero may hold one)
        let zero = !bm.has_minmax || (f64::from_bits(bm.min) <= 0.0 && f64::from_bits(bm.max) >= 0.0);
        if zero && self.one_zero(meta.id) {
            blk = blk.with_one_zero()?;
        }
        let blk = Arc::new(blk);
        rdb_common::stage::add(rdb_common::stage::Stage::Decode, t.elapsed().as_nanos() as u64);
        self.cache.insert(key, blk.clone(), blk.heap_bytes());
        Ok(blk)
    }

    fn kw(meta: &ColumnMeta) -> Result<&KwMeta> {
        meta.kw
            .as_ref()
            .ok_or_else(|| Error::invalid(format!("column {} is not a keyword column", meta.id)))
    }

    fn dict_index(&self, meta: &ColumnMeta) -> Result<Arc<DictIndex>> {
        let kw = Self::kw(meta)?;
        if let Some(i) = meta.dict_index.get() {
            return Ok(i.clone());
        }
        let b = self.read_checked(kw.idx.0, kw.idx.1 as usize, kw.idx.2, "dictionary index")?;
        let mut r = Rd::new(&b);
        let n = r.u32()? as usize;
        if n != (kw.dict_count as usize).div_ceil(DICT_CHUNK) {
            return Err(self.corrupt(meta, "dictionary chunk count mismatch"));
        }
        let mut chunks = Vec::with_capacity(n);
        let mut first = StrVec::with_capacity(n, 0);
        for _ in 0..n {
            chunks.push((r.u64()?, r.u32()?, r.u32()?));
            let l = r.u32()? as usize;
            first.push(r.take(l)?);
        }
        let idx = Arc::new(DictIndex {
            chunks,
            first,
            text: rdb_common::sync::OnceLock::new(),
        });
        if meta.dict_index.set(idx.clone()).is_ok() {
            self.pin(64 + n * 16 + idx.first.heap_bytes());
        }
        Ok(idx)
    }

    fn dict_chunk(&self, meta: &ColumnMeta, idx: &DictIndex, c: usize) -> Result<Arc<StrVec>> {
        let key = self.key(K_DICT_CHUNK, meta.id, c as u32);
        if let Some(ch) = self.cache.get_as::<StrVec>(&key) {
            return Ok(ch);
        }
        let (off, len, crc) = *idx
            .chunks
            .get(c)
            .ok_or_else(|| self.corrupt(meta, "dictionary chunk out of range"))?;
        let stored = self.read_checked(off, len as usize, crc, "dictionary chunk")?;
        let raw = compress::unwrap(&stored)?;
        let mut r = Rd::new(&raw);
        let n = r.u32()? as usize;
        let expect = (Self::kw(meta)?.dict_count as usize - c * DICT_CHUNK).min(DICT_CHUNK);
        if n != expect {
            return Err(self.corrupt(meta, "dictionary chunk entry count mismatch"));
        }
        let lens = r.take(n * 4)?;
        let mut offsets = Vec::with_capacity(n + 1);
        offsets.push(0u32);
        let mut end = 0u32;
        for l in lens.chunks_exact(4) {
            let l = u32::from_le_bytes([l[0], l[1], l[2], l[3]]);
            end = end
                .checked_add(l)
                .ok_or_else(|| self.corrupt(meta, "dictionary chunk lengths overflow"))?;
            offsets.push(end);
        }
        let sv = Arc::new(StrVec::from_parts(offsets, r.take(end as usize)?.to_vec()));
        self.cache.insert(key, sv.clone(), 64 + sv.heap_bytes());
        Ok(sv)
    }

    /// Hashes of all dictionary values in code order (for HyperLogLog): computed once per segment and column
    /// and kept in the cache. `None` — the dictionary is too large (> 1M values), hash in place.
    pub fn dict_hashes(&self, meta: &ColumnMeta) -> Result<Option<Arc<Vec<u64>>>> {
        let n = Self::kw(meta)?.dict_count as usize;
        if n > 1 << 20 {
            return Ok(None);
        }
        let key = self.key(K_DICT_HASH, meta.id, 0);
        if let Some(h) = self.cache.get_as::<Vec<u64>>(&key) {
            return Ok(Some(h));
        }
        let hashes = |c| (self.dict_chunk_at(meta, c)).map(|s| s.iter().map(rdb_common::hash::hash_bytes).collect());
        let h = (0..n.div_ceil(DICT_CHUNK))
            .map(hashes)
            .collect::<Result<Vec<Vec<u64>>>>()?;
        let h = Arc::new(h.concat());
        self.cache.insert(key, h.clone(), 32 + n * 8);
        Ok(Some(h))
    }

    /// The bytes the dictionary of a keyword column is stored in, 0 for other columns.
    pub fn dict_bytes(&self, meta: &ColumnMeta) -> Result<usize> {
        if meta.kw.is_none() {
            return Ok(0);
        }
        Ok(self.dict_index(meta)?.chunks.iter().map(|c| c.1 as usize).sum())
    }

    /// The bytes of the dictionary of a keyword column once it is read, as its chunks say, 0 for other columns: what is
    /// stored may be compressed to a small part of them. Looked up once, in the headers of the chunks.
    pub fn dict_text_bytes(&self, meta: &ColumnMeta) -> Result<usize> {
        if meta.kw.is_none() {
            return Ok(0);
        }
        let idx = self.dict_index(meta)?;
        if let Some(n) = idx.text.get() {
            return Ok(*n);
        }
        let mut all = 0usize;
        for &(off, len, _) in &idx.chunks {
            all = all.saturating_add(self.unwrapped_len(off, len)?);
        }
        Ok(*idx.text.get_or_init(|| all))
    }

    /// The bytes that `len` bytes at `off` are without compression, as their header says.
    fn unwrapped_len(&self, off: u64, len: u32) -> Result<usize> {
        let head = self.read_raw(off, len.min(5) as usize)?;
        Ok(match head[..] {
            [0, ..] => len as usize - 1,
            _ => compress::unwrapped_len(&head),
        })
    }

    /// The bytes of the largest chunk of the dictionary of a keyword column once it is read: what a walk over the
    /// dictionary holds at a time, 0 for other columns. (By those that are the longest as they are stored.)
    pub fn dict_widest(&self, meta: &ColumnMeta) -> Result<usize> {
        const LOOK: usize = 8;
        if meta.kw.is_none() {
            return Ok(0);
        }
        let idx = self.dict_index(meta)?;
        let mut longest: Vec<(u32, u64)> = idx.chunks.iter().map(|c| (c.1, c.0)).collect();
        longest.sort_unstable_by(|a, b| b.cmp(a));
        let mut widest = 0;
        for (len, off) in longest.into_iter().take(LOOK) {
            widest = widest.max(self.unwrapped_len(off, len)?);
        }
        Ok(widest)
    }

    /// The whole column dictionary in code order, in one list: an error for one of more than 4 GiB, which the
    /// chunks may hold.
    pub fn dict_all(&self, meta: &ColumnMeta) -> Result<StrVec> {
        let idx = self.dict_index(meta)?;
        let mut out = StrVec::with_capacity(Self::kw(meta)?.dict_count as usize, 0);
        for c in 0..idx.chunks.len() {
            let ch = self.dict_chunk(meta, &idx, c)?;
            for s in ch.iter() {
                out.try_push(s)?;
            }
        }
        Ok(out)
    }

    /// Number of chunks the dictionary is stored in; chunk `c` holds codes from `c * dict_chunk_len()` on.
    pub fn dict_chunks(&self, meta: &ColumnMeta) -> Result<usize> {
        Ok(self.dict_index(meta)?.chunks.len())
    }

    /// Codes per dictionary chunk (the last chunk may hold fewer).
    pub fn dict_chunk_len() -> usize {
        DICT_CHUNK
    }

    /// The values of dictionary chunk `c` in code order (from the cache): walks over a whole dictionary take one
    /// cache lookup per chunk instead of one per value.
    pub fn dict_chunk_at(&self, meta: &ColumnMeta, c: usize) -> Result<Arc<StrVec>> {
        let idx = self.dict_index(meta)?;
        if c >= idx.chunks.len() {
            return Err(Error::corrupt(format!("dictionary chunk {c} out of range")));
        }
        self.dict_chunk(meta, &idx, c)
    }

    /// String by dictionary code (a copy; [`Self::dict_entry`] and [`Self::dict_with`] borrow instead).
    pub fn dict_get(&self, meta: &ColumnMeta, code: u32) -> Result<Vec<u8>> {
        Ok(self.dict_entry(meta, code)?.to_vec())
    }

    /// The dictionary value with this code, borrowed from the cached chunk that holds it: no copy of the
    /// bytes and no allocation (the entry keeps the chunk alive, also after the cache evicts it).
    pub fn dict_entry(&self, meta: &ColumnMeta, code: u32) -> Result<DictEntry> {
        if code >= Self::kw(meta)?.dict_count {
            return Err(Error::corrupt(format!("dictionary code {code} out of range")));
        }
        let idx = self.dict_index(meta)?;
        let chunk = self.dict_chunk(meta, &idx, code as usize / DICT_CHUNK)?;
        Ok(DictEntry {
            chunk,
            i: code as usize % DICT_CHUNK,
        })
    }

    /// `f` applied to the bytes of the dictionary value with this code, without copying them.
    pub fn dict_with<R>(&self, meta: &ColumnMeta, code: u32, f: impl FnOnce(&[u8]) -> R) -> Result<R> {
        Ok(f(&self.dict_entry(meta, code)?))
    }

    /// Number of dictionary values strictly less than `key` (`inclusive = false`) or ≤ `key` (`true`).
    /// The dictionary is sorted by bytes, so a string range turns into a code range.
    pub fn dict_rank(&self, meta: &ColumnMeta, key: &[u8], inclusive: bool) -> Result<u32> {
        let idx = self.dict_index(meta)?;
        let n = idx.first.len();
        // last chunk whose first key is ≤ key (or < key)
        let pp = partition_point(n, |i| {
            if inclusive {
                idx.first.get(i) <= key
            } else {
                idx.first.get(i) < key
            }
        });
        if pp == 0 {
            return Ok(0);
        }
        let c = pp - 1;
        let ch = self.dict_chunk(meta, &idx, c)?;
        let within = partition_point(ch.len(), |i| if inclusive { ch.get(i) <= key } else { ch.get(i) < key });
        Ok((c * DICT_CHUNK + within) as u32)
    }

    /// Code of a value if it is in the segment's dictionary.
    pub fn dict_lookup(&self, meta: &ColumnMeta, key: &[u8]) -> Result<Option<u32>> {
        if let Some(false) = self.bloom_may_contain(meta, key)? {
            return Ok(None);
        }
        // the values are distinct: if the key is there, it is in the last chunk whose first value is ≤ it
        let idx = self.dict_index(meta)?;
        let pp = partition_point(idx.first.len(), |i| idx.first.get(i) <= key);
        if pp == 0 {
            return Ok(None);
        }
        let c = pp - 1;
        let ch = self.dict_chunk(meta, &idx, c)?;
        let within = partition_point(ch.len(), |i| ch.get(i) < key);
        Ok((within < ch.len() && ch.get(within) == key).then_some((c * DICT_CHUNK + within) as u32))
    }

    /// The codes of many keys, given sorted and distinct, in their order (keys that are absent are left out):
    /// one walk through the dictionary and the keys together, without the Bloom filter (see
    /// [`Self::dict_lookup_keys`]).
    pub fn dict_lookup_sorted(&self, meta: &ColumnMeta, keys: &[&[u8]]) -> Result<Vec<u32>> {
        self.lookup_walk(meta, keys.len(), |i| (keys[i], prefix8(keys[i])))
    }

    /// [`Self::dict_lookup_sorted`] for keys packed once for many segments ([`SortedKeys`]: their prefixes
    /// are computed once, not per segment).
    pub fn dict_lookup_keys(&self, meta: &ColumnMeta, keys: &SortedKeys) -> Result<Vec<u32>> {
        self.lookup_walk(meta, keys.len(), |i| (keys.keys.get(i), keys.pfx[i]))
    }

    /// The walk of the lookups above: `key(i)` is the `i`-th of `nk` sorted distinct keys with its prefix
    /// ([`prefix8`]). Chunks that hold no key are skipped by a gallop over the chunks' first values; inside a
    /// chunk, the values and the keys are merged, each side galloping over the other when it falls behind, so
    /// the walk costs about the shorter list (few keys in a large dictionary, or few values under many keys)
    /// and comparisons mostly stop at the prefixes.
    fn lookup_walk<'k>(
        &self,
        meta: &ColumnMeta,
        nk: usize,
        key: impl Fn(usize) -> (&'k [u8], u64),
    ) -> Result<Vec<u32>> {
        let idx = self.dict_index(meta)?;
        let n = idx.first.len();
        let mut out = Vec::new();
        if n == 0 {
            return Ok(out);
        }
        // key i < value e
        let key_lt = |i: usize, e: &[u8], ep: u64| {
            let (k, kp) = key(i);
            cmp_prefixed(k, kp, e, ep) == Ordering::Less
        };
        let (mut i, mut c) = (0usize, 0usize);
        while i < nk {
            // the last chunk whose first value is ≤ key i
            let (k, kp) = key(i);
            let pp = gallop(c, n, |x| {
                let f = idx.first.get(x);
                cmp_prefixed(f, prefix8(f), k, kp) != Ordering::Greater
            });
            if pp == 0 {
                // key i is below every value: skip the keys below the first one
                let f = idx.first.get(0);
                let fp = prefix8(f);
                i = gallop(i, nk, |y| key_lt(y, f, fp));
                continue;
            }
            c = pp - 1;
            // keys i..j fall into chunk c (below the first value of the next chunk)
            let j = if c + 1 < n {
                let f = idx.first.get(c + 1);
                let fp = prefix8(f);
                gallop(i, nk, |y| key_lt(y, f, fp))
            } else {
                nk
            };
            let ch = self.dict_chunk(meta, &idx, c)?;
            let (offs, bytes) = ch.arrow_buffers();
            let len = ch.len();
            let get = |a: usize| &bytes[offs[a] as usize..offs[a + 1] as usize];
            let (mut a, mut b) = (0usize, i);
            while a < len && b < j {
                let e = get(a);
                let ep = prefix8(e);
                let (k, kp) = key(b);
                match cmp_prefixed(e, ep, k, kp) {
                    Ordering::Equal => {
                        out.push((c * DICT_CHUNK + a) as u32);
                        a += 1;
                        b += 1;
                    }
                    Ordering::Less => {
                        a = gallop(a + 1, len, |x| {
                            let e = get(x);
                            cmp_prefixed(e, prefix8(e), k, kp) == Ordering::Less
                        })
                    }
                    Ordering::Greater => b = gallop(b + 1, j, |y| key_lt(y, e, ep)),
                }
            }
            i = j;
            c += 1;
        }
        Ok(out)
    }

    /// Bloom filter check; `None` — there is no filter.
    pub fn bloom_may_contain(&self, meta: &ColumnMeta, key_bytes: &[u8]) -> Result<Option<bool>> {
        let kw = Self::kw(meta)?;
        if !kw.has_bloom() {
            return Ok(None);
        }
        let key = self.key(K_BLOOM, meta.id, 0);
        let bloom = match self.cache.get_as::<Bloom>(&key) {
            Some(b) => b,
            None => {
                let b = self.read_checked(kw.bloom.0, kw.bloom.1 as usize, kw.bloom.2, "bloom filter")?;
                let bl = Arc::new(Bloom::parse(&b)?);
                self.cache.insert(key, bl.clone(), 32 + bl.words.len() * 8);
                bl
            }
        };
        Ok(Some(bloom.may_contain(key_bytes)))
    }

    /// Rows with value `code` from the inverted index; `None` — the column has no index.
    pub fn postings(&self, meta: &ColumnMeta, code: u32) -> Result<Option<Arc<RoaringBitmap>>> {
        let kw = Self::kw(meta)?;
        if !kw.has_inverted() {
            return Ok(None);
        }
        if code >= kw.dict_count {
            return Err(self.corrupt(meta, &format!("postings code {code} out of range")));
        }
        let key = self.key(K_POSTINGS, meta.id, code);
        if let Some(b) = self.cache.get_as::<RoaringBitmap>(&key) {
            return Ok(Some(b));
        }
        let (inv_off, inv_len) = kw.inv;
        let bad = || self.corrupt(meta, "inverted index entry invalid");
        if inv_off.checked_add(inv_len).is_none_or(|e| e > self.data_end) || inv_len < (kw.dict_count as u64 + 1) * 8 {
            return Err(bad());
        }
        let t = Instant::now();
        let o = self.read_raw(inv_off + code as u64 * 8, 16)?;
        rdb_common::stage::add(rdb_common::stage::Stage::Read, t.elapsed().as_nanos() as u64);
        let mut r = Rd::new(&o);
        let (s, e) = (r.u64()?, r.u64()?);
        if s < (kw.dict_count as u64 + 1) * 8
            || e > inv_len
            || e.checked_sub(s).is_none_or(|n| !(4..=1 << 30).contains(&n))
        {
            return Err(bad());
        }
        let b = self.read_raw(inv_off + s, (e - s) as usize)?;
        let want = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
        if crc(&b[4..]) != want {
            METRICS.checksum_failures_total.inc();
            return Err(self.corrupt(meta, "postings checksum mismatch"));
        }
        let bm = RoaringBitmap::deserialize_from(&b[4..]).map_err(|e| self.corrupt(meta, &format!("postings: {e}")))?;
        if bm.max().is_some_and(|m| m as u64 >= self.num_rows) {
            return Err(bad());
        }
        let bm = Arc::new(bm);
        // (a container has a header and an allocation of its own)
        let weight = 32 + bm.serialized_size() + bm.statistics().n_containers as usize * 48;
        self.cache.insert(key, bm.clone(), weight);
        Ok(Some(bm))
    }
}

/// The first 8 bytes of `s` as a big-endian number, zero-padded: `prefix8(a) < prefix8(b)` implies `a < b`
/// by bytes (and `a > b` for `>`), so equal prefixes are the only case that needs the bytes.
#[inline]
pub fn prefix8(s: &[u8]) -> u64 {
    match s.first_chunk::<8>() {
        Some(p) => u64::from_be_bytes(*p),
        None => {
            let mut b = [0u8; 8];
            b[..s.len()].copy_from_slice(s);
            u64::from_be_bytes(b)
        }
    }
}

/// `a.cmp(b)` by bytes, given their [`prefix8`].
#[inline]
fn cmp_prefixed(a: &[u8], ap: u64, b: &[u8], bp: u64) -> Ordering {
    match ap.cmp(&bp) {
        Ordering::Equal => a.cmp(b),
        o => o,
    }
}

/// Sorts `v` by the bytes of its items and removes the items with equal bytes (one of each is kept): the order
/// of `sort_unstable_by` on the bytes, compared by [`prefix8`] first (a long list of short strings sorts
/// mostly on numbers held side by side, instead of on bytes behind as many pointers).
pub fn sort_dedup_by_bytes<T>(v: &mut Vec<T>, bytes: impl Fn(&T) -> &[u8]) {
    if v.windows(2).all(|w| bytes(&w[0]) < bytes(&w[1])) {
        return;
    }
    let mut ord: Vec<(u64, u32)> = v
        .iter()
        .enumerate()
        .map(|(i, x)| (prefix8(bytes(x)), i as u32))
        .collect();
    let at = |i: u32| bytes(&v[i as usize]);
    ord.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| at(a.1).cmp(at(b.1))));
    ord.dedup_by(|a, b| a.0 == b.0 && at(a.1) == at(b.1));
    let mut slots: Vec<Option<T>> = std::mem::take(v).into_iter().map(Some).collect();
    v.extend(ord.iter().filter_map(|&(_, i)| slots[i as usize].take()));
}

/// Keys sorted by bytes and distinct, packed with their [`prefix8`]: made once for the lookups of a request in
/// the dictionaries of many segments ([`SegmentReader::dict_lookup_keys`]).
#[derive(Debug, Default)]
pub struct SortedKeys {
    keys: StrVec,
    pfx: Vec<u64>,
}

impl SortedKeys {
    /// The keys sorted and with duplicates removed.
    pub fn new<'a>(keys: impl IntoIterator<Item = &'a [u8]>) -> Self {
        let mut v: Vec<&[u8]> = keys.into_iter().collect();
        sort_dedup_by_bytes(&mut v, |k| k);
        SortedKeys {
            pfx: v.iter().map(|k| prefix8(k)).collect(),
            keys: StrVec::from_iter(v),
        }
    }
    /// Keys already sorted and distinct (`None` when they are not).
    pub fn from_sorted<'a>(keys: impl IntoIterator<Item = &'a [u8]>) -> Option<Self> {
        let mut out = SortedKeys::default();
        for k in keys {
            let p = prefix8(k);
            if let (Some(&lp), Some(l)) = (out.pfx.last(), out.keys.len().checked_sub(1)) {
                if cmp_prefixed(out.keys.get(l), lp, k, p) != Ordering::Less {
                    return None;
                }
            }
            out.keys.push(k);
            out.pfx.push(p);
        }
        Some(out)
    }
    pub fn len(&self) -> usize {
        self.pfx.len()
    }
    pub fn is_empty(&self) -> bool {
        self.pfx.is_empty()
    }
    pub fn get(&self, i: usize) -> &[u8] {
        self.keys.get(i)
    }
    /// Heap bytes held.
    pub fn heap_bytes(&self) -> usize {
        self.keys.heap_bytes() + self.pfx.capacity() * 8
    }
}

/// `partition_point` over `[from, n)` that probes `from`, `from + 1`, `from + 3`, … before the binary search:
/// cheap when the answer is near `from`, as for a sorted run of keys.
fn gallop(from: usize, n: usize, pred: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut step) = (from, 1);
    while lo < n && pred(lo) {
        let next = lo + step;
        if next >= n || !pred(next) {
            return lo + 1 + partition_point(next.min(n) - lo - 1, |i| pred(lo + 1 + i));
        }
        lo = next;
        step *= 2;
    }
    lo
}

fn partition_point(n: usize, pred: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0, n);
    while lo < hi {
        let mid = (lo + hi) / 2;
        if pred(mid) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}
