#![allow(dead_code)]
//! Value index of a column: every (key, row) pair of the column sorted by key, then row, in a file of its own per
//! (segment, column): `{base}.vx{col}`, read in place from `Storage::map`. It answers term, terms, range, exact
//! counts, min/max, sorted walks in both directions (`search_after`) and per-key counts (terms aggregations).
//!
//! Keys are `i64`: integers, dates and booleans as they are; doubles through [`f64_key`] (order-preserving, see
//! there); keyword, ip and version through their per-segment dictionary code ([`code_key`]; the dictionary is
//! sorted, so code order is byte order). Every value of a multi-valued row is an entry; null rows have none.
//! Equal (key, row) pairs given to the writer are stored once (a row that repeats a value counts once under that
//! value, as Elasticsearch counts documents), and the file says whether that happened (`keys_unique_per_row`).
//!
//! File layout (all integers little endian, readable in place from the mapping):
//!
//! ```text
//! off       size
//!   0          8  magic "RVIX0001"
//!   8          …  blocks, in key order, back to back (see below); block i spans off[i]..off[i + 1]
//!   off[L]     8  zero padding, so that an 8-byte read at the byte of any packed value stays in the file
//!   D     40L+16  directory (D = dir_off), five arrays:
//!                   kmin  L × i64   smallest key of block i
//!                   kmax  L × i64   largest key of block i
//!                   pre   (L+1) × u64  entries before block i; pre[0] = 0, strictly ascending, pre[L] = entries
//!                   off   (L+1) × u64  byte offset of block i; off[0] = 8, off[L] = end of the last block
//!                   meta  L × u64   byte 0: 0 = leaf, 1 = run; byte 1: key_bits; byte 2: row_bits; byte 3: 0;
//!                                   bytes 4..8: row_min (u32; 0 for a run)
//!   len-64    64  trailer:
//!                   +0  8  magic "RVIX0001"
//!                   +8  1  key kind: 0 = i64, 1 = f64 (through `f64_key`), 2 = dictionary code
//!                   +9  1  flags: bit 0 `multi` (some row has two or more entries),
//!                                 bit 1 `keys_unique_per_row` (the writer saw no repeated (key, row) pair)
//!                   +10 6  zero
//!                   +16 8  entries (distinct (key, row) pairs)
//!                   +24 8  rows (distinct rows with at least one entry)
//!                   +32 8  L: blocks
//!                   +40 8  dir_off
//!                   +48 4  row_max: the largest row (0 when empty)
//!                   +52 8  zero
//!                   +60 4  CRC-32 of the directory and of trailer bytes +0..+60
//! ```
//!
//! The totals sit in a trailer rather than after the leading magic because the writer streams through a
//! write-once `StorageWrite` and knows them only at the end.
//!
//! **Leaf** (`n` = pre[i+1] - pre[i] entries, 1..=512): `n` keys as `key - kmin` (wrapping u64) in `key_bits`
//! bits each (`key_bits` = bit length of `kmax - kmin`; 0 when the leaf holds one key), packed LSB first into
//! ceil(n × key_bits / 8) bytes, then `n` rows as `row - row_min` in `row_bits` (≤ 32) bits each, packed the same
//! way. Leaves hold 512 entries except before a run and at the end. Random access to entry j is O(1).
//!
//! **Run**: a key with at least 4096 entries ([`HEAVY`]) is one block of its own holding only its rows, in the
//! standard Roaring portable format without run containers: `u32` cookie 12346, `u32` container count `c`, `c` ×
//! (`u16` high 16 bits of the rows, `u16` cardinality - 1), `c` × `u32` byte offset of the container from the
//! start of the block, then the containers: a sorted `u16` array (cardinality ≤ 4096) or an 8 KB bitset. The
//! container table is the run's directory (binary-searched in place), and a whole run or a slice of its
//! containers becomes a `RoaringBitmap` by bulk copies (`deserialize_from`). A run key appears in no other block.
//!
//! Checked at open (O(blocks + run containers), nothing proportional to entries on the heap): magic, trailer,
//! CRC, section bounds, every directory invariant (prefix sums, offsets, block sizes computed from `n` and the
//! bit widths, key order between blocks, strict around runs), and the container table of every run (keys
//! ascending, cardinalities summing to the run's entries, offsets exactly as the sizes imply). After that the
//! accessors only do bounds-checked reads that cannot fail on a validated file; corrupted payload bits (packed
//! values, array contents) give wrong answers but never a panic or an out-of-bounds read, and whole-run
//! materialization re-checks the containers (`RoaringBitmap::deserialize_from`) and reports an error.
use crate::error::{EsError, EsResult};
use rdb_common::sync::Arc;
use rdb_format::storage::{Mapped, Storage, StorageWrite};
use roaring::RoaringBitmap;
use std::io::Read;

pub const MAGIC: &[u8; 8] = b"RVIX0001";
/// Entries per leaf.
pub const LEAF: usize = 512;
/// A key with at least this many entries is stored as a run.
pub const HEAVY: u64 = 4096;
const PAD: usize = 8;
const TRAILER: usize = 64;
const DIR_PER_BLOCK: usize = 40;
const DIR_FIXED: usize = 16;
/// Roaring portable format without run containers.
const COOKIE: u32 = 12346;
const ARRAY_MAX: u32 = 4096;
const BITSET_BYTES: usize = 8192;
const SIGN: u64 = 1 << 63;
const KIND_LEAF: u8 = 0;
const KIND_RUN: u8 = 1;
const F_MULTI: u8 = 1;
const F_UNIQUE: u8 = 2;
/// `rows` uses a dense byte bitset for the leaf entries when it is at most this many bytes per leaf entry.
const DENSE_BYTES_PER_ENTRY: u64 = 16;
/// The same when several runs are in the range (their own containers are the alternative).
const DENSE_BYTES_PER_RUN_ENTRY: u64 = 4;
/// Leaf rows sorted per batch when `rows` does not use the dense bitset.
const SPARSE_CHUNK: usize = 1 << 18;

/// What the keys of an index are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VxKind {
    /// integers, dates, booleans: the value itself
    I64 = 0,
    /// doubles through [`f64_key`]
    F64 = 1,
    /// dictionary codes (keyword, ip, version)
    Code = 2,
}

/// Order-preserving key of a double, the order the core sorts doubles in (`rdb_engine::segbuild::f64_key`):
/// −inf < … < −0.0 < +0.0 < … < +inf < NaN. `-0.0` and `+0.0` are distinct keys (as Lucene's sortable double
/// bits and `Double.compare` order them), and every NaN, whatever its sign and payload, is the one greatest key.
#[inline]
pub fn f64_key(v: f64) -> i64 {
    (rdb_engine::segbuild::f64_key(v) ^ SIGN) as i64
}

/// The double of a key made by [`f64_key`] (NaN comes back as the canonical quiet NaN).
#[inline]
pub fn key_f64(k: i64) -> f64 {
    rdb_engine::segbuild::key_f64(k as u64 ^ SIGN)
}

/// Key of an integer, date or boolean: the value itself.
#[inline]
pub fn i64_key(v: i64) -> i64 {
    v
}

/// Key of a dictionary code.
#[inline]
pub fn code_key(c: u32) -> i64 {
    c as i64
}

fn corrupt(what: &str, m: impl std::fmt::Display) -> EsError {
    EsError::new(500, "corrupt_index_exception", format!("value index [{what}]: {m}"))
}

// ---------------------------------------------------------------- byte and bit access

#[inline(always)]
fn rd8(b: &[u8], at: usize) -> u8 {
    b.get(at).copied().unwrap_or(0)
}
#[inline(always)]
fn rd16(b: &[u8], at: usize) -> u16 {
    b.get(at..)
        .and_then(|s| s.first_chunk::<2>())
        .map_or(0, |a| u16::from_le_bytes(*a))
}
#[inline(always)]
fn rd32(b: &[u8], at: usize) -> u32 {
    b.get(at..)
        .and_then(|s| s.first_chunk::<4>())
        .map_or(0, |a| u32::from_le_bytes(*a))
}
#[inline(always)]
fn rd64(b: &[u8], at: usize) -> u64 {
    b.get(at..)
        .and_then(|s| s.first_chunk::<8>())
        .map_or(0, |a| u64::from_le_bytes(*a))
}

#[inline(always)]
fn mask(w: u32) -> u64 {
    if w >= 64 {
        u64::MAX
    } else {
        (1u64 << w) - 1
    }
}

/// Bit length of `x` (0 for 0).
#[inline]
fn bits_for(x: u64) -> u32 {
    64 - x.leading_zeros()
}

#[inline]
fn packed_len(n: usize, w: u32) -> usize {
    (n * w as usize).div_ceil(8)
}

/// Value `i` of `w`-bit values packed LSB first from the start of `b` (which extends past the values by the
/// file's padding).
#[inline(always)]
fn get_bits(b: &[u8], i: usize, w: u32) -> u64 {
    if w == 0 {
        return 0;
    }
    let bit = i * w as usize;
    let (byte, sh) = (bit >> 3, (bit & 7) as u32);
    let mut x = rd64(b, byte) >> sh;
    if sh + w > 64 {
        x |= (rd8(b, byte + 8) as u64) << (64 - sh);
    }
    x & mask(w)
}

/// Appends `vals` as `w`-bit values packed LSB first.
fn pack(out: &mut Vec<u8>, w: u32, vals: impl Iterator<Item = u64>) {
    if w == 0 {
        return;
    }
    // whole 64-bit words while values come, then the bytes of the last partial word
    let (mut acc, mut n) = (0u128, 0u32);
    let m = mask(w);
    for v in vals {
        acc |= ((v & m) as u128) << n;
        n += w;
        if n >= 64 {
            out.extend_from_slice(&(acc as u64).to_le_bytes());
            acc >>= 64;
            n -= 64;
        }
    }
    while n > 0 {
        out.push(acc as u8);
        acc >>= 8;
        n = n.saturating_sub(8);
    }
}

/// First index in `lo..hi` for which the monotone (false, then true) `pred` holds, or `hi`.
/// Branch-free halving (the compare becomes a conditional move): random probes do not mispredict.
#[inline]
fn first_true(lo: usize, hi: usize, pred: impl Fn(usize) -> bool) -> usize {
    if lo >= hi {
        return lo;
    }
    let (mut base, mut len) = (lo, hi - lo);
    while len > 1 {
        let half = len / 2;
        base = if pred(base + half - 1) { base } else { base + half };
        len -= half;
    }
    if pred(base) {
        base
    } else {
        base + 1
    }
}

// ---------------------------------------------------------------- writer

/// The output side of a writer: the file, the directory built so far, a scratch buffer.
struct Sink {
    out: Option<Box<dyn StorageWrite>>,
    written: u64,
    /// entries in the blocks written so far
    blocked: u64,
    kmin: Vec<u8>,
    kmax: Vec<u8>,
    pre: Vec<u8>,
    off: Vec<u8>,
    meta: Vec<u8>,
    scratch: Vec<u8>,
}

impl Sink {
    fn write(&mut self, b: &[u8]) -> EsResult<()> {
        if let Some(o) = self.out.as_mut() {
            o.write_all(b)?;
        }
        self.written += b.len() as u64;
        Ok(())
    }

    fn block(&mut self, kmin: i64, kmax: i64, n: u64, meta: u64) {
        self.kmin.extend_from_slice(&kmin.to_le_bytes());
        self.kmax.extend_from_slice(&kmax.to_le_bytes());
        self.pre.extend_from_slice(&self.blocked.to_le_bytes());
        self.off.extend_from_slice(&self.written.to_le_bytes());
        self.meta.extend_from_slice(&meta.to_le_bytes());
        self.blocked += n;
    }

    fn leaf(&mut self, keys: &[i64], rows: &[u32]) -> EsResult<()> {
        let (kmin, kmax) = (keys[0], keys[keys.len() - 1]);
        let kb = bits_for((kmax as u64).wrapping_sub(kmin as u64));
        let rmin = rows.iter().copied().min().unwrap_or(0);
        let rmax = rows.iter().copied().max().unwrap_or(0);
        let rb = bits_for((rmax - rmin) as u64);
        let mut s = std::mem::take(&mut self.scratch);
        s.clear();
        pack(&mut s, kb, keys.iter().map(|&k| (k as u64).wrapping_sub(kmin as u64)));
        pack(&mut s, rb, rows.iter().map(|&r| (r - rmin) as u64));
        let meta = KIND_LEAF as u64 | (kb as u64) << 8 | (rb as u64) << 16 | (rmin as u64) << 32;
        self.block(kmin, kmax, keys.len() as u64, meta);
        let r = self.write(&s);
        self.scratch = s;
        r
    }

    fn run(&mut self, key: i64, rows: &RoaringBitmap) -> EsResult<()> {
        let mut s = std::mem::take(&mut self.scratch);
        s.clear();
        rows.serialize_into(&mut s)
            .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
        self.block(key, key, rows.len(), KIND_RUN as u64);
        let r = self.write(&s);
        self.scratch = s;
        r
    }
}

/// Rows of a heavy key collected before they go into its bitmap at once.
const HEAVY_CHUNK: usize = 1 << 16;

fn unsorted(path: &str) -> EsError {
    EsError::new(
        500,
        "illegal_state_exception",
        format!("value index [{path}]: rows out of order"),
    )
}

/// Streaming writer of a value index. Input must be sorted by (key, row); equal pairs are stored once. Memory:
/// one leaf, the current key's rows (a bitmap once the key is heavy), the directory (40 bytes per 512 entries)
/// and a bitset of the rows seen (for the `rows` total and the `multi` flag; one bit per row up to the largest
/// row, grown on demand: a random insert into it costs far less than into a compressed bitmap).
pub struct VxWriter {
    storage: Arc<dyn Storage>,
    path: String,
    tmp: String,
    kind: VxKind,
    sink: Sink,
    last: Option<(i64, u32)>,
    /// start in `lk`/`lr` of the current key's entries while it has fewer than `HEAVY` entries
    gs: usize,
    /// rows of the current key once it is heavy, and its further rows not yet in the bitmap (appended in
    /// chunks: `RoaringBitmap::push` looks for the maximum of a bitmap container from its end on every call)
    heavy: Option<RoaringBitmap>,
    hrows: Vec<u32>,
    /// entries not yet in a leaf: of finished light keys, then (from `gs`) of the current key while it is light
    lk: Vec<i64>,
    lr: Vec<u32>,
    seen: Vec<u64>,
    multi: bool,
    dup: bool,
    row_max: u32,
}

impl VxWriter {
    /// Starts writing `path` (through a temporary file renamed by `finish`).
    pub fn new(storage: &Arc<dyn Storage>, path: &str, kind: VxKind) -> EsResult<VxWriter> {
        VxWriter::to(storage.create(&format!("{path}.tmp"))?, storage, path, kind)
    }

    /// [`VxWriter::new`] of a new segment, whose files go into its pack before it is published: that is what is made
    /// durable, not each of them.
    pub fn of_segment(storage: &Arc<dyn Storage>, path: &str, kind: VxKind) -> EsResult<VxWriter> {
        match storage.packs() {
            true => VxWriter::to(storage.create_scratch(&format!("{path}.tmp"))?, storage, path, kind),
            false => VxWriter::new(storage, path, kind),
        }
    }

    fn to(out: Box<dyn StorageWrite>, storage: &Arc<dyn Storage>, path: &str, kind: VxKind) -> EsResult<VxWriter> {
        let tmp = format!("{path}.tmp");
        let mut sink = Sink {
            out: Some(out),
            written: 0,
            blocked: 0,
            kmin: Vec::new(),
            kmax: Vec::new(),
            pre: Vec::new(),
            off: Vec::new(),
            meta: Vec::new(),
            scratch: Vec::with_capacity(4096),
        };
        sink.write(MAGIC)?;
        Ok(VxWriter {
            storage: storage.clone(),
            path: path.to_string(),
            tmp,
            kind,
            sink,
            last: None,
            gs: 0,
            heavy: None,
            hrows: Vec::new(),
            lk: Vec::with_capacity(2 * LEAF),
            lr: Vec::with_capacity(2 * LEAF),
            seen: Vec::new(),
            multi: false,
            dup: false,
            row_max: 0,
        })
    }

    /// Adds an entry; (key, row) must not be smaller than the previous one.
    #[inline]
    pub fn push(&mut self, key: i64, row: u32) -> EsResult<()> {
        if let Some(prev) = self.last {
            if (key, row) <= prev {
                if (key, row) == prev {
                    self.dup = true;
                    return Ok(());
                }
                return Err(EsError::new(
                    500,
                    "illegal_state_exception",
                    format!(
                        "value index [{}]: entry ({key}, {row}) after ({}, {})",
                        self.path, prev.0, prev.1
                    ),
                ));
            }
            if key != prev.0 {
                self.end_group(prev.0)?;
            }
        }
        self.last = Some((key, row));
        let (w, b) = ((row >> 6) as usize, 1u64 << (row & 63));
        if w >= self.seen.len() {
            self.seen.resize((w + 1).max(self.seen.len() * 2), 0);
        }
        if self.seen[w] & b != 0 {
            self.multi = true;
        }
        self.seen[w] |= b;
        self.row_max = self.row_max.max(row);
        match self.heavy.as_mut() {
            Some(h) => {
                self.hrows.push(row);
                if self.hrows.len() >= HEAVY_CHUNK {
                    h.append(self.hrows.drain(..)).map_err(|_| unsorted(&self.path))?;
                }
            }
            None => {
                self.lk.push(key);
                self.lr.push(row);
                if (self.lk.len() - self.gs) as u64 >= HEAVY {
                    // the key becomes a run: its rows leave the pending entries, the entries before it are
                    // written as leaves (a run key appears in no other block)
                    self.heavy = RoaringBitmap::from_sorted_iter(self.lr[self.gs..].iter().copied()).ok();
                    self.lk.truncate(self.gs);
                    self.lr.truncate(self.gs);
                    self.flush_leaves(true)?;
                    self.gs = 0;
                }
            }
        }
        Ok(())
    }

    fn end_group(&mut self, key: i64) -> EsResult<()> {
        if let Some(mut h) = self.heavy.take() {
            h.append(self.hrows.drain(..)).map_err(|_| unsorted(&self.path))?;
            self.sink.run(key, &h)?;
        } else {
            self.flush_leaves(false)?;
        }
        self.gs = self.lk.len();
        Ok(())
    }

    /// Writes the pending light entries as full leaves (`all`: the remainder too, as a shorter leaf).
    fn flush_leaves(&mut self, all: bool) -> EsResult<()> {
        let mut s = 0;
        while self.lk.len() - s >= LEAF || (all && s < self.lk.len()) {
            let e = (s + LEAF).min(self.lk.len());
            self.sink.leaf(&self.lk[s..e], &self.lr[s..e])?;
            s = e;
        }
        self.lk.drain(..s);
        self.lr.drain(..s);
        Ok(())
    }

    /// Writes the remaining blocks, the directory and the trailer, and renames the file into place.
    pub fn finish(mut self) -> EsResult<()> {
        if let Some((key, _)) = self.last {
            self.end_group(key)?;
        }
        self.flush_leaves(true)?;
        let s = &mut self.sink;
        let data_end = s.written;
        s.write(&[0u8; PAD])?;
        let dir_off = s.written;
        let nb = (s.kmin.len() / 8) as u64;
        let (blocked, entries) = (s.blocked, s.blocked);
        s.pre.extend_from_slice(&blocked.to_le_bytes());
        s.off.extend_from_slice(&data_end.to_le_bytes());
        let mut crc = crc32fast::Hasher::new();
        for part in [&s.kmin, &s.kmax, &s.pre, &s.off, &s.meta] {
            crc.update(part);
        }
        for part in [&s.kmin, &s.kmax, &s.pre, &s.off, &s.meta] {
            if let Some(o) = s.out.as_mut() {
                o.write_all(part)?;
            }
            s.written += part.len() as u64;
        }
        let mut t = [0u8; TRAILER];
        t[..8].copy_from_slice(MAGIC);
        t[8] = self.kind as u8;
        t[9] = (if self.multi { F_MULTI } else { 0 }) | (if self.dup { 0 } else { F_UNIQUE });
        t[16..24].copy_from_slice(&entries.to_le_bytes());
        let rows: u64 = self.seen.iter().map(|w| w.count_ones() as u64).sum();
        t[24..32].copy_from_slice(&rows.to_le_bytes());
        t[32..40].copy_from_slice(&nb.to_le_bytes());
        t[40..48].copy_from_slice(&dir_off.to_le_bytes());
        t[48..52].copy_from_slice(&self.row_max.to_le_bytes());
        crc.update(&t[..60]);
        t[60..64].copy_from_slice(&crc.finalize().to_le_bytes());
        s.write(&t)?;
        if let Some(o) = s.out.take() {
            o.finish()?;
        }
        // (the file is fsynced by `finish`; its directory entry becomes durable with the next synced rename in
        // the directory: for a segment's file, the shard manifest that publishes the segment)
        self.storage.rename_unsynced(&self.tmp, &self.path)?;
        Ok(())
    }
}

impl Drop for VxWriter {
    fn drop(&mut self) {
        // not finished (error or abandoned): remove the temporary file
        if let Some(o) = self.sink.out.take() {
            drop(o);
            let _ = self.storage.delete(&self.tmp);
        }
    }
}

// ---------------------------------------------------------------- reader

#[derive(Clone, Copy, Debug)]
struct Layout {
    kind: VxKind,
    flags: u8,
    entries: u64,
    rows: u64,
    row_max: u32,
    nb: usize,
    kmin: usize,
    kmax: usize,
    pre: usize,
    off: usize,
    meta: usize,
}

/// Checks the container table of a run block of `n` entries.
fn check_run(b: &[u8], n: u64) -> Result<(), String> {
    if b.len() < 8 || rd32(b, 0) != COOKIE {
        return Err("run: bad cookie".into());
    }
    let nc = rd32(b, 4) as usize;
    if nc == 0 || nc > 1 << 16 {
        return Err(format!("run: {nc} containers"));
    }
    let head = 8 + 8 * nc;
    if head > b.len() {
        return Err("run: container table past the block".into());
    }
    let (mut pos, mut total, mut prev) = (head, 0u64, -1i64);
    for c in 0..nc {
        let key = rd16(b, 8 + 4 * c) as i64;
        let card = rd16(b, 10 + 4 * c) as u32 + 1;
        if key <= prev {
            return Err("run: container keys not ascending".into());
        }
        prev = key;
        if rd32(b, 8 + 4 * nc + 4 * c) as usize != pos {
            return Err("run: container offset".into());
        }
        pos += if card <= ARRAY_MAX {
            2 * card as usize
        } else {
            BITSET_BYTES
        };
        total += card as u64;
    }
    if pos != b.len() || total != n {
        return Err("run: containers do not fill the block".into());
    }
    Ok(())
}

fn parse(b: &[u8], what: &str) -> EsResult<Layout> {
    let c = |m: &str| corrupt(what, m);
    let len = b.len();
    if len < 8 + PAD + DIR_FIXED + TRAILER {
        return Err(c("file too short"));
    }
    if &b[..8] != MAGIC {
        return Err(c("bad magic"));
    }
    let t = len - TRAILER;
    if &b[t..t + 8] != MAGIC {
        return Err(c("bad trailer magic"));
    }
    let kind = match b[t + 8] {
        0 => VxKind::I64,
        1 => VxKind::F64,
        2 => VxKind::Code,
        k => return Err(corrupt(what, format!("unknown key kind {k}"))),
    };
    let flags = b[t + 9];
    if flags & !(F_MULTI | F_UNIQUE) != 0 || b[t + 10..t + 16].iter().any(|&x| x != 0) || rd64(b, t + 52) != 0 {
        return Err(c("bad trailer flags"));
    }
    let (entries, rows, nb, dir) = (rd64(b, t + 16), rd64(b, t + 24), rd64(b, t + 32), rd64(b, t + 40));
    let row_max = rd32(b, t + 48);
    let nb = usize::try_from(nb).map_err(|_| c("block count"))?;
    let dir = usize::try_from(dir).map_err(|_| c("directory offset"))?;
    let dir_end = nb
        .checked_mul(DIR_PER_BLOCK)
        .and_then(|x| x.checked_add(DIR_FIXED))
        .and_then(|x| x.checked_add(dir));
    if dir_end != Some(t) || dir < 8 + PAD {
        return Err(c("directory bounds"));
    }
    let mut crc = crc32fast::Hasher::new();
    crc.update(&b[dir..t + 60]);
    if crc.finalize() != rd32(b, t + 60) {
        return Err(c("checksum mismatch"));
    }
    let l = Layout {
        kind,
        flags,
        entries,
        rows,
        row_max,
        nb,
        kmin: dir,
        kmax: dir + 8 * nb,
        pre: dir + 16 * nb,
        off: dir + 24 * nb + 8,
        meta: dir + 32 * nb + 16,
    };
    let ix = Ix { b, l };
    if ix.pre(0) != 0 || ix.off(0) != 8 || ix.pre(nb) != entries || ix.off(nb) as u64 + PAD as u64 != dir as u64 {
        return Err(c("directory totals"));
    }
    if (nb == 0) != (entries == 0) || rows > entries || (entries == 0) != (rows == 0) {
        return Err(c("entry and row totals"));
    }
    if (flags & F_MULTI != 0) != (rows < entries) {
        return Err(c("multi flag"));
    }
    for i in 0..nb {
        let (p0, p1) = (ix.pre(i), ix.pre(i + 1));
        let (o0, o1) = (rd64(b, l.off + 8 * i), rd64(b, l.off + 8 * i + 8));
        if p1 <= p0 || o1 < o0 {
            return Err(corrupt(what, format!("block {i}: offsets")));
        }
        let (n, bytes) = (p1 - p0, o1 - o0);
        let (kmin, kmax, m) = (ix.kmin(i), ix.kmax(i), ix.meta(i));
        if kmin > kmax {
            return Err(corrupt(what, format!("block {i}: key bounds")));
        }
        let (kind, kb, rb, zero, rmin) = (
            m as u8,
            (m >> 8) as u8 as u32,
            (m >> 16) as u8 as u32,
            (m >> 24) as u8,
            (m >> 32) as u32,
        );
        if zero != 0 {
            return Err(corrupt(what, format!("block {i}: meta")));
        }
        match kind {
            KIND_LEAF => {
                let need = n <= LEAF as u64
                    && kb == bits_for((kmax as u64).wrapping_sub(kmin as u64))
                    && rb <= 32
                    && rmin <= row_max
                    && (packed_len(n as usize, kb) + packed_len(n as usize, rb)) as u64 == bytes;
                if !need {
                    return Err(corrupt(what, format!("block {i}: leaf shape")));
                }
            }
            KIND_RUN => {
                if kmin != kmax || kb != 0 || rb != 0 || rmin != 0 || n < HEAVY {
                    return Err(corrupt(what, format!("block {i}: run shape")));
                }
                let s = b
                    .get(o0 as usize..o1 as usize)
                    .ok_or_else(|| corrupt(what, format!("block {i}: bounds")))?;
                check_run(s, n).map_err(|e| corrupt(what, format!("block {i}: {e}")))?;
            }
            k => return Err(corrupt(what, format!("block {i}: kind {k}"))),
        }
        if i > 0 {
            let prev = ix.kmax(i - 1);
            let strict = kind == KIND_RUN || ix.is_run(i - 1);
            if prev > kmin || (strict && prev == kmin) {
                return Err(corrupt(what, format!("block {i}: key order")));
            }
        }
    }
    Ok(l)
}

/// A position: entry `j` of block `b`; `(nb, 0)` is the end. Normalized: `j < n(b)` unless at the end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Pos {
    b: usize,
    j: usize,
}

/// One leaf, read in place.
#[derive(Clone, Copy)]
struct Leaf<'a> {
    keys: &'a [u8],
    rows: &'a [u8],
    kb: u32,
    rb: u32,
    kmin: i64,
    rmin: u32,
    n: usize,
}

impl<'a> Leaf<'a> {
    #[inline(always)]
    fn key(&self, j: usize) -> i64 {
        (self.kmin as u64).wrapping_add(get_bits(self.keys, j, self.kb)) as i64
    }
    #[inline(always)]
    fn row(&self, j: usize) -> u32 {
        self.rmin.wrapping_add(get_bits(self.rows, j, self.rb) as u32)
    }
    /// First `j` in `from..to` with `key(j) >= x`.
    #[inline]
    fn lower(&self, x: i64, from: usize, to: usize) -> usize {
        first_true(from, to, |j| self.key(j) >= x)
    }
    /// First `j` in `from..to` with `key(j) > x`.
    #[inline]
    fn upper(&self, x: i64, from: usize, to: usize) -> usize {
        first_true(from, to, |j| self.key(j) > x)
    }
    /// First `j` in `from..to` with `(key(j), row(j)) > (k, r)`.
    #[inline]
    fn upper_kr(&self, k: i64, r: u32, from: usize, to: usize) -> usize {
        first_true(from, to, |j| (self.key(j), self.row(j)) > (k, r))
    }
    fn decode_keys(&self, out: &mut [i64]) {
        let n = self.n.min(out.len());
        if self.kb == 0 {
            out[..n].fill(self.kmin);
            return;
        }
        let (w, m, base) = (self.kb, mask(self.kb), self.kmin as u64);
        let mut bit = 0usize;
        for o in &mut out[..n] {
            let (byte, sh) = (bit >> 3, (bit & 7) as u32);
            let mut x = rd64(self.keys, byte) >> sh;
            if sh + w > 64 {
                x |= (rd8(self.keys, byte + 8) as u64) << (64 - sh);
            }
            *o = base.wrapping_add(x & m) as i64;
            bit += w as usize;
        }
    }
    /// Calls `f` with the rows of entries `j0..j1`, in entry order.
    #[inline]
    fn for_rows(&self, j0: usize, j1: usize, mut f: impl FnMut(u32)) {
        if self.rb == 0 {
            for _ in j0..j1 {
                f(self.rmin);
            }
            return;
        }
        // row_bits <= 32: a value never needs a ninth byte
        let (w, m) = (self.rb as usize, mask(self.rb));
        let mut bit = j0 * w;
        for _ in j0..j1 {
            let x = (rd64(self.rows, bit >> 3) >> (bit & 7)) & m;
            f(self.rmin.wrapping_add(x as u32));
            bit += w;
        }
    }
    fn decode_rows(&self, out: &mut [u32]) {
        let n = self.n.min(out.len());
        let mut i = 0;
        self.for_rows(0, n, |r| {
            out[i] = r;
            i += 1;
        });
    }
}

/// The validated file as a borrowed view.
#[derive(Clone, Copy)]
struct Ix<'a> {
    b: &'a [u8],
    l: Layout,
}

impl<'a> Ix<'a> {
    #[inline(always)]
    fn kmin(&self, i: usize) -> i64 {
        rd64(self.b, self.l.kmin + 8 * i) as i64
    }
    #[inline(always)]
    fn kmax(&self, i: usize) -> i64 {
        rd64(self.b, self.l.kmax + 8 * i) as i64
    }
    #[inline(always)]
    fn pre(&self, i: usize) -> u64 {
        rd64(self.b, self.l.pre + 8 * i)
    }
    #[inline(always)]
    fn off(&self, i: usize) -> usize {
        rd64(self.b, self.l.off + 8 * i) as usize
    }
    #[inline(always)]
    fn meta(&self, i: usize) -> u64 {
        rd64(self.b, self.l.meta + 8 * i)
    }
    #[inline(always)]
    fn is_run(&self, i: usize) -> bool {
        self.meta(i) as u8 == KIND_RUN
    }
    #[inline(always)]
    fn n(&self, i: usize) -> usize {
        self.pre(i + 1).saturating_sub(self.pre(i)) as usize
    }
    #[inline]
    fn leaf(&self, i: usize) -> Leaf<'a> {
        let m = self.meta(i);
        let (kb, rb) = ((m >> 8) as u8 as u32, (m >> 16) as u8 as u32);
        let n = self.n(i).min(LEAF);
        let off = self.off(i);
        let keys = self.b.get(off..).unwrap_or(&[]);
        let rows = self.b.get(off + packed_len(n, kb)..).unwrap_or(&[]);
        Leaf {
            keys,
            rows,
            kb,
            rb,
            kmin: self.kmin(i),
            rmin: (m >> 32) as u32,
            n,
        }
    }
    #[inline]
    fn run(&self, i: usize) -> RunView<'a> {
        let b = self.b.get(self.off(i)..self.off(i + 1)).unwrap_or(&[]);
        RunView {
            b,
            nc: rd32(b, 4) as usize,
            len: self.n(i) as u64,
            key: self.kmin(i),
        }
    }
    #[inline]
    fn end(&self) -> Pos {
        Pos { b: self.l.nb, j: 0 }
    }
    #[inline]
    fn norm(&self, b: usize, j: usize) -> Pos {
        if b < self.l.nb && j >= self.n(b) {
            Pos { b: b + 1, j: 0 }
        } else {
            Pos { b, j }
        }
    }
    #[inline]
    fn global(&self, p: Pos) -> u64 {
        if p.b >= self.l.nb {
            self.l.entries
        } else {
            self.pre(p.b) + p.j as u64
        }
    }
    /// The entry before `p`.
    #[inline]
    fn back(&self, p: Pos) -> Option<Pos> {
        if p.j > 0 {
            Some(Pos { b: p.b, j: p.j - 1 })
        } else if p.b > 0 {
            Some(Pos {
                b: p.b - 1,
                j: self.n(p.b - 1).saturating_sub(1),
            })
        } else {
            None
        }
    }
    #[inline]
    fn key_at(&self, p: Pos) -> i64 {
        if self.is_run(p.b) {
            self.kmin(p.b)
        } else {
            self.leaf(p.b).key(p.j)
        }
    }
    /// The first entry with key >= x.
    fn pos_lt(&self, x: i64) -> Pos {
        let b = first_true(0, self.l.nb, |i| self.kmax(i) >= x);
        if b == self.l.nb || self.is_run(b) || self.kmin(b) >= x {
            return Pos { b, j: 0 };
        }
        let lf = self.leaf(b);
        self.norm(b, lf.lower(x, 0, lf.n))
    }
    /// The first entry with key > x.
    fn pos_le(&self, x: i64) -> Pos {
        let b = first_true(0, self.l.nb, |i| self.kmax(i) > x);
        if b == self.l.nb || self.is_run(b) || self.kmin(b) > x {
            return Pos { b, j: 0 };
        }
        let lf = self.leaf(b);
        self.norm(b, lf.upper(x, 0, lf.n))
    }
    /// The position after the group of `key`, given an entry `p` of that group.
    fn group_end(&self, p: Pos, key: i64) -> Pos {
        let mut b = p.b;
        if self.is_run(b) {
            return Pos { b: b + 1, j: 0 };
        }
        let lf = self.leaf(b);
        let mut e = lf.upper(key, p.j, lf.n);
        while e >= self.n(b) {
            b += 1;
            if b >= self.l.nb || self.is_run(b) || self.kmin(b) != key {
                return Pos { b, j: 0 };
            }
            let lf = self.leaf(b);
            e = lf.upper(key, 0, lf.n);
        }
        Pos { b, j: e }
    }
    /// The first entry of the group of `key`, given an entry `p` of that group.
    fn group_start(&self, p: Pos, key: i64) -> Pos {
        if self.is_run(p.b) {
            return Pos { b: p.b, j: 0 };
        }
        let mut b = p.b;
        let mut s = self.leaf(b).lower(key, 0, p.j);
        while s == 0 && b > 0 && !self.is_run(b - 1) && self.kmax(b - 1) == key {
            b -= 1;
            let lf = self.leaf(b);
            s = lf.lower(key, 0, lf.n);
        }
        self.norm(b, s)
    }
    /// The first entry after (key, r) inside the group of `key` starting at `g0`, or the end of the group.
    fn first_after(&self, g0: Pos, key: i64, r: u32) -> Pos {
        let mut p = g0;
        loop {
            if p.b >= self.l.nb || self.is_run(p.b) || self.kmin(p.b) > key {
                return Pos { b: p.b, j: 0 };
            }
            let lf = self.leaf(p.b);
            let j = lf.upper_kr(key, r, p.j, lf.n);
            if j < lf.n {
                return Pos { b: p.b, j };
            }
            p = Pos { b: p.b + 1, j: 0 };
        }
    }
}

/// A value index, read in place (see the module documentation).
pub struct ValueIndex {
    buf: Arc<dyn Mapped>,
    l: Layout,
    path: String,
}

impl std::fmt::Debug for ValueIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValueIndex")
            .field("path", &self.path)
            .field("kind", &self.l.kind)
            .field("entries", &self.l.entries)
            .field("rows", &self.l.rows)
            .field("blocks", &self.l.nb)
            .finish()
    }
}

impl ValueIndex {
    /// Maps and validates `path`.
    pub fn open(storage: &Arc<dyn Storage>, path: &str) -> EsResult<ValueIndex> {
        let buf = storage.map(path).map_err(|e| match e {
            rdb_common::Error::Corrupt(_) | rdb_common::Error::NotFound(_) => corrupt(path, e),
            e => EsError::from(e),
        })?;
        Self::from_mapped(buf, path)
    }

    /// Validates bytes already mapped (`what` names them in errors).
    pub fn from_mapped(buf: Arc<dyn Mapped>, what: &str) -> EsResult<ValueIndex> {
        let l = parse(buf.bytes(), what)?;
        Ok(ValueIndex {
            buf,
            l,
            path: what.to_string(),
        })
    }

    #[inline]
    fn ix(&self) -> Ix<'_> {
        Ix {
            b: self.buf.bytes(),
            l: self.l,
        }
    }

    pub fn kind(&self) -> VxKind {
        self.l.kind
    }
    /// Distinct (key, row) pairs.
    pub fn entries(&self) -> u64 {
        self.l.entries
    }
    /// Distinct rows with at least one entry.
    pub fn row_count(&self) -> u64 {
        self.l.rows
    }
    /// Some row has two or more entries.
    pub fn multi(&self) -> bool {
        self.l.flags & F_MULTI != 0
    }
    /// The writer saw no repeated (key, row) pair: per key, entries = values = rows.
    pub fn keys_unique_per_row(&self) -> bool {
        self.l.flags & F_UNIQUE != 0
    }
    /// Size of the file.
    pub fn bytes(&self) -> usize {
        self.buf.bytes().len()
    }
    pub fn min(&self) -> Option<i64> {
        (self.l.nb > 0).then(|| self.ix().kmin(0))
    }
    pub fn max(&self) -> Option<i64> {
        (self.l.nb > 0).then(|| self.ix().kmax(self.l.nb - 1))
    }

    /// Entries with a key below `x`.
    pub fn rank(&self, x: i64) -> u64 {
        let ix = self.ix();
        ix.global(ix.pos_lt(x))
    }

    /// Entries with lo <= key <= hi (`None`: unbounded). O(log blocks) + two in-leaf binary searches.
    pub fn count(&self, lo: Option<i64>, hi: Option<i64>) -> u64 {
        let ix = self.ix();
        // bounds outside the keys of the index: no search
        if self.l.nb == 0 {
            return 0;
        }
        let (kmin, kmax) = (ix.kmin(0), ix.kmax(self.l.nb - 1));
        if lo.is_some_and(|x| x > kmax) || hi.is_some_and(|x| x < kmin) {
            return 0;
        }
        let a = match lo {
            Some(x) if x > kmin => ix.global(ix.pos_lt(x)),
            _ => 0,
        };
        let z = match hi {
            Some(x) if x < kmax => ix.global(ix.pos_le(x)),
            _ => self.l.entries,
        };
        z.saturating_sub(a)
    }

    /// Adds to `out` the rows of the entries with lo <= key <= hi. Runs are added container-wise; leaf rows are
    /// unpacked and added through a dense bitset or sorted batches.
    pub fn rows(&self, lo: Option<i64>, hi: Option<i64>, out: &mut RoaringBitmap) -> EsResult<()> {
        let ix = self.ix();
        let (lo, hi) = (lo.unwrap_or(i64::MIN), hi.unwrap_or(i64::MAX));
        if lo > hi || self.l.nb == 0 {
            return Ok(());
        }
        let (s, e) = (ix.pos_lt(lo), ix.pos_le(hi));
        if ix.global(s) >= ix.global(e) {
            return Ok(());
        }
        let last = if e.j == 0 { e.b } else { e.b + 1 };
        let span = |b: usize| (if b == s.b { s.j } else { 0 }, if b == e.b { e.j } else { ix.n(b) });
        let (mut leaf_n, mut runs) = (0u64, 0u64);
        for b in s.b..last {
            if ix.is_run(b) {
                runs += 1;
            } else {
                let (j0, j1) = span(b);
                leaf_n += (j1 - j0) as u64;
            }
        }
        // a dense bitset when it is small against the entries it receives; runs go into it too when there are
        // several (one run alone is cheapest as its own containers)
        let total = ix.global(e) - ix.global(s);
        let dense_len = (self.l.row_max as u64 / 64 + 1) * 8;
        let dense = self.l.row_max < 1 << 31
            && if runs > 1 {
                dense_len <= total * DENSE_BYTES_PER_RUN_ENTRY
            } else {
                leaf_n > 0 && dense_len <= leaf_n * DENSE_BYTES_PER_ENTRY
            };
        let mut acc = if dense {
            Acc::Dense(vec![0u8; dense_len as usize])
        } else {
            Acc::Sparse(Vec::with_capacity((leaf_n as usize).min(SPARSE_CHUNK)))
        };
        for b in s.b..last {
            crate::util::paced(1 + ix.n(b) / 8);
            if ix.is_run(b) {
                match &mut acc {
                    Acc::Dense(d) if runs > 1 => ix.run(b).or_dense(d),
                    _ => ix.run(b).or_into(out).map_err(|e| corrupt(&self.path, e))?,
                }
                continue;
            }
            let (j0, j1) = span(b);
            let lf = ix.leaf(b);
            match &mut acc {
                // clustered rows (4 or more per 64-row word on average) are gathered per word; scattered rows
                // are set one by one (no branch that mispredicts on every row)
                Acc::Dense(d) if (lf.n as u64) << 4 >= 1u64 << lf.rb => {
                    let mut w = Words::new(d);
                    lf.for_rows(j0, j1, |r| w.set(r));
                }
                Acc::Dense(d) => lf.for_rows(j0, j1, |r| set_bit(d, r)),
                Acc::Sparse(v) => {
                    if v.len() + (j1 - j0) > SPARSE_CHUNK {
                        flush_sorted(v, out);
                    }
                    lf.for_rows(j0, j1, |r| v.push(r));
                }
            }
        }
        match acc {
            Acc::Dense(d) => or_dense(&d, out),
            Acc::Sparse(mut v) => flush_sorted(&mut v, out),
        }
        Ok(())
    }

    /// [`ValueIndex::rows`] of many disjoint key intervals at once (a long `terms` list): the rows gathered
    /// into one accumulator and added to `out` once, instead of one union with `out` per interval.
    pub fn rows_many(&self, ivs: &[(i64, i64)], out: &mut RoaringBitmap) -> EsResult<()> {
        if ivs.len() <= 4 || self.l.nb == 0 {
            for &(a, b) in ivs {
                self.rows(Some(a), Some(b), out)?;
            }
            return Ok(());
        }
        let ix = self.ix();
        let dense_len = (self.l.row_max as u64 / 64 + 1) * 8;
        let mut acc = if self.l.row_max < 1 << 31 && dense_len <= ivs.len() as u64 * DENSE_BYTES_PER_ENTRY {
            Acc::Dense(vec![0u8; dense_len as usize])
        } else {
            Acc::Sparse(Vec::new())
        };
        for &(lo, hi) in ivs {
            if lo > hi {
                continue;
            }
            let (s, e) = (ix.pos_lt(lo), ix.pos_le(hi));
            if ix.global(s) >= ix.global(e) {
                continue;
            }
            let last = if e.j == 0 { e.b } else { e.b + 1 };
            for b in s.b..last {
                crate::util::paced(1 + ix.n(b) / 8);
                if ix.is_run(b) {
                    match &mut acc {
                        Acc::Dense(d) => ix.run(b).or_dense(d),
                        Acc::Sparse(_) => ix.run(b).or_into(out).map_err(|e| corrupt(&self.path, e))?,
                    }
                    continue;
                }
                let j0 = if b == s.b { s.j } else { 0 };
                let j1 = if b == e.b { e.j } else { ix.n(b) };
                let lf = ix.leaf(b);
                match &mut acc {
                    Acc::Dense(d) => lf.for_rows(j0, j1, |r| set_bit(d, r)),
                    Acc::Sparse(v) => {
                        if v.len() + (j1 - j0) > SPARSE_CHUNK {
                            flush_sorted(v, out);
                        }
                        lf.for_rows(j0, j1, |r| v.push(r));
                    }
                }
            }
        }
        match acc {
            Acc::Dense(d) => or_dense(&d, out),
            Acc::Sparse(mut v) => flush_sorted(&mut v, out),
        }
        Ok(())
    }

    /// The rows of the entries in the key intervals `ivs` (disjoint) and the rows `extra`, gathered in a dense
    /// bitset of the segment's rows and added to `out` once: for many entries whose rows are scattered over the
    /// segment (keys that do not follow rows), where sorted batches would cost a sort.
    pub fn rows_dense(&self, ivs: &[(i64, i64)], extra: &[u32], out: &mut RoaringBitmap) -> EsResult<()> {
        let d = self.rows_bytes(ivs, extra, 0);
        or_dense(&d, out);
        Ok(())
    }

    /// [`ValueIndex::rows_dense`] as the dense bitset itself (bit `r % 8` of byte `r / 8`), of at least
    /// `rows` rows.
    pub fn rows_bytes(&self, ivs: &[(i64, i64)], extra: &[u32], rows: u32) -> Vec<u8> {
        let ix = self.ix();
        let top = extra.iter().copied().max().unwrap_or(0).max(self.l.row_max).max(rows) as u64;
        let mut d = vec![0u8; ((top / 64 + 1) * 8) as usize];
        for &(lo, hi) in ivs {
            if lo > hi || self.l.nb == 0 {
                continue;
            }
            let (s, e) = (ix.pos_lt(lo), ix.pos_le(hi));
            if ix.global(s) >= ix.global(e) {
                continue;
            }
            let last = if e.j == 0 { e.b } else { e.b + 1 };
            for b in s.b..last {
                crate::util::paced(1 + ix.n(b) / 8);
                if ix.is_run(b) {
                    ix.run(b).or_dense(&mut d);
                    continue;
                }
                let j0 = if b == s.b { s.j } else { 0 };
                let j1 = if b == e.b { e.j } else { ix.n(b) };
                ix.leaf(b).for_rows(j0, j1, |r| set_bit(&mut d, r));
            }
        }
        for &r in extra {
            set_bit(&mut d, r);
        }
        d
    }

    /// Calls `f(key, row)` for every entry with lo <= key <= hi, in (key, row) order.
    pub fn for_each(&self, lo: i64, hi: i64, mut f: impl FnMut(i64, u32)) {
        let ix = self.ix();
        if lo > hi || self.l.nb == 0 {
            return;
        }
        let (s, e) = (ix.pos_lt(lo), ix.pos_le(hi));
        if ix.global(s) >= ix.global(e) {
            return;
        }
        let last = if e.j == 0 { e.b } else { e.b + 1 };
        for b in s.b..last {
            crate::util::paced(1 + ix.n(b));
            if ix.is_run(b) {
                let k = ix.kmin(b);
                for r in ix.run(b).iter() {
                    f(k, r);
                }
                continue;
            }
            let j0 = if b == s.b { s.j } else { 0 };
            let j1 = if b == e.b { e.j } else { ix.n(b) };
            let lf = ix.leaf(b);
            let mut j = j0;
            lf.for_rows(j0, j1, |r| {
                f(lf.key(j), r);
                j += 1;
            });
        }
    }

    /// Blocks of the index (leaves and runs).
    pub fn blocks(&self) -> usize {
        self.l.nb
    }

    /// Calls `f(key, entries)` for the keys of block `b` in order (a key may come several times).
    pub fn block_keys(&self, b: usize, mut f: impl FnMut(i64, u64)) {
        let ix = self.ix();
        if ix.is_run(b) {
            return f(ix.kmin(b), ix.n(b) as u64);
        }
        let lf = ix.leaf(b);
        (0..lf.n).for_each(|j| f(lf.key(j), 1));
    }

    /// The entries with lo <= key <= hi: the blocks that are whole in the range (`whole`), and the keys of the
    /// others (`part(key, entries)`). For totals over a range that are known by block.
    pub fn split_range(
        &self,
        lo: i64,
        hi: i64,
        mut whole: impl FnMut(std::ops::Range<usize>),
        mut part: impl FnMut(i64, u64),
    ) {
        let ix = self.ix();
        if lo > hi || self.l.nb == 0 {
            return;
        }
        let (s, e) = (ix.pos_lt(lo), ix.pos_le(hi));
        if ix.global(s) >= ix.global(e) {
            return;
        }
        let mut keys = |b: usize, j0: usize, j1: usize| {
            let lf = ix.leaf(b);
            (j0..j1).for_each(|j| part(lf.key(j), 1));
        };
        if s.b == e.b {
            return keys(s.b, s.j, e.j);
        }
        let mut first = s.b;
        if s.j > 0 {
            keys(s.b, s.j, ix.n(s.b));
            first += 1;
        }
        if first < e.b {
            whole(first..e.b);
        }
        if e.j > 0 {
            keys(e.b, 0, e.j);
        }
    }

    /// The run of `key`, when the key is heavy (has at least `HEAVY` entries).
    pub fn run(&self, key: i64) -> Option<RunView<'_>> {
        let ix = self.ix();
        let b = first_true(0, self.l.nb, |i| ix.kmax(i) >= key);
        (b < self.l.nb && ix.is_run(b) && ix.kmin(b) == key).then(|| ix.run(b))
    }

    /// A walk over the groups of equal key, ascending or descending; rows ascend within a group either way.
    pub fn cursor(&self, desc: bool) -> VxCursor<'_> {
        let ix = self.ix();
        VxCursor {
            ix,
            desc,
            pos: if desc { ix.end() } else { Pos { b: 0, j: 0 } },
            pending: None,
            fresh: false,
            buf: LeafBuf::new(),
        }
    }

    /// [`keys`](Self::keys) from the first key `>= lo` on.
    pub fn keys_from(&self, lo: i64) -> KeyCounts<'_> {
        let ix = self.ix();
        KeyCounts {
            pos: if self.l.nb == 0 {
                Pos { b: 0, j: 0 }
            } else {
                ix.pos_lt(lo)
            },
            ix,
            buf: LeafBuf::new(),
        }
    }
    /// (key, entries) per distinct key, ascending.
    pub fn keys(&self) -> KeyCounts<'_> {
        KeyCounts {
            ix: self.ix(),
            pos: Pos { b: 0, j: 0 },
            buf: LeafBuf::new(),
        }
    }
}

#[inline(always)]
fn set_bit(d: &mut [u8], r: u32) {
    if let Some(x) = d.get_mut((r >> 3) as usize) {
        *x |= 1 << (r & 7);
    }
}

/// Sets bits of an LSB-first byte bitset whose length is a multiple of 8, a 64-bit word at a time: rows that
/// fall in one word (clustered rows) are gathered in a register instead of a load-or-store chain on one byte.
struct Words<'d> {
    d: &'d mut [u8],
    w: usize,
    acc: u64,
}

impl<'d> Words<'d> {
    #[inline]
    fn new(d: &'d mut [u8]) -> Words<'d> {
        Words { d, w: 0, acc: 0 }
    }
    #[inline(always)]
    fn set(&mut self, r: u32) {
        let w = (r >> 6) as usize;
        if w != self.w {
            self.flush();
            self.w = w;
        }
        self.acc |= 1 << (r & 63);
    }
    #[inline]
    fn flush(&mut self) {
        if self.acc != 0 {
            if let Some(s) = self.d.get_mut(8 * self.w..).and_then(|s| s.first_chunk_mut::<8>()) {
                *s = (u64::from_le_bytes(*s) | self.acc).to_le_bytes();
            }
            self.acc = 0;
        }
    }
}

impl Drop for Words<'_> {
    fn drop(&mut self) {
        self.flush();
    }
}

enum Acc {
    Dense(Vec<u8>),
    Sparse(Vec<u32>),
}

/// `out |=` the rows whose bits are set in the LSB-first bitset `d` (one 8 KB window per container). A window of
/// exactly 4096 rows is added through its values: `from_lsb0_bytes` would make it a bitset container, which the
/// Roaring invariant (arrays up to 4096 values) and `RoaringBitmap`'s equality do not expect.
fn or_dense(d: &[u8], out: &mut RoaringBitmap) {
    for (w, chunk) in d.chunks(BITSET_BYTES).enumerate() {
        let base = (w as u32) << 16;
        let words = chunk.chunks_exact(8);
        let tail: u32 = words.remainder().iter().map(|x| x.count_ones()).sum();
        let n = tail + words.map(|c| rd64(c, 0).count_ones()).sum::<u32>();
        if n == 0 {
            continue;
        }
        if n == ARRAY_MAX {
            let it = chunk.iter().enumerate().flat_map(|(i, &x)| {
                (0..8u32)
                    .filter(move |b| x >> b & 1 == 1)
                    .map(move |b| base | (i as u32 * 8 + b))
            });
            if let Ok(b) = RoaringBitmap::from_sorted_iter(it) {
                *out |= b;
            }
        } else {
            *out |= RoaringBitmap::from_lsb0_bytes(base, chunk);
        }
    }
}

fn flush_sorted(v: &mut Vec<u32>, out: &mut RoaringBitmap) {
    if v.is_empty() {
        return;
    }
    v.sort_unstable();
    v.dedup();
    if let Ok(b) = RoaringBitmap::from_sorted_iter(v.iter().copied()) {
        *out |= b;
    }
    v.clear();
}

// ---------------------------------------------------------------- runs

/// The rows of a heavy key, read in place (Roaring portable format, see the module documentation).
#[derive(Clone, Copy)]
pub struct RunView<'a> {
    b: &'a [u8],
    nc: usize,
    len: u64,
    key: i64,
}

impl<'a> RunView<'a> {
    pub fn key(&self) -> i64 {
        self.key
    }
    pub fn len(&self) -> u64 {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
    #[inline(always)]
    fn ckey(&self, c: usize) -> u32 {
        rd16(self.b, 8 + 4 * c) as u32
    }
    #[inline(always)]
    fn card(&self, c: usize) -> u32 {
        rd16(self.b, 10 + 4 * c) as u32 + 1
    }
    #[inline(always)]
    fn coff(&self, c: usize) -> usize {
        rd32(self.b, 8 + 4 * self.nc + 4 * c) as usize
    }
    /// The first container whose key is >= `hi`.
    #[inline]
    fn find(&self, hi: u32) -> usize {
        first_true(0, self.nc, |c| self.ckey(c) >= hi)
    }
    /// The first index in the array container `c` whose value is >= `lo`.
    #[inline]
    fn arr_lower(&self, c: usize, lo: u32) -> usize {
        let off = self.coff(c);
        first_true(0, self.card(c) as usize, |i| rd16(self.b, off + 2 * i) as u32 >= lo)
    }

    /// O(log containers + log container) for arrays, O(log containers) for bitsets.
    #[inline]
    pub fn contains(&self, row: u32) -> bool {
        let c = self.find(row >> 16);
        if c >= self.nc || self.ckey(c) != row >> 16 {
            return false;
        }
        let lo = row & 0xffff;
        if self.card(c) <= ARRAY_MAX {
            let i = self.arr_lower(c, lo);
            i < self.card(c) as usize && rd16(self.b, self.coff(c) + 2 * i) as u32 == lo
        } else {
            rd8(self.b, self.coff(c) + (lo >> 3) as usize) >> (lo & 7) & 1 == 1
        }
    }

    pub fn min(&self) -> Option<u32> {
        self.iter().next()
    }

    pub fn max(&self) -> Option<u32> {
        let c = self.nc.checked_sub(1)?;
        let hi = self.ckey(c) << 16;
        let off = self.coff(c);
        if self.card(c) <= ARRAY_MAX {
            Some(hi | rd16(self.b, off + 2 * (self.card(c) as usize - 1)) as u32)
        } else {
            (0..1024).rev().find_map(|w| {
                let x = rd64(self.b, off + 8 * w);
                (x != 0).then(|| hi | (w as u32 * 64 + 63 - x.leading_zeros()))
            })
        }
    }

    /// Rows <= `row`.
    fn rank(&self, row: u32) -> u64 {
        let c = self.find(row >> 16);
        let mut n: u64 = (0..c).map(|i| self.card(i) as u64).sum();
        if c < self.nc && self.ckey(c) == row >> 16 {
            let lo = row & 0xffff;
            if self.card(c) <= ARRAY_MAX {
                n += self.arr_lower(c, lo + 1) as u64;
            } else {
                let off = self.coff(c);
                let w = (lo / 64) as usize;
                n += (0..w)
                    .map(|i| rd64(self.b, off + 8 * i).count_ones() as u64)
                    .sum::<u64>();
                n += (rd64(self.b, off + 8 * w) & mask(lo % 64 + 1)).count_ones() as u64;
            }
        }
        n
    }

    /// All rows, ascending.
    pub fn iter(&self) -> RunIter<'a> {
        self.iter_after(None)
    }

    /// The rows > `after` (all rows for `None`), ascending.
    pub fn iter_after(&self, after: Option<u32>) -> RunIter<'a> {
        let mut it = RunIter {
            run: *self,
            c: 0,
            hi: 0,
            data: &[],
            bits: false,
            i: 0,
            end: 0,
            word: 0,
            left: self.len,
        };
        let start = match after {
            None => 0u64,
            Some(r) => r as u64 + 1,
        };
        if start > u32::MAX as u64 || self.nc == 0 {
            it.c = self.nc;
            it.left = 0;
            return it;
        }
        let start = start as u32;
        if after.is_some() {
            it.left = self.len.saturating_sub(self.rank(start - 1));
        }
        let c = self.find(start >> 16);
        if c >= self.nc {
            it.c = self.nc;
            it.left = 0;
            return it;
        }
        let lo = if self.ckey(c) == start >> 16 { start & 0xffff } else { 0 };
        it.load(c, lo);
        it
    }

    /// Bitmap of the containers `c0..c1`, by bulk copies (checked by `deserialize_from`).
    fn containers(&self, c0: usize, c1: usize) -> Result<RoaringBitmap, String> {
        if c0 >= c1 {
            return Ok(RoaringBitmap::new());
        }
        let k = c1 - c0;
        let mut head = [0u8; 8];
        head[..4].copy_from_slice(&COOKIE.to_le_bytes());
        head[4..].copy_from_slice(&(k as u32).to_le_bytes());
        let desc = self.b.get(8 + 4 * c0..8 + 4 * c1).ok_or("run: container table")?;
        let end = if c1 >= self.nc { self.b.len() } else { self.coff(c1) };
        let data = self.b.get(self.coff(c0)..end).ok_or("run: container data")?;
        // the reader skips the offsets: zeros stand in for them
        let r = (&head[..])
            .chain(desc)
            .chain(std::io::repeat(0).take(4 * k as u64))
            .chain(data);
        RoaringBitmap::deserialize_from(r).map_err(|e| format!("run: {e}"))
    }

    /// The rows as a bitmap.
    pub fn to_bitmap(self) -> Result<RoaringBitmap, String> {
        self.containers(0, self.nc)
    }

    /// Sets the bits of the rows in the LSB-first bitset `d`, container-wise (bits past `d` are dropped).
    fn or_dense(&self, d: &mut [u8]) {
        for c in 0..self.nc {
            let base = (self.ckey(c) as usize) << 13;
            let Some(win) = d.get_mut(base..) else { break };
            let off = self.coff(c);
            let card = self.card(c);
            if card <= ARRAY_MAX {
                let arr = self.b.get(off..off + 2 * card as usize).unwrap_or(&[]);
                for v in arr.chunks_exact(2) {
                    set_bit(win, u16::from_le_bytes([v[0], v[1]]) as u32);
                }
            } else {
                let bits = self.b.get(off..off + BITSET_BYTES).unwrap_or(&[]);
                for (x, y) in win.iter_mut().zip(bits) {
                    *x |= y;
                }
            }
        }
    }

    /// `out |= rows`, container-wise.
    pub fn or_into(&self, out: &mut RoaringBitmap) -> Result<(), String> {
        *out |= self.containers(0, self.nc)?;
        Ok(())
    }

    /// `out &= rows`: per row lookups when `out` is much smaller than the run, else container-wise over the
    /// containers that `out` spans.
    pub fn and_into(&self, out: &mut RoaringBitmap) -> Result<(), String> {
        let (Some(lo), Some(hi)) = (out.min(), out.max()) else {
            return Ok(());
        };
        let c0 = self.find(lo >> 16);
        let c1 = first_true(c0, self.nc, |c| self.ckey(c) > hi >> 16);
        // (a container is put together in the time of about a hundred lookups: rows that lie close to each other are met there)
        if out.len() * 32 < self.len && out.len() < 128 * (c1 - c0) as u64 {
            let kept = RoaringBitmap::from_sorted_iter(out.iter().filter(|&r| self.contains(r)));
            *out = kept.unwrap_or_default();
            return Ok(());
        }
        *out &= self.containers(c0, c1)?;
        Ok(())
    }
}

/// Rows of a run, ascending.
pub struct RunIter<'a> {
    run: RunView<'a>,
    c: usize,
    hi: u32,
    data: &'a [u8],
    bits: bool,
    /// array: index of the next value; bitset: index of the current word
    i: usize,
    end: usize,
    word: u64,
    left: u64,
}

impl<'a> RunIter<'a> {
    #[inline]
    fn load(&mut self, c: usize, lo: u32) {
        self.c = c;
        self.hi = self.run.ckey(c) << 16;
        let card = self.run.card(c);
        self.data = self.run.b.get(self.run.coff(c)..).unwrap_or(&[]);
        if card <= ARRAY_MAX {
            self.bits = false;
            self.i = if lo == 0 { 0 } else { self.run.arr_lower(c, lo) };
            self.end = card as usize;
        } else {
            self.bits = true;
            self.i = (lo / 64) as usize;
            self.word = rd64(self.data, 8 * self.i) & !mask(lo % 64);
        }
    }
}

impl Iterator for RunIter<'_> {
    type Item = u32;
    #[inline]
    fn next(&mut self) -> Option<u32> {
        loop {
            if self.c >= self.run.nc {
                return None;
            }
            if self.bits {
                if self.word != 0 {
                    let t = self.word.trailing_zeros();
                    self.word &= self.word - 1;
                    self.left = self.left.saturating_sub(1);
                    return Some(self.hi | (self.i as u32 * 64 + t));
                }
                self.i += 1;
                if self.i < 1024 {
                    self.word = rd64(self.data, 8 * self.i);
                    continue;
                }
            } else if self.i < self.end {
                let v = rd16(self.data, 2 * self.i) as u32;
                self.i += 1;
                self.left = self.left.saturating_sub(1);
                return Some(self.hi | v);
            }
            self.c += 1;
            if self.c >= self.run.nc {
                return None;
            }
            self.load(self.c, 0);
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (0, Some(self.left as usize))
    }
}

// ---------------------------------------------------------------- cursor and key counts

struct LeafBuf {
    b: usize,
    keys_of: usize,
    n: usize,
    keys: [i64; LEAF],
    rows: [u32; LEAF],
}

impl LeafBuf {
    fn new() -> Box<LeafBuf> {
        Box::new(LeafBuf {
            b: usize::MAX,
            keys_of: usize::MAX,
            n: 0,
            keys: [0; LEAF],
            rows: [0; LEAF],
        })
    }
    #[inline]
    fn load_keys(&mut self, ix: &Ix<'_>, b: usize) {
        if self.keys_of != b {
            let lf = ix.leaf(b);
            lf.decode_keys(&mut self.keys);
            self.n = lf.n;
            self.keys_of = b;
        }
    }
    #[inline]
    fn load(&mut self, ix: &Ix<'_>, b: usize) {
        if self.b != b {
            self.load_keys(ix, b);
            ix.leaf(b).decode_rows(&mut self.rows);
            self.b = b;
        }
    }
}

/// Rows of leaf entries spanning several leaves, ascending.
pub struct Span<'a> {
    ix: Ix<'a>,
    leaf: Leaf<'a>,
    b: usize,
    j: usize,
    left: u64,
}

impl<'a> Span<'a> {
    fn new(ix: Ix<'a>, from: Pos, to: Pos) -> Span<'a> {
        let left = ix.global(to).saturating_sub(ix.global(from));
        let leaf = if from.b < ix.l.nb { ix.leaf(from.b) } else { ix.leaf(0) };
        Span {
            ix,
            leaf,
            b: from.b,
            j: from.j,
            left,
        }
    }
}

impl Iterator for Span<'_> {
    type Item = u32;
    #[inline]
    fn next(&mut self) -> Option<u32> {
        if self.left == 0 {
            return None;
        }
        if self.j >= self.leaf.n {
            self.b += 1;
            self.j = 0;
            if self.b >= self.ix.l.nb {
                self.left = 0;
                return None;
            }
            self.leaf = self.ix.leaf(self.b);
        }
        let r = self.leaf.row(self.j);
        self.j += 1;
        self.left -= 1;
        Some(r)
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.left as usize, Some(self.left as usize))
    }
}

/// The rows of one group of the cursor, ascending.
pub enum Rows<'c> {
    /// inside one decoded leaf
    Slice(std::slice::Iter<'c, u32>),
    /// a heavy key
    Run(RunIter<'c>),
    /// a key across leaves
    Span(Span<'c>),
}

impl Rows<'_> {
    /// Rows left in the group.
    pub fn len(&self) -> u64 {
        match self {
            Rows::Slice(s) => s.len() as u64,
            Rows::Run(r) => r.left,
            Rows::Span(s) => s.left,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Iterator for Rows<'_> {
    type Item = u32;
    #[inline]
    fn next(&mut self) -> Option<u32> {
        match self {
            Rows::Slice(s) => s.next().copied(),
            Rows::Run(r) => r.next(),
            Rows::Span(s) => s.next(),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.len() as usize;
        (n, Some(n))
    }
}

enum Pending {
    Run { b: usize, after: u32 },
    Span { key: i64, from: Pos, to: Pos },
}

/// Groups of equal key in key order (ascending or descending); within a group rows ascend in both directions
/// (the Elasticsearch tie order).
pub struct VxCursor<'a> {
    ix: Ix<'a>,
    desc: bool,
    /// ascending: the next entry; descending: the end (exclusive) of what is left
    pos: Pos,
    /// a partial group left by `seek` with `after_row`, emitted first
    pending: Option<Pending>,
    /// the first group after a `seek` is read by random access (no leaf decode for a one-group read)
    fresh: bool,
    buf: Box<LeafBuf>,
}

impl<'a> VxCursor<'a> {
    pub fn desc(&self) -> bool {
        self.desc
    }

    /// Positions the cursor for `search_after`. `after_row: None`: the next group is the first whose key is
    /// at or after `key` (ascending: key >= `key`; descending: key <= `key`). `Some(r)`: the entries after
    /// (key, r) in the sort order, that is first the rows of `key` itself that are greater than `r` (if any),
    /// then the keys after `key`. Rows never exceed `u32::MAX - 1`, so `Some(u32::MAX)` skips `key` entirely.
    /// O(log).
    pub fn seek(&mut self, key: i64, after_row: Option<u32>) {
        let ix = self.ix;
        self.pending = None;
        self.fresh = true;
        let Some(r) = after_row else {
            self.pos = if self.desc { ix.pos_le(key) } else { ix.pos_lt(key) };
            return;
        };
        let g0 = ix.pos_lt(key);
        if g0.b >= ix.l.nb || ix.key_at(g0) != key {
            self.pos = g0;
            return;
        }
        if ix.is_run(g0.b) {
            let run = ix.run(g0.b);
            if run.max().is_some_and(|m| m > r) {
                self.pending = Some(Pending::Run { b: g0.b, after: r });
            }
            self.pos = if self.desc { g0 } else { Pos { b: g0.b + 1, j: 0 } };
            return;
        }
        let s = ix.first_after(g0, key, r);
        if self.desc {
            let e = ix.group_end(g0, key);
            if ix.global(s) < ix.global(e) {
                self.pending = Some(Pending::Span { key, from: s, to: e });
            }
            self.pos = g0;
        } else {
            self.pos = s;
        }
    }

    /// The next group: its key and its rows (ascending).
    pub fn next_group(&mut self) -> Option<(i64, Rows<'_>)> {
        let ix = self.ix;
        if let Some(p) = self.pending.take() {
            return Some(match p {
                Pending::Run { b, after } => (ix.kmin(b), Rows::Run(ix.run(b).iter_after(Some(after)))),
                Pending::Span { key, from, to } => (key, Rows::Span(Span::new(ix, from, to))),
            });
        }
        if self.desc {
            self.next_desc()
        } else {
            self.next_asc()
        }
    }

    fn next_asc(&mut self) -> Option<(i64, Rows<'_>)> {
        let ix = self.ix;
        let Pos { b, j } = self.pos;
        if b >= ix.l.nb {
            return None;
        }
        if ix.is_run(b) {
            self.pos = Pos { b: b + 1, j: 0 };
            let run = ix.run(b);
            return Some((run.key, Rows::Run(run.iter())));
        }
        if std::mem::take(&mut self.fresh) && self.buf.b != b {
            let key = ix.leaf(b).key(j);
            let end = ix.group_end(Pos { b, j }, key);
            self.pos = end;
            return Some((key, Rows::Span(Span::new(ix, Pos { b, j }, end))));
        }
        self.buf.load(&ix, b);
        let n = self.buf.n;
        let key = self.buf.keys[j];
        let mut e = j + 1;
        while e < n && self.buf.keys[e] == key {
            e += 1;
        }
        if e < n || !(b + 1 < ix.l.nb && !ix.is_run(b + 1) && ix.kmin(b + 1) == key) {
            self.pos = ix.norm(b, e);
            return Some((key, Rows::Slice(self.buf.rows[j..e].iter())));
        }
        let end = ix.group_end(Pos { b: b + 1, j: 0 }, key);
        self.pos = end;
        Some((key, Rows::Span(Span::new(ix, Pos { b, j }, end))))
    }

    fn next_desc(&mut self) -> Option<(i64, Rows<'_>)> {
        let ix = self.ix;
        let Pos { b, j } = ix.back(self.pos)?;
        if ix.is_run(b) {
            self.pos = Pos { b, j: 0 };
            let run = ix.run(b);
            return Some((run.key, Rows::Run(run.iter())));
        }
        if std::mem::take(&mut self.fresh) && self.buf.b != b {
            let key = ix.leaf(b).key(j);
            let start = ix.group_start(Pos { b, j }, key);
            self.pos = start;
            return Some((key, Rows::Span(Span::new(ix, start, ix.norm(b, j + 1)))));
        }
        self.buf.load(&ix, b);
        let key = self.buf.keys[j];
        let mut s = j;
        while s > 0 && self.buf.keys[s - 1] == key {
            s -= 1;
        }
        if s > 0 || !(b > 0 && !ix.is_run(b - 1) && ix.kmax(b - 1) == key) {
            self.pos = Pos { b, j: s };
            return Some((key, Rows::Slice(self.buf.rows[s..=j].iter())));
        }
        let start = ix.group_start(Pos { b, j: 0 }, key);
        self.pos = start;
        Some((key, Rows::Span(Span::new(ix, start, ix.norm(b, j + 1)))))
    }
}

/// (key, entries) per distinct key, ascending; runs are counted from the directory without reading their rows.
pub struct KeyCounts<'a> {
    ix: Ix<'a>,
    pos: Pos,
    buf: Box<LeafBuf>,
}

impl Iterator for KeyCounts<'_> {
    type Item = (i64, u64);
    fn next(&mut self) -> Option<(i64, u64)> {
        let ix = self.ix;
        let Pos { b, j } = self.pos;
        if b >= ix.l.nb {
            return None;
        }
        if ix.is_run(b) {
            self.pos = Pos { b: b + 1, j: 0 };
            return Some((ix.kmin(b), ix.n(b) as u64));
        }
        let n = ix.n(b);
        let (key, e) = if ix.leaf(b).kb == 0 {
            (ix.kmin(b), n)
        } else {
            self.buf.load_keys(&ix, b);
            let key = self.buf.keys[j];
            let mut e = j + 1;
            while e < n && self.buf.keys[e] == key {
                e += 1;
            }
            (key, e)
        };
        let from = ix.global(self.pos);
        let end = if e < n || !(b + 1 < ix.l.nb && !ix.is_run(b + 1) && ix.kmin(b + 1) == key) {
            ix.norm(b, e)
        } else {
            ix.group_end(Pos { b: b + 1, j: 0 }, key)
        };
        self.pos = end;
        Some((key, ix.global(end) - from))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rdb_format::storage::MemStorage;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
    }

    fn mem() -> Arc<dyn Storage> {
        Arc::new(MemStorage::new())
    }

    fn write(st: &Arc<dyn Storage>, path: &str, pairs: &[(i64, u32)]) -> ValueIndex {
        let mut w = VxWriter::new(st, path, VxKind::I64).unwrap();
        for &(k, r) in pairs {
            w.push(k, r).unwrap();
        }
        w.finish().unwrap();
        ValueIndex::open(st, path).unwrap()
    }

    type Groups = Vec<(i64, Vec<u32>)>;

    fn pp(m: &[(i64, u32)], f: impl Fn(&(i64, u32)) -> bool) -> usize {
        m.partition_point(f)
    }

    /// Groups the model yields after a seek (or from the start), at most `limit`.
    fn model_groups(m: &[(i64, u32)], desc: bool, seek: Option<(i64, Option<u32>)>, limit: usize) -> Groups {
        let mut out: Groups = Vec::new();
        if !desc {
            let mut i = match seek {
                None => 0,
                Some((k, None)) => pp(m, |e| e.0 < k),
                Some((k, Some(a))) => pp(m, |e| *e <= (k, a)),
            };
            while i < m.len() && out.len() < limit {
                let key = m[i].0;
                let e = i + pp(&m[i..], |x| x.0 <= key);
                out.push((key, m[i..e].iter().map(|x| x.1).collect()));
                i = e;
            }
            return out;
        }
        let mut end = match seek {
            None => m.len(),
            Some((k, None)) => pp(m, |e| e.0 <= k),
            Some((k, Some(a))) => {
                let (g0, s, g1) = (pp(m, |e| e.0 < k), pp(m, |e| *e <= (k, a)), pp(m, |e| e.0 <= k));
                if s < g1 {
                    out.push((k, m[s..g1].iter().map(|x| x.1).collect()));
                }
                g0
            }
        };
        while end > 0 && out.len() < limit {
            let key = m[end - 1].0;
            let s = pp(&m[..end], |x| x.0 < key);
            out.push((key, m[s..end].iter().map(|x| x.1).collect()));
            end = s;
        }
        out
    }

    fn take(c: &mut VxCursor<'_>, limit: usize) -> Groups {
        let mut out = Vec::new();
        while out.len() < limit {
            let Some((k, rows)) = c.next_group() else { break };
            let n = rows.len();
            let v: Vec<u32> = rows.collect();
            assert_eq!(n as usize, v.len(), "Rows::len of key {k}");
            out.push((k, v));
        }
        out
    }

    fn model_count(m: &[(i64, u32)], lo: Option<i64>, hi: Option<i64>) -> u64 {
        let a = lo.map_or(0, |x| pp(m, |e| e.0 < x));
        let z = hi.map_or(m.len(), |x| pp(m, |e| e.0 <= x));
        z.saturating_sub(a) as u64
    }

    fn model_rows(m: &[(i64, u32)], lo: Option<i64>, hi: Option<i64>) -> RoaringBitmap {
        let a = lo.map_or(0, |x| pp(m, |e| e.0 < x));
        let z = hi.map_or(m.len(), |x| pp(m, |e| e.0 <= x));
        let mut v: Vec<u32> = m[a..z.max(a)].iter().map(|e| e.1).collect();
        v.sort_unstable();
        v.dedup();
        RoaringBitmap::from_sorted_iter(v).unwrap()
    }

    /// A key to probe: an existing key, a neighbour of one, an extreme or a random value.
    fn probe(m: &[(i64, u32)], r: &mut Rng) -> i64 {
        let pick = |r: &mut Rng| m[r.below(m.len() as u64) as usize].0;
        match r.below(8) {
            _ if m.is_empty() => r.next() as i64,
            0 => i64::MIN,
            1 => i64::MAX,
            2 => r.next() as i64,
            3 => pick(r).saturating_sub(1),
            4 => pick(r).saturating_add(1),
            _ => pick(r),
        }
    }

    fn bound(m: &[(i64, u32)], r: &mut Rng) -> Option<i64> {
        (r.below(6) != 0).then(|| probe(m, r))
    }

    /// Checks every method of `vx` against the sorted, de-duplicated model `m`.
    fn check(vx: &ValueIndex, m: &[(i64, u32)], unique: bool, r: &mut Rng, queries: usize) {
        let mut rows: Vec<u32> = m.iter().map(|e| e.1).collect();
        rows.sort_unstable();
        rows.dedup();
        assert_eq!(vx.entries(), m.len() as u64);
        assert_eq!(vx.row_count(), rows.len() as u64);
        assert_eq!(vx.multi(), rows.len() < m.len());
        assert_eq!(vx.keys_unique_per_row(), unique);
        assert_eq!(vx.min(), m.first().map(|e| e.0));
        assert_eq!(vx.max(), m.last().map(|e| e.0));

        // many disjoint intervals at once (`rows_many`) against the model
        let all = model_groups(m, false, None, usize::MAX);
        for _ in 0..4 {
            let n = 1 + r.below(40) as usize;
            let mut ks: Vec<i64> = (0..2 * n)
                .map(|_| match all.get(r.below(all.len().max(1) as u64) as usize) {
                    Some((k, _)) if r.below(4) > 0 => *k,
                    _ => r.next() as i64 >> r.below(60),
                })
                .collect();
            ks.sort_unstable();
            ks.dedup();
            let ivs: Vec<(i64, i64)> = ks.chunks_exact(2).map(|c| (c[0], c[1])).collect();
            let mut got = RoaringBitmap::new();
            vx.rows_many(&ivs, &mut got).unwrap();
            let mut want = RoaringBitmap::new();
            for &(a, b) in &ivs {
                want |= model_rows(m, Some(a), Some(b));
            }
            assert_eq!(got, want, "rows_many {ivs:?}");
        }

        // per-key counts and runs
        let keys: Vec<(i64, u64)> = vx.keys().collect();
        assert_eq!(keys, all.iter().map(|(k, v)| (*k, v.len() as u64)).collect::<Vec<_>>());
        for (k, v) in &all {
            let run = vx.run(*k);
            assert_eq!(run.is_some(), v.len() as u64 >= HEAVY, "run of key {k}");
            let Some(run) = run else { continue };
            assert_eq!(run.len(), v.len() as u64);
            assert_eq!(run.key(), *k);
            assert_eq!(run.min(), v.first().copied());
            assert_eq!(run.max(), v.last().copied());
            assert!(run.iter().eq(v.iter().copied()));
            let set = RoaringBitmap::from_sorted_iter(v.iter().copied()).unwrap();
            assert_eq!(run.to_bitmap().unwrap(), set);
            for _ in 0..200 {
                let x = if r.below(2) == 0 {
                    v[r.below(v.len() as u64) as usize]
                } else {
                    r.next() as u32
                };
                assert_eq!(run.contains(x), set.contains(x));
                let x = x.wrapping_add(r.below(3) as u32).wrapping_sub(1);
                assert_eq!(run.contains(x), set.contains(x));
                let it: Vec<u32> = run.iter_after(Some(x)).collect();
                let want: Vec<u32> = set.range(x.saturating_add(1)..).collect();
                assert_eq!(it, if x == u32::MAX { Vec::new() } else { want });
            }
            for i in 0..8 {
                // and_into: small and large bitmaps, inside and around the run's rows
                let mut b = RoaringBitmap::new();
                let n = if i % 2 == 0 { 20 } else { v.len() * 2 };
                for _ in 0..n {
                    b.insert(if r.below(2) == 0 {
                        v[r.below(v.len() as u64) as usize]
                    } else {
                        r.below(rows.last().copied().unwrap_or(0) as u64 + 2) as u32
                    });
                }
                let want = &b & &set;
                run.and_into(&mut b).unwrap();
                assert_eq!(b, want);
            }
        }
        assert!(vx.run(probe(m, r)).is_none_or(|x| x.len() >= HEAVY));

        // counts and rows over ranges
        let all_groups = all;
        for q in 0..queries {
            let (lo, hi) = (bound(m, r), bound(m, r));
            assert_eq!(vx.count(lo, hi), model_count(m, lo, hi), "count {lo:?} {hi:?}");
            if q % 8 == 0 {
                let mut got = RoaringBitmap::new();
                if r.below(2) == 0 {
                    got.insert(u32::MAX);
                }
                let extra = got.clone();
                vx.rows(lo, hi, &mut got).unwrap();
                assert_eq!(got, &model_rows(m, lo, hi) | &extra, "rows {lo:?} {hi:?}");
                // the other ways to walk over a range
                let (a, b) = (lo.unwrap_or(i64::MIN), hi.unwrap_or(i64::MAX));
                let want: Vec<(i64, u32)> = m.iter().copied().filter(|e| a <= e.0 && e.0 <= b).collect();
                let mut all = Vec::new();
                vx.for_each(a, b, |k, r| all.push((k, r)));
                assert_eq!(all, want, "for_each {a} {b}");
                let mut dense = RoaringBitmap::new();
                vx.rows_dense(&[(a, b)], &[7], &mut dense).unwrap();
                let mut rows = model_rows(m, Some(a), Some(b));
                rows.insert(7);
                assert_eq!(dense, rows, "rows_dense {a} {b}");
                let bits = vx.rows_bytes(&[(a, b)], &[], 100);
                let set = |r: u32| bits[r as usize / 8] >> (r % 8) & 1 == 1;
                assert!(bits.len() >= 13 && want.iter().all(|e| set(e.1)));
                let ones: u32 = bits.iter().map(|b| b.count_ones()).sum();
                assert_eq!(ones as u64, model_rows(m, Some(a), Some(b)).len());
                let mut counts: Vec<(i64, u64)> = Vec::new();
                let parts = std::cell::RefCell::new(Vec::new());
                let whole = |bs: std::ops::Range<usize>| {
                    for b in bs {
                        vx.block_keys(b, |k, n| parts.borrow_mut().push((k, n)));
                    }
                };
                vx.split_range(a, b, whole, |k, n| parts.borrow_mut().push((k, n)));
                for (k, n) in parts.into_inner() {
                    match counts.last_mut().filter(|c| c.0 == k) {
                        Some(c) => c.1 += n,
                        None => counts.push((k, n)),
                    }
                }
                let groups = |f: &dyn Fn(i64) -> bool| -> Vec<(i64, u64)> {
                    let of = all_groups.iter().filter(|g| f(g.0));
                    of.map(|(k, v)| (*k, v.len() as u64)).collect()
                };
                assert_eq!(counts, groups(&|k| a <= k && k <= b), "split_range {a} {b}");
                assert!(vx.keys_from(a).eq(groups(&|k| a <= k)), "keys_from {a}");
                assert_eq!(
                    vx.rank(a),
                    model_count(m, None, a.checked_sub(1)) * (a > i64::MIN) as u64,
                    "rank {a}"
                );
            }
        }
        assert_eq!(vx.count(None, None), m.len() as u64);

        // full walks
        for desc in [false, true] {
            let got = take(&mut vx.cursor(desc), usize::MAX);
            assert_eq!(got, model_groups(m, desc, None, usize::MAX), "walk desc={desc}");
        }
        // seeks, also repeated on one cursor
        for desc in [false, true] {
            let mut c = vx.cursor(desc);
            for _ in 0..queries {
                let key = probe(m, r);
                let after = match r.below(5) {
                    0 => None,
                    1 => Some(u32::MAX),
                    2 => Some(r.next() as u32),
                    _ if m.is_empty() => Some(0),
                    _ => {
                        // a row of the key itself, or a neighbour of one
                        let g = pp(m, |e| e.0 < key);
                        let i = (g + r.below(64) as usize).min(m.len() - 1);
                        Some(m[i].1.wrapping_add(r.below(3) as u32).wrapping_sub(1))
                    }
                };
                c.seek(key, after);
                let got = take(&mut c, 3);
                assert_eq!(
                    got,
                    model_groups(m, desc, Some((key, after)), 3),
                    "seek desc={desc} {key} {after:?}"
                );
            }
        }
    }

    /// Sorts the pairs, writes them (with their duplicates) and checks the index against the de-duplicated model.
    fn round_trip(mut pairs: Vec<(i64, u32)>, r: &mut Rng, queries: usize) -> ValueIndex {
        pairs.sort_unstable();
        let st = mem();
        let vx = write(&st, "s/x.vx1", &pairs);
        let n = pairs.len();
        pairs.dedup();
        check(&vx, &pairs, n == pairs.len(), r, queries);
        vx
    }

    fn gen(dist: u32, n: usize, r: &mut Rng) -> Vec<(i64, u32)> {
        let rows_big = |r: &mut Rng| r.below(u32::MAX as u64) as u32; // up to u32::MAX - 1
        match dist {
            // unique keys, a permutation of rows
            0 => {
                let mut rows: Vec<u32> = (0..n as u32).collect();
                for i in (1..rows.len()).rev() {
                    rows.swap(i, r.below(i as u64 + 1) as usize);
                }
                rows.into_iter()
                    .enumerate()
                    .map(|(i, row)| (i as i64 * 3 - 7, row))
                    .collect()
            }
            // a few heavy keys among light ones
            1 => (0..n as u32)
                .map(|row| {
                    let k = match r.below(10) {
                        0..=5 => [5i64, 9, 100][r.below(3) as usize],
                        _ => r.below(n as u64 / 4 + 1) as i64 * 2,
                    };
                    (k, row)
                })
                .collect(),
            // all one key
            2 => (0..n as u32).map(|row| (-3, row * 3)).collect(),
            // extremes of i64
            3 => (0..n as u32)
                .map(|row| {
                    let k = match r.below(8) {
                        0 => i64::MIN,
                        1 => i64::MAX,
                        2 => i64::MIN + 1,
                        3 => i64::MAX - 1,
                        4 => 0,
                        _ => r.next() as i64,
                    };
                    (k, row)
                })
                .collect(),
            // dense small range
            4 => (0..n as u32).map(|row| (r.below(40) as i64, row)).collect(),
            // multi-valued rows (with repeated values)
            5 => {
                let mut v = Vec::new();
                let mut row = 0u32;
                while v.len() < n {
                    for _ in 0..1 + r.below(4) {
                        v.push((r.below(n as u64 / 3 + 2) as i64, row));
                    }
                    row += 1 + r.below(2) as u32;
                }
                v.truncate(n);
                v
            }
            // rows across the whole u32 range, few keys (sparse runs over many containers)
            6 => {
                let mut v: Vec<(i64, u32)> = (0..n).map(|_| (r.below(5) as i64 - 2, rows_big(r))).collect();
                if n > 0 {
                    v[0] = (1, u32::MAX - 1);
                }
                v
            }
            // runs with bitset containers: > 4096 rows inside one 65536-row window, plus far rows
            7 => (0..n as u32)
                .map(|i| {
                    let k = r.below(3) as i64 * 1000;
                    let row = if i % 7 == 0 {
                        0x0003_0000 + (i % 65536) * 9 % 65536 + (i >> 16 << 20)
                    } else {
                        i
                    };
                    (k, row)
                })
                .collect(),
            // timestamps: runs of about 1000 equal keys, rows clustered
            _ => (0..n as u32)
                .map(|row| (1_600_000_000_000 + (row / 1000) as i64 * 1000, row))
                .collect(),
        }
    }

    #[test]
    fn random_against_model() {
        let sizes = [0usize, 1, 2, 511, 512, 513, 4095, 4096, 4097, 9000];
        let mut r = Rng(0x9e37_79b9_7f4a_7c15);
        for dist in 0..9 {
            for &n in &sizes {
                for seed in 0..3u64 {
                    r.0 ^= seed.wrapping_mul(0x2545_f491_4f6c_dd1d) | 1;
                    let pairs = gen(dist, n, &mut r);
                    round_trip(pairs, &mut r, 60);
                }
            }
        }
    }

    #[test]
    fn large_random_against_model() {
        let mut r = Rng(0x1234_5678_9abc_def1);
        for dist in 0..9 {
            let pairs = gen(dist, 300_000, &mut r);
            round_trip(pairs, &mut r, 40);
        }
    }

    #[test]
    fn heavy_boundaries_and_layout() {
        let mut r = Rng(77);
        // exactly HEAVY - 1 and HEAVY entries of one key, between light keys
        for n in [HEAVY - 1, HEAVY, HEAVY + 1] {
            let mut pairs: Vec<(i64, u32)> = (0..600).map(|i| (1, i)).collect();
            pairs.extend((0..n as u32).map(|i| (2, i * 2)));
            pairs.extend((0..600).map(|i| (3, i)));
            let vx = round_trip(pairs, &mut r, 30);
            assert_eq!(vx.run(2).is_some(), n >= HEAVY);
            assert!(vx.run(1).is_none() && vx.run(3).is_none());
        }
        // a run whose containers are bitsets: 10 000 rows in one window
        let pairs: Vec<(i64, u32)> = (0..10_000u32).map(|i| (4, 70_000 + i * 6)).collect();
        let vx = round_trip(pairs, &mut r, 30);
        let run = vx.run(4).unwrap();
        assert!(run.contains(70_000) && run.contains(70_006) && !run.contains(70_001));
        assert_eq!(run.iter_after(Some(70_000)).next(), Some(70_006));
        assert_eq!(run.iter_after(Some(70_000)).size_hint().1, Some(9_999));
    }

    #[test]
    fn duplicates_collapse_and_unsorted_input_fails() {
        let st = mem();
        let vx = write(&st, "d.vx", &[(1, 1), (1, 1), (1, 2), (2, 1)]);
        assert_eq!(vx.entries(), 3);
        assert_eq!(vx.row_count(), 2);
        assert!(vx.multi() && !vx.keys_unique_per_row());
        let vx = write(&st, "e.vx", &[(1, 1), (2, 2)]);
        assert!(!vx.multi() && vx.keys_unique_per_row());

        for bad in [[(2i64, 1u32), (1, 5)], [(1, 5), (1, 4)]] {
            let mut w = VxWriter::new(&st, "u.vx", VxKind::I64).unwrap();
            w.push(bad[0].0, bad[0].1).unwrap();
            let e = w.push(bad[1].0, bad[1].1).unwrap_err();
            assert_eq!(e.typ, "illegal_state_exception");
            drop(w);
            // the abandoned writer removed its temporary file and published nothing
            assert!(!st.exists("u.vx.tmp").unwrap());
            assert!(!st.exists("u.vx").unwrap());
        }
        // an empty index
        let vx = write(&st, "z.vx", &[]);
        assert_eq!(
            (vx.entries(), vx.min(), vx.max(), vx.count(None, None)),
            (0, None, None, 0)
        );
        assert!(vx.cursor(false).next_group().is_none() && vx.cursor(true).next_group().is_none());
        assert_eq!(vx.keys().count(), 0);
        assert!(!st.exists("z.vx.tmp").unwrap());
    }

    #[test]
    fn f64_keys_order_like_the_core() {
        let vals = [
            f64::NEG_INFINITY,
            f64::MIN,
            -1.5,
            -f64::MIN_POSITIVE,
            -5e-324,
            -0.0,
            0.0,
            5e-324,
            f64::MIN_POSITIVE,
            1.0,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
        ];
        for w in vals.windows(2) {
            assert!(f64_key(w[0]) < f64_key(w[1]), "{} < {}", w[0], w[1]);
        }
        for v in vals {
            assert_eq!(
                key_f64(f64_key(v)).to_bits(),
                if v.is_nan() { f64::NAN.to_bits() } else { v.to_bits() }
            );
            assert_eq!(f64_key(v) as u64 ^ SIGN, rdb_engine::segbuild::f64_key(v));
        }
        // every NaN is the one greatest key
        assert_eq!(f64_key(-f64::NAN), f64_key(f64::NAN));
        assert_eq!(f64_key(f64::from_bits(0x7ff0_0000_0000_0001)), f64_key(f64::NAN));
        assert_eq!((i64_key(-4), code_key(7)), (-4, 7));
    }

    /// A small file with leaves (with several bit widths) and two runs.
    fn sample() -> Vec<u8> {
        let mut pairs: Vec<(i64, u32)> = (0..700).map(|i| (i as i64 * 1000, i * 5)).collect();
        pairs.extend((0..4200u32).map(|i| (800_000, i * 3)));
        pairs.extend((0..900).map(|i| (900_000 + i as i64 % 30, 9_000 + i)));
        pairs.extend((0..5000u32).map(|i| (1 << 40, 100_000 + i)));
        pairs.sort_unstable();
        let st = mem();
        write(&st, "c.vx", &pairs);
        st.read_all("c.vx").unwrap()
    }

    fn open_bytes(b: Vec<u8>) -> EsResult<ValueIndex> {
        ValueIndex::from_mapped(Arc::new(b), "t")
    }

    /// Every accessor runs on an index whose payload may be corrupted; none may panic.
    fn exercise(vx: &ValueIndex) {
        let take = |c: &mut VxCursor<'_>, limit: usize| {
            let mut n = 0;
            while n < limit {
                let Some((_, rows)) = c.next_group() else { break };
                let _ = (rows.len(), rows.count());
                n += 1;
            }
        };
        let mut out = RoaringBitmap::new();
        let _ = vx.rows(None, None, &mut out);
        let _ = vx.rows(Some(5000), Some(900_010), &mut out);
        let _ = vx.count(Some(3), Some(900_000));
        let _ = vx.keys().count();
        for desc in [false, true] {
            let mut c = vx.cursor(desc);
            take(&mut c, usize::MAX);
            c.seek(800_000, Some(50));
            take(&mut c, 3);
            c.seek(900_007, Some(9_100));
            take(&mut c, 3);
        }
        for k in [800_000, 1 << 40] {
            if let Some(run) = vx.run(k) {
                let _ = (run.contains(12), run.max(), run.iter().count(), run.to_bitmap());
                let mut b: RoaringBitmap = (0..200_000).step_by(7).collect();
                let _ = run.and_into(&mut b);
            }
        }
    }

    #[test]
    fn truncated_and_flipped_files_are_errors() {
        let good = sample();
        let vx = open_bytes(good.clone()).unwrap();
        assert!(vx.run(800_000).is_some() && vx.run(1 << 40).is_some());
        exercise(&vx);
        let err = |b: Vec<u8>| match open_bytes(b) {
            Err(e) => assert_eq!(e.typ, "corrupt_index_exception"),
            Ok(_) => panic!("accepted a corrupted file"),
        };
        // every truncation, and a longer file
        for len in 0..good.len() {
            err(good[..len].to_vec());
        }
        let mut longer = good.clone();
        longer.push(0);
        err(longer);
        // every bit of the directory and the trailer
        let t = good.len() - TRAILER;
        let dir = rd64(&good, t + 40) as usize;
        for byte in dir - PAD..good.len() {
            for bit in 0..8 {
                let mut b = good.clone();
                b[byte] ^= 1 << bit;
                if byte < dir {
                    // padding is not checked; it is never read as data
                    let _ = open_bytes(b).map(|v| exercise(&v));
                    continue;
                }
                err(b);
            }
        }
        // the leading magic
        for bit in 0..64 {
            let mut b = good.clone();
            b[bit / 8] ^= 1 << (bit % 8);
            err(b);
        }
        // payload bits: an error at open (run container tables) or answers without a panic
        let mut r = Rng(5);
        for _ in 0..3000 {
            let mut b = good.clone();
            let at = 8 + r.below((dir - PAD - 8) as u64) as usize;
            b[at] ^= 1 << r.below(8);
            if let Ok(v) = open_bytes(b) {
                exercise(&v);
            }
        }
        // a directory edited consistently (checksum recomputed) is still validated
        let ix = Ix {
            b: &good,
            l: parse(&good, "t").unwrap(),
        };
        let nb = ix.l.nb;
        let patch = |at: usize, v: u64| {
            let mut b = good.clone();
            b[at..at + 8].copy_from_slice(&v.to_le_bytes());
            let mut h = crc32fast::Hasher::new();
            h.update(&b[dir..t + 60]);
            let c = h.finalize();
            b[t + 60..t + 64].copy_from_slice(&c.to_le_bytes());
            b
        };
        for i in 0..nb {
            err(patch(ix.l.kmin + 8 * i, ix.kmax(i) as u64 + 1)); // kmin > kmax
            err(patch(ix.l.pre + 8 * i + 8, ix.pre(i))); // empty block
            err(patch(ix.l.off + 8 * i + 8, ix.off(i + 1) as u64 + 1)); // block size
            err(patch(ix.l.meta + 8 * i, ix.meta(i) ^ 1)); // leaf <-> run
            err(patch(ix.l.meta + 8 * i, ix.meta(i) + (1 << 16))); // row bits: the size no longer matches
            if i > 0 {
                err(patch(ix.l.kmin + 8 * i, ix.kmax(i - 1) as u64 - 1)); // key order
            }
        }
        err(patch(t + 16, ix.l.entries + 1));
        err(patch(t + 24, ix.l.entries + 1));
        err(patch(t + 32, nb as u64 + 1));
        err(patch(t + 40, dir as u64 - 8));
    }

    fn test_dir() -> std::path::PathBuf {
        // (the temporary directory: the source tree may be read-only)
        std::env::temp_dir()
            .join("ryntar-vix-tests")
            .join(crate::util::new_id())
    }

    #[test]
    fn local_fs_mapping() {
        let dir = test_dir();
        let fs: Arc<dyn Storage> = Arc::new(rdb_format::storage::LocalFs::with_options(&dir, true, false).unwrap());
        let mut r = Rng(99);
        let mut pairs = gen(1, 20_000, &mut r);
        pairs.sort_unstable();
        let vx = write(&fs, "seg/x.vx3", &pairs);
        assert!(!fs.exists("seg/x.vx3.tmp").unwrap());
        // readable after the path is deleted: the mapping keeps the bytes
        fs.delete("seg/x.vx3").unwrap();
        let n = pairs.len();
        pairs.dedup();
        check(&vx, &pairs, n == pairs.len(), &mut r, 30);
        assert!(ValueIndex::open(&fs, "seg/x.vx3").is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `cargo test --release -p rdb-server vix::tests::bench -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn bench() {
        use std::time::Instant;
        let dir = test_dir();
        let fs: Arc<dyn Storage> = Arc::new(rdb_format::storage::LocalFs::with_options(&dir, true, false).unwrap());
        const N: u32 = 10_000_000;
        let mut r = Rng(0x5151_7272_9393_a4a4);
        for case in ["unique", "200 keys", "timestamps"] {
            let path = format!("b/{}.vx", case.replace(' ', "_"));
            let t0 = Instant::now();
            let mut w = VxWriter::new(&fs, &path, VxKind::I64).unwrap();
            match case {
                "unique" => {
                    let mut rows: Vec<u32> = (0..N).collect();
                    for i in (1..rows.len()).rev() {
                        rows.swap(i, r.below(i as u64 + 1) as usize);
                    }
                    let t = Instant::now();
                    for (i, &row) in rows.iter().enumerate() {
                        w.push(i as i64 * 1000 + r.below(1000) as i64, row).unwrap();
                    }
                    let _ = t;
                }
                "200 keys" => {
                    let mut by: Vec<Vec<u32>> = vec![Vec::new(); 200];
                    for row in 0..N {
                        by[r.below(200) as usize].push(row);
                    }
                    for (k, rows) in by.iter().enumerate() {
                        for &row in rows {
                            w.push(k as i64 * 17, row).unwrap();
                        }
                    }
                }
                _ => {
                    for row in 0..N {
                        w.push(1_600_000_000_000 + (row / 1000) as i64 * 1000, row).unwrap();
                    }
                }
            }
            let gen_and_push = t0.elapsed();
            w.finish().unwrap();
            let build = t0.elapsed();
            let t1 = Instant::now();
            let vx = ValueIndex::open(&fs, &path).unwrap();
            let open = t1.elapsed();
            let (min, max) = (vx.min().unwrap(), vx.max().unwrap());
            let span = (max as i128 - min as i128) as u64;
            println!(
                "{case}: build {:.0} ms (push incl. input generation {:.0} ms), {:.3} bytes/entry, open {:.1} us, {} blocks",
                build.as_secs_f64() * 1e3,
                gen_and_push.as_secs_f64() * 1e3,
                vx.bytes() as f64 / vx.entries() as f64,
                open.as_secs_f64() * 1e6,
                vx.l.nb
            );
            // count
            let q = 1_000_000;
            let bounds: Vec<(i64, i64)> = (0..q)
                .map(|_| {
                    let a = min + (r.below(span + 1)) as i64;
                    (a, a.saturating_add(r.below(span / 10 + 1) as i64))
                })
                .collect();
            let t = Instant::now();
            let mut sum = 0u64;
            for &(a, b) in &bounds {
                sum += vx.count(Some(a), Some(b));
            }
            let ns = t.elapsed().as_nanos() as f64 / q as f64;
            // rows over 1% and 50% of the key range
            let mut line = format!("  count {ns:.0} ns (sum {sum})");
            for frac in [0.01, 0.5] {
                let lo = min + (span as f64 * 0.25) as i64;
                let hi = lo + (span as f64 * frac) as i64;
                let mut best = f64::MAX;
                let mut len = 0;
                for _ in 0..5 {
                    let mut out = RoaringBitmap::new();
                    let t = Instant::now();
                    vx.rows(Some(lo), Some(hi), &mut out).unwrap();
                    best = best.min(t.elapsed().as_secs_f64() * 1e3);
                    len = out.len();
                }
                line += &format!(", rows {:.0}%: {best:.2} ms ({len} rows)", frac * 100.0);
            }
            // cursor
            for desc in [false, true] {
                let t = Instant::now();
                let (mut n, mut x) = (0u64, 0u64);
                let mut c = vx.cursor(desc);
                while let Some((k, rows)) = c.next_group() {
                    for row in rows {
                        x = x.wrapping_add(row as u64 ^ k as u64);
                        n += 1;
                    }
                }
                let s = t.elapsed().as_secs_f64();
                line += &format!(
                    ", cursor {} {:.0} M entries/s ({x})",
                    if desc { "desc" } else { "asc" },
                    n as f64 / s / 1e6
                );
            }
            // keys
            let t = Instant::now();
            let nk = vx.keys().count();
            line += &format!(", keys {:.1} ms ({nk} keys)", t.elapsed().as_secs_f64() * 1e3);
            // seek + first group
            let t = Instant::now();
            let mut c = vx.cursor(false);
            for &(a, _) in bounds.iter().take(100_000) {
                c.seek(a, Some(5));
                if let Some((_, mut rows)) = c.next_group() {
                    sum += rows.next().unwrap_or(0) as u64;
                }
            }
            line += &format!(", seek+group {:.0} ns ({sum})", t.elapsed().as_nanos() as f64 / 1e5);
            println!("{line}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
