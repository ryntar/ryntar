//! `_id` and (version, seq_no) of the rows of a segment, kept in a file of their own (`{base}.ids`) rather than
//! in memory: a node with hundreds of millions of documents would otherwise hold ~200 bytes per document on the
//! heap (the ids, a map id → row and the versions).
//!
//! Version 2 (`RIDS0002`, written now) is mapped and read without syscalls. Little endian:
//! `magic "RIDS0002" | stream | block offsets | version dir | seq_no dir | hash table | footer`
//! - stream: id blocks of [`ID_BLOCK`] rows in row order, each id front-coded against the previous one of its
//!   block (`varint shared, varint rest, rest bytes`), and between them the bit-packed blocks of versions and
//!   seq_nos, written as they fill ([`VER_BLOCK`] values: `value - min` in `bits` bits, LSB first; a constant
//!   block takes no bytes);
//! - block offsets: `(id blocks + 1) × u64` (absolute; the last is the end of the stream);
//! - version and seq_no dirs: per block `(offset u64, min u64, bits u64)`;
//! - hash table: `cap × u32` slots, open addressing with linear probing, load factor <= 0.6, keyed by
//!   [`id_hash`] mixed by `fmix64`. A slot holds `row + 1` in its low `rowbits` bits and a fingerprint of the
//!   hash in the others (0 — empty): a probe compares id bytes only when the fingerprint agrees;
//! - footer: `rows u64 | cap u64 | rowbits u64 | offs u64 | vers dir u64 | seqs dir u64 | table u64 | magic`.
//!
//! Version 1 (`RIDS` + rows, written before) is still read, with a positional read per lookup:
//! `magic u32 | rows u32 | vers: rows × (version u64, seq_no u64) | offs: (rows + 1) × u64 | id bytes |`
//! `lookup: rows × (hash u64, row u32), sorted | sparse: ceil(rows / STRIDE) × hash u64`.
//! A merge reads either and writes version 2.
use crate::error::{EsError, EsResult};
use rdb_common::log::{Level, Module};
use rdb_common::sync::Arc;
use rdb_format::storage::{Mapped, ReadAt, Storage, StorageWrite};
use std::collections::HashMap;

const MAGIC: u32 = 0x5344_4952; // "RIDS"
const STRIDE: usize = 64;
const ENTRY: usize = 12;
const MAGIC2: &[u8; 8] = b"RIDS0002";
/// rows per front-coded id block
pub const ID_BLOCK: usize = 64;
/// values per bit-packed block of versions or seq_nos
pub const VER_BLOCK: usize = 1024;
const FOOTER: usize = 64;

/// 64-bit FNV-1a: stable across versions (it is written into files).
pub fn id_hash(id: &str) -> u64 {
    id_hash_bytes(id.as_bytes())
}

fn id_hash_bytes(id: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in id {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// The hash of the slots of a version 2 table: FNV-1a with the murmur3 finalizer, so that both the high bits
/// (the slot) and the low bits (the fingerprint) depend on every byte.
fn slot_hash(id: &[u8]) -> u64 {
    let mut h = id_hash_bytes(id);
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

fn io(e: impl std::fmt::Display) -> EsError {
    EsError::new(500, "exception", format!("id table: {e}"))
}

/// Slots of the hash table for `rows` rows (load factor <= 0.6).
fn capacity(rows: usize) -> usize {
    (rows * 5).div_ceil(3).max(1)
}

/// Bits of a slot that hold `row + 1`.
fn row_bits(rows: usize) -> u32 {
    (64 - (rows as u64).leading_zeros()).clamp(1, 32)
}

#[inline]
fn home(h: u64, cap: usize) -> usize {
    ((h as u128 * cap as u128) >> 64) as usize
}

#[inline]
fn fingerprint(h: u64, rowbits: u32) -> u32 {
    if rowbits >= 32 {
        0
    } else {
        ((h as u32) & ((1u32 << (32 - rowbits)) - 1)) << rowbits
    }
}

fn put_varint(out: &mut Vec<u8>, mut v: usize) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

#[inline]
fn get_varint(b: &[u8], pos: &mut usize) -> Option<usize> {
    let mut v = 0usize;
    let mut shift = 0;
    loop {
        let x = *b.get(*pos)?;
        *pos += 1;
        v |= ((x & 0x7f) as usize) << shift;
        if x < 0x80 {
            return Some(v);
        }
        shift += 7;
        if shift > 35 {
            return None;
        }
    }
}

/// Bit-packed blocks of a u64 per row, written into the stream of the id file as they fill.
struct ForWriter {
    vals: Vec<u64>,
    dir: Vec<u8>,
}

impl ForWriter {
    fn new() -> ForWriter {
        ForWriter {
            vals: Vec::with_capacity(VER_BLOCK),
            dir: Vec::new(),
        }
    }

    /// Packs the values gathered so far as one block at stream offset `pos`; returns its bytes.
    fn flush(&mut self, pos: u64) -> Vec<u8> {
        let min = self.vals.iter().copied().min().unwrap_or(0);
        let max = self.vals.iter().copied().max().unwrap_or(0);
        let bits = 64 - (max - min).leading_zeros() as usize;
        let mut out = vec![0u8; (self.vals.len() * bits).div_ceil(8)];
        if bits > 0 {
            for (i, v) in self.vals.iter().enumerate() {
                let d = (v - min) as u128;
                let bit = i * bits;
                let (byte, shift) = (bit / 8, bit % 8);
                let x = d << shift;
                for k in 0..(shift + bits).div_ceil(8) {
                    out[byte + k] |= (x >> (8 * k)) as u8;
                }
            }
        }
        self.dir.extend_from_slice(&pos.to_le_bytes());
        self.dir.extend_from_slice(&min.to_le_bytes());
        self.dir.extend_from_slice(&(bits as u64).to_le_bytes());
        self.vals.clear();
        out
    }
}

/// Streaming writer of a version 2 id file: the row count is known up front, the rows come in order.
pub struct IdWriter {
    w: Box<dyn StorageWrite>,
    rows: usize,
    n: usize,
    pos: u64,
    blk: Vec<u8>,
    prev: Vec<u8>,
    offs: Vec<u8>,
    table: Vec<u32>,
    rowbits: u32,
    vers: ForWriter,
    seqs: ForWriter,
    /// stretches of [`NEAR`] slots that are all taken, and the stretch to go on with
    full: HashMap<usize, usize>,
}

/// Slots looked at one after another in a table that ids are spread over as they should be. Ids may be chosen so that they
/// all have places side by side: what comes there does not walk past all of them.
const NEAR: usize = 128;

impl IdWriter {
    pub fn create(storage: &dyn Storage, path: &str, rows: usize) -> EsResult<IdWriter> {
        let mut w = storage.create(path).map_err(io)?;
        w.write_all(MAGIC2).map_err(io)?;
        Ok(IdWriter {
            w,
            rows,
            n: 0,
            pos: MAGIC2.len() as u64,
            blk: Vec::with_capacity(ID_BLOCK * 16),
            prev: Vec::new(),
            offs: Vec::with_capacity((rows / ID_BLOCK + 2) * 8),
            table: vec![0u32; capacity(rows)],
            rowbits: row_bits(rows),
            vers: ForWriter::new(),
            seqs: ForWriter::new(),
            full: HashMap::new(),
        })
    }

    fn emit(&mut self, b: &[u8]) -> EsResult<()> {
        self.w.write_all(b).map_err(io)?;
        self.pos += b.len() as u64;
        Ok(())
    }

    fn flush_ids(&mut self) -> EsResult<()> {
        if self.blk.is_empty() {
            return Ok(());
        }
        self.offs.extend_from_slice(&self.pos.to_le_bytes());
        let b = std::mem::take(&mut self.blk);
        self.emit(&b)?;
        self.blk = b;
        self.blk.clear();
        Ok(())
    }

    fn flush_vers(&mut self) -> EsResult<()> {
        if !self.vers.vals.is_empty() {
            let b = self.vers.flush(self.pos);
            self.emit(&b)?;
        }
        if !self.seqs.vals.is_empty() {
            let b = self.seqs.flush(self.pos);
            self.emit(&b)?;
        }
        Ok(())
    }

    /// Appends the next row.
    pub fn push(&mut self, id: &[u8], version: u64, seq_no: u64) -> EsResult<()> {
        if self.n >= self.rows {
            return Err(io("more rows than declared"));
        }
        let i = self.n % ID_BLOCK;
        let shared = if i == 0 {
            0
        } else {
            self.prev.iter().zip(id).take_while(|(a, b)| a == b).count()
        };
        put_varint(&mut self.blk, shared);
        put_varint(&mut self.blk, id.len() - shared);
        self.blk.extend_from_slice(&id[shared..]);
        self.prev.clear();
        self.prev.extend_from_slice(id);
        let h = slot_hash(id);
        let cap = self.table.len();
        let mut s = home(h, cap);
        let mut steps = 0;
        while self.table[s] != 0 {
            s = if s + 1 == cap { 0 } else { s + 1 };
            steps += 1;
            if steps == NEAR {
                s = self.free_after(s);
                break;
            }
        }
        self.table[s] = fingerprint(h, self.rowbits) | (self.n as u32 + 1);
        self.vers.vals.push(version);
        self.seqs.vals.push(seq_no);
        self.n += 1;
        if self.n.is_multiple_of(ID_BLOCK) {
            self.flush_ids()?;
        }
        if self.n.is_multiple_of(VER_BLOCK) {
            self.flush_vers()?;
        }
        Ok(())
    }

    /// The first free slot from `s` on.
    #[cold]
    fn free_after(&mut self, s: usize) -> usize {
        let cap = self.table.len();
        let free = |t: &[u32], from: usize, to: usize| (from..to).find(|i| t[*i] == 0);
        let blocks = cap.div_ceil(NEAR);
        let end = |b: usize| ((b + 1) * NEAR).min(cap);
        let first = s / NEAR;
        if let Some(i) = free(&self.table, s, end(first)) {
            return i;
        }
        let (mut b, mut passed) = ((first + 1) % blocks, Vec::new());
        // (there is one: the table has more slots than rows)
        loop {
            passed.push(b);
            if let Some(&next) = self.full.get(&b) {
                b = next;
            } else if let Some(i) = free(&self.table, b * NEAR, end(b)) {
                passed.pop();
                for p in passed {
                    self.full.insert(p, b);
                }
                return i;
            } else {
                b = (b + 1) % blocks;
            }
        }
    }

    pub fn finish(mut self) -> EsResult<()> {
        if self.n != self.rows {
            return Err(io(format!("{} rows written of {}", self.n, self.rows)));
        }
        self.flush_ids()?;
        self.flush_vers()?;
        let mut tail = std::mem::take(&mut self.offs);
        tail.extend_from_slice(&self.pos.to_le_bytes());
        let offs_at = self.pos;
        let vers_dir = offs_at + tail.len() as u64;
        tail.extend_from_slice(&self.vers.dir);
        let seqs_dir = offs_at + tail.len() as u64;
        tail.extend_from_slice(&self.seqs.dir);
        let table_at = offs_at + tail.len() as u64;
        tail.reserve(self.table.len() * 4 + FOOTER);
        for s in &self.table {
            tail.extend_from_slice(&s.to_le_bytes());
        }
        for v in [
            self.rows as u64,
            self.table.len() as u64,
            self.rowbits as u64,
            offs_at,
            vers_dir,
            seqs_dir,
            table_at,
        ] {
            tail.extend_from_slice(&v.to_le_bytes());
        }
        tail.extend_from_slice(MAGIC2);
        self.emit(&tail)?;
        self.w.finish().map_err(io)?;
        Ok(())
    }
}

/// Writes the id table of a segment (version 2) from whole lists (tests).
#[cfg(test)]
pub fn write(storage: &dyn Storage, path: &str, ids: &[Box<str>], vers: &[(u64, u64)]) -> EsResult<()> {
    let mut w = IdWriter::create(storage, path, ids.len())?;
    for (r, id) in ids.iter().enumerate() {
        let (v, s) = vers.get(r).copied().unwrap_or((1, 0));
        w.push(id.as_bytes(), v, s)?;
    }
    w.finish()
}

/// Writes a version 1 id table (tests of segments written before version 2).
#[cfg(test)]
pub fn write_v1(storage: &dyn Storage, path: &str, ids: &[Box<str>], vers: &[(u64, u64)]) -> EsResult<()> {
    let rows = ids.len();
    let bytes: usize = ids.iter().map(|s| s.len()).sum();
    let mut out = Vec::with_capacity(8 + rows * (16 + 8 + ENTRY) + 8 + bytes + rows / STRIDE * 8 + 8);
    out.extend_from_slice(&MAGIC.to_le_bytes());
    out.extend_from_slice(&(rows as u32).to_le_bytes());
    for r in 0..rows {
        let (v, s) = vers.get(r).copied().unwrap_or((1, 0));
        out.extend_from_slice(&v.to_le_bytes());
        out.extend_from_slice(&s.to_le_bytes());
    }
    let mut off = 0u64;
    out.extend_from_slice(&off.to_le_bytes());
    for id in ids {
        off += id.len() as u64;
        out.extend_from_slice(&off.to_le_bytes());
    }
    for id in ids {
        out.extend_from_slice(id.as_bytes());
    }
    let mut lookup: Vec<(u64, u32)> = ids.iter().enumerate().map(|(r, id)| (id_hash(id), r as u32)).collect();
    lookup.sort_unstable();
    for (h, r) in &lookup {
        out.extend_from_slice(&h.to_le_bytes());
        out.extend_from_slice(&r.to_le_bytes());
    }
    for chunk in lookup.chunks(STRIDE) {
        out.extend_from_slice(&chunk[0].0.to_le_bytes());
    }
    let mut w = storage.create(path).map_err(io)?;
    w.write_all(&out).map_err(io)?;
    w.finish().map_err(io)?;
    Ok(())
}

pub enum IdTable {
    /// segments written before the id file existed keep the ids in their meta file
    Mem {
        ids: Vec<Box<str>>,
        vers: Vec<(u64, u64)>,
        map: HashMap<Box<str>, u32>,
    },
    /// version 1 file (positional reads)
    File(FileIds),
    /// version 2 file (mapped)
    Mapped(MappedIds),
}

pub struct FileIds {
    storage: Arc<dyn Storage>,
    /// the file, open as long as the table is
    file: Option<Arc<dyn ReadAt>>,
    pub path: String,
    rows: usize,
    sparse: Vec<u64>,
}

impl FileIds {
    fn vers_at(&self) -> u64 {
        8
    }
    fn offs_at(&self) -> u64 {
        8 + self.rows as u64 * 16
    }
    fn bytes_at(&self) -> u64 {
        self.offs_at() + (self.rows as u64 + 1) * 8
    }
    fn read(&self, off: u64, len: usize) -> EsResult<Vec<u8>> {
        match &self.file {
            Some(f) => f.read_at(off, len),
            None => self.storage.read_at(&self.path, off, len),
        }
        .map_err(io)
    }
    fn total_bytes(&self) -> EsResult<u64> {
        let b = self.read(self.offs_at() + self.rows as u64 * 8, 8)?;
        Ok(u64::from_le_bytes(b.try_into().unwrap_or_default()))
    }
    fn lookup_at(&self) -> EsResult<u64> {
        Ok(self.bytes_at() + self.total_bytes()?)
    }
}

impl IdTable {
    /// The bytes of a file: of the ids, of what finds a row by its id, of the versions and of the sequence numbers.
    /// `None`: there is none.
    pub fn sizes(&self) -> EsResult<Option<[u64; 4]>> {
        match self {
            IdTable::Mem { .. } => Ok(None),
            IdTable::File(f) => {
                let (rows, ids) = (f.rows as u64 * 8, f.lookup_at()? - f.offs_at());
                let all = f.storage.size(&f.path).map_err(io)?;
                Ok(Some([ids, all.saturating_sub(f.lookup_at()?), rows, rows]))
            }
            IdTable::Mapped(m) => Ok(Some(m.sizes())),
        }
    }
}

impl MappedIds {
    fn sizes(&self) -> [u64; 4] {
        let b = self.bytes();
        let packed = |dir: usize| -> u64 {
            let bits = |k: usize| u64_at(b, dir + k * 24 + 16);
            let rows = |k: usize| VER_BLOCK.min(self.rows - k * VER_BLOCK) as u64;
            let blocks = 0..self.rows.div_ceil(VER_BLOCK);
            blocks.map(|k| 24 + (rows(k) * bits(k)).div_ceil(8)).sum()
        };
        let (versions, numbers) = (packed(self.vers_dir), packed(self.seqs_dir));
        let lookup = self.cap as u64 * 4;
        let ids = (b.len() as u64).saturating_sub(versions + numbers + lookup);
        [ids, lookup, versions, numbers]
    }
}

/// A version 2 id file, mapped.
pub struct MappedIds {
    map: Arc<dyn Mapped>,
    rows: usize,
    cap: usize,
    rowbits: u32,
    offs_at: usize,
    vers_dir: usize,
    seqs_dir: usize,
    table_at: usize,
    /// the long runs of taken slots that a search met
    crowds: rdb_common::sync::RwLock<Vec<Arc<Crowd>>>,
}

/// Taken slots side by side, far more than there are where ids are spread as they should be: ids may be chosen so.
struct Crowd {
    /// its first slot, and how many there are (it may go on at the beginning of the table)
    start: usize,
    len: usize,
    /// nobody outside knows it
    seed: std::collections::hash_map::RandomState,
    /// (hash of the id, row), sorted
    rows: Vec<(u32, u32)>,
}

impl Crowd {
    /// Slots of one search after which it is one.
    const LONG: usize = 4096;

    fn hash(&self, id: &[u8]) -> u32 {
        use std::hash::BuildHasher;
        self.seed.hash_one(id) as u32
    }
}

impl MappedIds {
    fn open(map: Arc<dyn Mapped>, path: &str) -> EsResult<MappedIds> {
        let b = map.bytes();
        let bad = || io(format!("{path}: corrupt version 2 id file"));
        if b.len() < MAGIC2.len() + FOOTER || &b[..8] != MAGIC2 || &b[b.len() - 8..] != MAGIC2 {
            return Err(bad());
        }
        let f = b.len() - FOOTER;
        let at = |i: usize| u64_at(b, f + i * 8) as usize;
        let (rows, cap, rowbits) = (at(0), at(1), at(2) as u32);
        let (offs_at, vers_dir, seqs_dir, table_at) = (at(3), at(4), at(5), at(6));
        let nb = rows.div_ceil(ID_BLOCK);
        let nv = rows.div_ceil(VER_BLOCK);
        if rows > u32::MAX as usize
            || cap != capacity(rows)
            || rowbits != row_bits(rows)
            || offs_at.checked_add((nb + 1) * 8) != Some(vers_dir)
            || vers_dir.checked_add(nv * 24) != Some(seqs_dir)
            || seqs_dir.checked_add(nv * 24) != Some(table_at)
            || table_at.checked_add(cap * 4) != Some(f)
        {
            return Err(bad());
        }
        Ok(MappedIds {
            crowds: Default::default(),
            map,
            rows,
            cap,
            rowbits,
            offs_at,
            vers_dir,
            seqs_dir,
            table_at,
        })
    }

    #[inline]
    fn bytes(&self) -> &[u8] {
        self.map.bytes()
    }

    /// Decodes the ids of block `b` from index `from` (with `buf` holding the id at `from - 1`, or anything when
    /// `from` is 0) up to index `to`, leaving that id in `buf`; `pos` is where the entry `from` starts (0: the
    /// start of the block). Returns where the next entry starts, `None` on corrupt data.
    fn decode(&self, b: usize, from: usize, to: usize, pos: usize, buf: &mut Vec<u8>) -> Option<usize> {
        let bytes = self.bytes();
        let mut p = if from == 0 {
            u64_at(bytes, self.offs_at + b * 8) as usize
        } else {
            pos
        };
        if from == 0 {
            buf.clear();
        }
        for _ in from..=to {
            let shared = get_varint(bytes, &mut p)?;
            let rest = get_varint(bytes, &mut p)?;
            if shared > buf.len() {
                return None;
            }
            buf.truncate(shared);
            buf.extend_from_slice(bytes.get(p..p.checked_add(rest)?)?);
            p += rest;
        }
        Some(p)
    }

    /// The id of a row in `buf`; `false`: there is no such row.
    fn id_into(&self, row: usize, buf: &mut Vec<u8>) -> bool {
        if row >= self.rows {
            return false;
        }
        let read = self.decode(row / ID_BLOCK, 0, row % ID_BLOCK, 0, buf);
        read_or_end(read.map(|_| true).ok_or_else(|| damaged(row)), false)
    }

    /// `None`: outside of the file.
    fn packed(&self, dir: usize, row: usize) -> Option<u64> {
        let bytes = self.bytes();
        let e = dir + (row / VER_BLOCK) * 24;
        let (off, min, bits) = (
            u64_at(bytes, e) as usize,
            u64_at(bytes, e + 8),
            u64_at(bytes, e + 16) as usize,
        );
        if bits == 0 {
            return Some(min);
        }
        let bit = (row % VER_BLOCK) * bits;
        let start = off.checked_add(bit / 8)?;
        let mut w = [0u8; 16];
        let n = (bit % 8).checked_add(bits)?.div_ceil(8);
        w.get_mut(..n)?
            .copy_from_slice(bytes.get(start..start.checked_add(n)?)?);
        let x = (u128::from_le_bytes(w) >> (bit % 8)) as u64;
        let mask = if bits >= 64 { u64::MAX } else { (1u64 << bits) - 1 };
        Some(min.wrapping_add(x & mask))
    }

    fn read_ver(&self, row: usize) -> Option<(u64, u64)> {
        if row >= self.rows {
            return None;
        }
        Some((self.packed(self.vers_dir, row)?, self.packed(self.seqs_dir, row)?))
    }

    fn ver(&self, row: usize) -> (u64, u64) {
        match row < self.rows {
            true => read_or_end(self.read_ver(row).ok_or_else(|| damaged(row)), (1, 0)),
            false => (1, 0),
        }
    }

    fn row_of(&self, id: &[u8]) -> Option<u32> {
        if self.rows == 0 {
            return None;
        }
        let h = slot_hash(id);
        let fp = fingerprint(h, self.rowbits);
        let rmask = if self.rowbits >= 32 {
            u32::MAX
        } else {
            (1u32 << self.rowbits) - 1
        };
        let bytes = self.bytes();
        let at = home(h, self.cap);
        if let Some(c) = self.crowd_of(at) {
            return self.in_crowd(&c, id);
        }
        let mut s = at;
        let mut buf = Vec::new();
        let mut others = 0;
        for step in 0..self.cap {
            if others == NEAR || step == Crowd::LONG {
                return self.in_crowd(&self.new_crowd(at), id);
            }
            let v = u32_at(bytes, self.table_at + s * 4);
            if v == 0 {
                return None;
            }
            if v & !rmask == fp {
                let row = (v & rmask) - 1;
                if self.id_into(row as usize, &mut buf) && buf == id {
                    return Some(row);
                }
                others += 1;
            }
            s = if s + 1 == self.cap { 0 } else { s + 1 };
        }
        None
    }
}

impl MappedIds {
    fn crowd_of(&self, slot: usize) -> Option<Arc<Crowd>> {
        let all = self.crowds.read().unwrap_or_else(|p| p.into_inner());
        let has = |c: &&Arc<Crowd>| (slot + self.cap - c.start) % self.cap < c.len;
        all.iter().find(has).cloned()
    }

    /// The run of taken slots around `at`, with its rows by another hash.
    #[cold]
    fn new_crowd(&self, at: usize) -> Arc<Crowd> {
        let bytes = self.bytes();
        let slot = |s: usize| u32_at(bytes, self.table_at + s * 4);
        let before = (1..self.cap)
            .take_while(|i| slot((at + self.cap - i) % self.cap) != 0)
            .count();
        let start = (at + self.cap - before) % self.cap;
        let taken = (0..self.cap)
            .map(|i| slot((start + i) % self.cap))
            .take_while(|v| *v != 0);
        let rmask = if self.rowbits >= 32 {
            u32::MAX
        } else {
            (1u32 << self.rowbits) - 1
        };
        let mut c = Crowd {
            start,
            len: 0,
            seed: Default::default(),
            rows: Vec::new(),
        };
        let mut buf = Vec::new();
        for v in taken {
            crate::util::paced(1);
            c.len += 1;
            let row = (v & rmask).wrapping_sub(1);
            if self.id_into(row as usize, &mut buf) {
                c.rows.push((c.hash(&buf), row));
            }
        }
        c.rows.sort_unstable();
        let c = Arc::new(c);
        let mut all = self.crowds.write().unwrap_or_else(|p| p.into_inner());
        if all.iter().all(|o| o.start != start) {
            all.push(c.clone());
        }
        c
    }

    fn in_crowd(&self, c: &Crowd, id: &[u8]) -> Option<u32> {
        let h = c.hash(id);
        let from = c.rows.partition_point(|r| r.0 < h);
        let mut buf = Vec::new();
        let same = c.rows[from..].iter().take_while(|r| r.0 == h).map(|r| r.1);
        same.into_iter()
            .find(|r| self.id_into(*r as usize, &mut buf) && buf == id)
    }
}

fn damaged(row: usize) -> EsError {
    let why = format!("the id of row {row} of a segment cannot be read");
    EsError::new(500, "corrupt_index_exception", why)
}

/// What was read of an id file. Where that fails nobody may go on as if the id was not there: a
/// document would be made a second time.
fn read_or_end<T>(r: EsResult<T>, else_: T) -> T {
    r.unwrap_or_else(|e| {
        rdb_common::log!(Module::Core, Level::Error, "an id file cannot be read"; error = e.reason.as_str());
        if crate::memgov::may_raise() {
            crate::memgov::raise(e);
        }
        else_
    })
}

fn u64_at(b: &[u8], i: usize) -> u64 {
    b.get(i..i + 8)
        .map_or(0, |s| u64::from_le_bytes(s.try_into().unwrap_or_default()))
}

fn u32_at(b: &[u8], i: usize) -> u32 {
    b.get(i..i + 4)
        .map_or(0, |s| u32::from_le_bytes(s.try_into().unwrap_or_default()))
}

/// Rows strictly ascending, inside the table, over a span at most a few times their number (one read of the
/// span costs less than a read per row).
fn dense_run(rows: &[u32], n: usize) -> bool {
    let (lo, hi) = (rows[0] as usize, rows[rows.len() - 1] as usize);
    hi < n && lo <= hi && hi - lo < rows.len() * 8 + 64 && rows.windows(2).all(|w| w[0] < w[1])
}

/// Reads ids of rows one after another: rows that ascend within an id block continue the decoding where the
/// previous one stopped (merges, pages of hits in row order).
pub struct IdCursor<'a> {
    t: &'a IdTable,
    /// (block, index in it, where the next entry starts) of the id in `buf`
    at: Option<(usize, usize, usize)>,
    buf: Vec<u8>,
}

impl IdCursor<'_> {
    /// The `_id` of a row as bytes, its version and its seq_no, for what is written anew and replaces this table:
    /// an error, and not an empty id, if they cannot be read.
    pub fn read(&mut self, row: u32) -> EsResult<(&[u8], u64, u64)> {
        let damaged = || damaged(row as usize);
        let (v, q) = match self.t {
            IdTable::Mapped(m) => m.read_ver(row as usize).ok_or_else(damaged)?,
            t => t.ver(row),
        };
        self.step(row);
        if self.at.is_none() && matches!(self.t, IdTable::Mapped(_)) {
            return Err(damaged());
        }
        Ok((&self.buf, v, q))
    }

    /// The `_id` of a row as bytes (empty if it cannot be read).
    pub fn get(&mut self, row: u32) -> &[u8] {
        self.step(row);
        if self.at.is_none() && (row as usize) < self.t.len() && matches!(self.t, IdTable::Mapped(_)) {
            read_or_end(Err(damaged(row as usize)), ());
        }
        &self.buf
    }

    /// Brings `buf` to the id of a row; `at` is `None` where it cannot be read.
    fn step(&mut self, row: u32) -> &[u8] {
        let IdTable::Mapped(m) = self.t else {
            self.buf.clear();
            self.buf.extend_from_slice(self.t.id(row).as_bytes());
            return &self.buf;
        };
        let row = row as usize;
        if row >= m.rows {
            self.at = None;
            self.buf.clear();
            return &self.buf;
        }
        let (b, i) = (row / ID_BLOCK, row % ID_BLOCK);
        let next = match self.at {
            Some((cb, ci, _)) if cb == b && ci == i => return &self.buf,
            Some((cb, ci, pos)) if cb == b && ci < i => m.decode(b, ci + 1, i, pos, &mut self.buf),
            _ => m.decode(b, 0, i, 0, &mut self.buf),
        };
        match next {
            Some(pos) => self.at = Some((b, i, pos)),
            None => {
                self.at = None;
                self.buf.clear();
            }
        }
        &self.buf
    }
}

#[allow(clippy::len_without_is_empty)]
impl IdTable {
    pub fn mem(ids: Vec<Box<str>>, vers: Vec<(u64, u64)>) -> IdTable {
        let map = ids.iter().enumerate().map(|(r, s)| (s.clone(), r as u32)).collect();
        IdTable::Mem { ids, vers, map }
    }

    pub fn empty() -> IdTable {
        IdTable::mem(Vec::new(), Vec::new())
    }

    /// Opens the id file: version 2 is mapped, version 1 has only its header and sparse index read.
    pub fn open(storage: Arc<dyn Storage>, path: &str) -> EsResult<IdTable> {
        let head = storage.read_at(path, 0, 8).map_err(io)?;
        if head.as_slice() == MAGIC2 {
            let map = storage.map(path).map_err(io)?;
            return Ok(IdTable::Mapped(MappedIds::open(map, path)?));
        }
        if u32::from_le_bytes(head[0..4].try_into().unwrap_or_default()) != MAGIC {
            return Err(io(format!("{path}: bad magic")));
        }
        let rows = u32::from_le_bytes(head[4..8].try_into().unwrap_or_default()) as usize;
        let mut f = FileIds {
            file: storage.open_read(path).map_err(io)?,
            storage,
            path: path.to_string(),
            rows,
            sparse: Vec::new(),
        };
        let n = rows.div_ceil(STRIDE);
        let at = f.lookup_at()? + (rows * ENTRY) as u64;
        let raw = f.read(at, n * 8)?;
        f.sparse = (0..n).map(|i| u64_at(&raw, i * 8)).collect();
        Ok(IdTable::File(f))
    }

    pub fn is_file(&self) -> bool {
        matches!(self, IdTable::File(_) | IdTable::Mapped(_))
    }

    pub fn len(&self) -> usize {
        match self {
            IdTable::Mem { ids, .. } => ids.len(),
            IdTable::File(f) => f.rows,
            IdTable::Mapped(m) => m.rows,
        }
    }

    /// A cursor for reading ids row after row.
    pub fn cursor(&self) -> IdCursor<'_> {
        IdCursor {
            t: self,
            at: None,
            buf: Vec::new(),
        }
    }

    /// The `_id` of a row ("" if it cannot be read).
    pub fn id(&self, row: u32) -> Box<str> {
        match self {
            IdTable::Mem { ids, .. } => ids.get(row as usize).cloned().unwrap_or_default(),
            IdTable::Mapped(m) => {
                let mut buf = Vec::new();
                if !m.id_into(row as usize, &mut buf) {
                    return Box::default();
                }
                String::from_utf8_lossy(&buf).into()
            }
            IdTable::File(f) => {
                if row as usize >= f.rows {
                    return Box::default();
                }
                let r = (|| -> EsResult<Box<str>> {
                    let o = f.read(f.offs_at() + row as u64 * 8, 16)?;
                    let (a, b) = (u64_at(&o, 0), u64_at(&o, 8));
                    let s = f.read(f.bytes_at() + a, b.saturating_sub(a) as usize)?;
                    Ok(String::from_utf8_lossy(&s).into())
                })();
                read_or_end(r, Box::default())
            }
        }
    }

    /// The `_id`s of rows (as [`IdTable::id`] gives them, in the order of `rows`). Rows that ascend over a
    /// short span (a page of a `_doc` scroll, rows of one segment) are read with two reads in all instead of
    /// two per row from a version 1 file, and decoded block by block from a version 2 one.
    pub fn ids(&self, rows: &[u32]) -> Vec<Box<str>> {
        if let IdTable::Mapped(_) = self {
            let mut c = self.cursor();
            return rows.iter().map(|&r| String::from_utf8_lossy(c.get(r)).into()).collect();
        }
        let IdTable::File(f) = self else {
            return rows.iter().map(|&r| self.id(r)).collect();
        };
        let (Some(&lo), Some(&hi)) = (rows.first(), rows.last()) else {
            return Vec::new();
        };
        if rows.len() < 4 || !dense_run(rows, f.rows) {
            return rows.iter().map(|&r| self.id(r)).collect();
        }
        let r = (|| -> EsResult<Vec<Box<str>>> {
            let span = (hi - lo) as usize + 1;
            let o = f.read(f.offs_at() + lo as u64 * 8, (span + 1) * 8)?;
            let off = |r: u32| u64_at(&o, (r - lo) as usize * 8);
            let base = off(lo);
            let s = f.read(f.bytes_at() + base, off(hi + 1).saturating_sub(base) as usize)?;
            Ok(rows
                .iter()
                .map(|&r| {
                    let (a, b) = ((off(r) - base) as usize, (off(r + 1) - base) as usize);
                    String::from_utf8_lossy(s.get(a..b).unwrap_or_default()).into()
                })
                .collect())
        })();
        r.unwrap_or_else(|_| rows.iter().map(|&r| self.id(r)).collect())
    }

    /// (version, seq_no) of rows, read like [`IdTable::ids`].
    pub fn vers(&self, rows: &[u32]) -> Vec<(u64, u64)> {
        let IdTable::File(f) = self else {
            return rows.iter().map(|&r| self.ver(r)).collect();
        };
        let (Some(&lo), Some(&hi)) = (rows.first(), rows.last()) else {
            return Vec::new();
        };
        if rows.len() < 4 || !dense_run(rows, f.rows) {
            return rows.iter().map(|&r| self.ver(r)).collect();
        }
        match f.read(f.vers_at() + lo as u64 * 16, (hi - lo) as usize * 16 + 16) {
            Ok(b) => rows
                .iter()
                .map(|&r| {
                    let i = (r - lo) as usize * 16;
                    (u64_at(&b, i), u64_at(&b, i + 8))
                })
                .collect(),
            Err(_) => rows.iter().map(|&r| self.ver(r)).collect(),
        }
    }

    /// (version, seq_no) of a row.
    pub fn ver(&self, row: u32) -> (u64, u64) {
        match self {
            IdTable::Mem { vers, .. } => vers.get(row as usize).copied().unwrap_or((1, 0)),
            IdTable::Mapped(m) => m.ver(row as usize),
            IdTable::File(f) => {
                if row as usize >= f.rows {
                    return (1, 0);
                }
                let b = f.read(f.vers_at() + row as u64 * 16, 16);
                read_or_end(b.map(|b| (u64_at(&b, 0), u64_at(&b, 8))), (1, 0))
            }
        }
    }

    /// The row with this `_id`.
    pub fn row_of(&self, id: &str) -> Option<u32> {
        match self {
            IdTable::Mem { map, .. } => map.get(id).copied(),
            IdTable::Mapped(m) => m.row_of(id.as_bytes()),
            IdTable::File(f) => {
                if f.rows == 0 {
                    return None;
                }
                let h = id_hash(id);
                // blocks whose first hash is <= h, starting from the last block that begins below h
                // (equal hashes may continue from the previous block)
                let mut b = f.sparse.partition_point(|&x| x < h).saturating_sub(1);
                let at = read_or_end(f.lookup_at().map(Some), None)?;
                while b < f.sparse.len() && f.sparse[b] <= h {
                    let start = b * STRIDE;
                    let n = STRIDE.min(f.rows - start);
                    let raw = read_or_end(f.read(at + (start * ENTRY) as u64, n * ENTRY).map(Some), None)?;
                    for i in 0..n {
                        let eh = u64_at(&raw, i * ENTRY);
                        if eh == h {
                            let row = u32::from_le_bytes(raw[i * ENTRY + 8..i * ENTRY + 12].try_into().ok()?);
                            if &*self.id(row) == id {
                                return Some(row);
                            }
                        } else if eh > h {
                            return None;
                        }
                    }
                    b += 1;
                }
                None
            }
        }
    }

    /// All ids, in row order (sorting by `_id`, replicas).
    pub fn all_ids(&self) -> EsResult<Vec<Box<str>>> {
        match self {
            IdTable::Mem { ids, .. } => Ok(ids.clone()),
            IdTable::Mapped(m) => {
                let mut c = self.cursor();
                let all = (0..m.rows as u32).map(|r| Ok(String::from_utf8_lossy(c.read(r)?.0).into()));
                all.collect()
            }
            IdTable::File(f) => {
                let offs = f.read(f.offs_at(), (f.rows + 1) * 8)?;
                let total = u64_at(&offs, f.rows * 8) as usize;
                let bytes = f.read(f.bytes_at(), total)?;
                Ok((0..f.rows)
                    .map(|r| {
                        let (a, b) = (u64_at(&offs, r * 8) as usize, u64_at(&offs, r * 8 + 8) as usize);
                        String::from_utf8_lossy(bytes.get(a..b).unwrap_or_default()).into()
                    })
                    .collect())
            }
        }
    }

    /// All (version, seq_no), in row order.
    pub fn all_vers(&self) -> EsResult<Vec<(u64, u64)>> {
        match self {
            IdTable::Mem { vers, .. } => Ok(vers.clone()),
            IdTable::Mapped(m) => {
                let all = (0..m.rows).map(|r| m.read_ver(r).ok_or_else(|| damaged(r)));
                all.collect()
            }
            IdTable::File(f) => {
                let b = f.read(f.vers_at(), f.rows * 16)?;
                Ok((0..f.rows)
                    .map(|r| (u64_at(&b, r * 16), u64_at(&b, r * 16 + 8)))
                    .collect())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(t: &IdTable, ids: &[Box<str>], vers: &[(u64, u64)]) {
        let n = ids.len();
        assert_eq!(t.len(), n);
        for i in (0..n)
            .step_by(7)
            .chain([0, 1, 63, 64, n.saturating_sub(1)])
            .filter(|&i| i < n)
        {
            assert_eq!(t.id(i as u32), ids[i]);
            assert_eq!(t.ver(i as u32), vers[i], "{i}");
            assert_eq!(t.row_of(&ids[i]), Some(i as u32));
        }
        assert_eq!(t.row_of("nope"), None);
        if !ids.iter().any(|s| s.is_empty()) {
            assert_eq!(t.row_of(""), None);
        }
        // batched reads equal the per-row ones: runs, gaps, descending and repeated rows, rows past the end
        let n32 = n as u32;
        let sets: Vec<Vec<u32>> = vec![
            (0..n32).collect(),
            (100..300).step_by(3).collect(),
            vec![5, 6, 7, 900],
            (0..10).rev().collect(),
            vec![1, 1, 2, 3, 4],
            vec![990, 995, 999, 1000, 1001],
            vec![],
        ];
        for rows in sets {
            let want: Vec<Box<str>> = rows.iter().map(|&r| t.id(r)).collect();
            assert_eq!(t.ids(&rows), want, "{rows:?}");
            let want: Vec<(u64, u64)> = rows.iter().map(|&r| t.ver(r)).collect();
            assert_eq!(t.vers(&rows), want, "{rows:?}");
            let mut c = t.cursor();
            for (k, &r) in rows.iter().enumerate() {
                assert_eq!(c.get(r), t.id(r).as_bytes(), "{rows:?} {k}");
            }
        }
        assert_eq!(t.all_ids().unwrap(), ids);
        assert_eq!(t.all_vers().unwrap(), vers);
    }

    /// Ids that were chosen so that all begin at a few slots of the table are written and found without walking past all
    /// the others each time.
    #[test]
    fn ids_with_one_place_in_the_table() {
        const N: usize = 60_000;
        let cap = capacity(N);
        let near = |i: &u64| home(slot_hash(format!("{i}").as_bytes()), cap) < cap / 100;
        let ids: Vec<Box<str>> = (0..).filter(near).take(N).map(|i| format!("{i}").into()).collect();
        let vers = vec![(1, 1); N];
        let st: Arc<dyn Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let began = std::time::Instant::now();
        write(&*st, "c.ids", &ids, &vers).unwrap();
        let t = IdTable::open(st, "c.ids").unwrap();
        for (r, id) in ids.iter().enumerate() {
            assert_eq!(t.row_of(id), Some(r as u32));
            assert_eq!(t.row_of(&format!("x{id}")), None);
        }
        let IdTable::Mapped(m) = &t else { panic!() };
        let crowds = m.crowds.read().unwrap();
        assert!(crowds.len() == 1 && crowds[0].len >= N, "{}", crowds.len());
        // (walking, it is 60 000 * 60 000 / 2 slots, three times)
        eprintln!("crowd: {:?}", began.elapsed());
        // the table of ids as they usually are is the one that is written without any of this
        let ids: Vec<Box<str>> = (0..5000).map(|i| format!("doc-{i}").into()).collect();
        let st: Arc<dyn Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        write(&*st, "u.ids", &ids, &vec![(1, 1); 5000]).unwrap();
        let t = IdTable::open(st, "u.ids").unwrap();
        assert!((0..5000).all(|r| t.row_of(&ids[r]) == Some(r as u32)));
        let IdTable::Mapped(m) = &t else { panic!() };
        assert!(m.crowds.read().unwrap().is_empty());
    }

    #[test]
    fn round_trip_and_lookup() {
        let st: Arc<dyn Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let ids: Vec<Box<str>> = (0..1000).map(|i| format!("doc-{i}").into()).collect();
        let vers: Vec<(u64, u64)> = (0..1000).map(|i| (i as u64 % 3 + 1, i as u64 * 2)).collect();
        write(&*st, "a.ids", &ids, &vers).unwrap();
        write_v1(&*st, "a1.ids", &ids, &vers).unwrap();
        let t = IdTable::open(st.clone(), "a.ids").unwrap();
        assert!(matches!(t, IdTable::Mapped(_)));
        check(&t, &ids, &vers);
        let t1 = IdTable::open(st.clone(), "a1.ids").unwrap();
        assert!(matches!(t1, IdTable::File(_)));
        check(&t1, &ids, &vers);
        check(&IdTable::mem(ids.clone(), vers.clone()), &ids, &vers);
        for p in ["e.ids", "e1.ids"] {
            if p == "e.ids" {
                write(&*st, p, &[], &[]).unwrap();
            } else {
                write_v1(&*st, p, &[], &[]).unwrap();
            }
            let e = IdTable::open(st.clone(), p).unwrap();
            assert_eq!((e.len(), e.row_of("x"), e.all_ids().unwrap().len()), (0, None, 0));
        }
    }

    /// Ids of every shape (auto ids sharing long prefixes, empty, long, unicode, prefixes of each other),
    /// versions and seq_nos over the whole u64 range and constant ones, row counts around block sizes.
    #[test]
    fn shapes_and_sizes() {
        let st: Arc<dyn Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut rnd = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for n in [1usize, 2, 63, 64, 65, 1023, 1024, 1025, 5000] {
            let mut ids: Vec<Box<str>> = Vec::with_capacity(n);
            for i in 0..n {
                let s = match i % 7 {
                    0 => format!("AaJLXPJ2AAAA{:08x}", i),
                    1 => String::new(),
                    2 => "é".repeat(1 + i % 300),
                    3 => format!("p{}", "q".repeat(i % 5)),
                    4 => format!("{}", rnd()),
                    5 => format!("AaJLXPJ2AAAA{:08x}x", i - 5),
                    _ => format!("doc{i}"),
                };
                ids.push(s.into());
            }
            ids.sort();
            ids.dedup();
            let m = ids.len();
            let vers: Vec<(u64, u64)> = (0..m)
                .map(|i| match n % 3 {
                    0 => (1, i as u64),
                    1 => (rnd(), rnd() >> (i % 64)),
                    _ => (u64::MAX - i as u64 % 2, 42),
                })
                .collect();
            write(&*st, "s.ids", &ids, &vers).unwrap();
            let t = IdTable::open(st.clone(), "s.ids").unwrap();
            check(&t, &ids, &vers);
        }
    }

    #[test]
    fn a_damaged_id_is_an_error_for_what_is_written_anew() {
        let st: Arc<dyn Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let ids: Vec<Box<str>> = (0..200).map(|i| format!("doc-{i}").into()).collect();
        let vers: Vec<(u64, u64)> = (0..200).map(|i| (1 + i % 3, i)).collect();
        write(&*st, "d.ids", &ids, &vers).unwrap();
        let good = IdTable::open(st.clone(), "d.ids").unwrap();
        let mut c = good.cursor();
        for (r, id) in ids.iter().enumerate() {
            assert_eq!(c.read(r as u32).unwrap(), (id.as_bytes(), vers[r].0, vers[r].1));
        }
        assert!(c.read(200).is_err());
        // the first entry of the second block says it shares bytes with one before it
        let mut b = st.read_all("d.ids").unwrap();
        let IdTable::Mapped(m) = &good else { panic!() };
        let at = u64_at(&b, m.offs_at + 8) as usize;
        b[at] = 100;
        st.put("bad.ids", &b).unwrap();
        let bad = IdTable::open(st, "bad.ids").unwrap();
        let mut c = bad.cursor();
        assert!(c.read(ID_BLOCK as u32 - 1).is_ok());
        let e = c.read(ID_BLOCK as u32 + 3).unwrap_err();
        assert_eq!(e.typ, "corrupt_index_exception");
        assert!(c.read(2 * ID_BLOCK as u32).is_ok());
        // (and not one that is not there, wherever it is looked for)
        let row = ID_BLOCK as u32 + 3;
        let lost = |f: &dyn Fn()| {
            crate::memgov::job(|| {
                f();
                Ok(())
            })
        };
        assert!(lost(&|| drop(bad.id(row))).is_err());
        assert!(lost(&|| assert!(bad.row_of(&format!("doc-{row}")).is_none())).is_err());
        assert!(bad.all_ids().is_err());
        assert!(lost(&|| drop(bad.id(0))).is_ok());
    }

    #[test]
    fn corrupt_files_fail_to_open() {
        let st: Arc<dyn Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let ids: Vec<Box<str>> = (0..100).map(|i| format!("d{i}").into()).collect();
        write(&*st, "c.ids", &ids, &[]).unwrap();
        let good = st.read_all("c.ids").unwrap();
        for cut in [9, good.len() / 2, good.len() - 1] {
            st.put("t.ids", &good[..cut]).unwrap();
            assert!(IdTable::open(st.clone(), "t.ids").is_err(), "{cut}");
        }
        let mut bad = good.clone();
        let f = bad.len() - FOOTER;
        bad[f + 8] ^= 1; // capacity
        st.put("t.ids", &bad).unwrap();
        assert!(IdTable::open(st.clone(), "t.ids").is_err());
    }

    /// Size and lookup cost on auto-id shaped ids (run with `--ignored --nocapture`).
    #[test]
    #[ignore]
    fn size_and_speed() {
        let st: Arc<dyn Storage> = Arc::new(rdb_format::storage::MemStorage::new());
        let n = 1_000_000;
        let ids: Vec<Box<str>> = (0..n)
            .map(|i: u64| format!("AaJLXPJ2AAAA{:08x}", i.wrapping_mul(0x9e37_79b9) >> 8).into())
            .collect();
        let vers: Vec<(u64, u64)> = (0..n).map(|i| (1, i)).collect();
        write(&*st, "b.ids", &ids, &vers).unwrap();
        write_v1(&*st, "b1.ids", &ids, &vers).unwrap();
        for p in ["b.ids", "b1.ids"] {
            let t = IdTable::open(st.clone(), p).unwrap();
            let size = st.size(p).unwrap();
            let t0 = std::time::Instant::now();
            let mut hit = 0;
            for i in (0..n).step_by(7) {
                hit += t.row_of(&ids[i as usize]).is_some() as usize;
                hit += t.row_of(&format!("x{i}")).is_some() as usize;
            }
            let per = t0.elapsed().as_nanos() as f64 / (2 * n.div_ceil(7)) as f64;
            eprintln!("{p}: {:.2} B/row, lookup {per:.0} ns, {hit}", size as f64 / n as f64);
        }
    }
}
