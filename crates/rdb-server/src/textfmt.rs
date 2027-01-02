//! Text index file format v3 (plan task 6.1): `{base}.tx{col}c`, magic `RTXD0003`, read through a file mapping.
//!
//! Layout (sections in file order, located by the fixed trailer at the end):
//! - magic `RTXD0003`;
//! - norms: one byte per row (Lucene `SmallFloat` length norm, 0 = no indexed token);
//! - `present`: the rows that have a value of the field (Roaring portable format);
//! - postings, per term in dictionary order:
//!   - `df < 128`: one vint block, per document `vint(delta << 1 | (freq == 1))` then `vint(freq)` when not 1
//!     (`delta` = doc − previous doc − 1, the first doc as is);
//!   - `df >= 128`: a skip table, per block of 128 documents [`SKIP_BYTES`] bytes: last doc `u32`, offset of the
//!     block after the table `u32`, offset of the block's positions in the term's positions `u64`, maximum
//!     frequency `u32`, minimum norm `u8`, 1 when the bounds below are there `u8`, 2 bytes padding; then the blocks: doc delta width `u8`, frequency
//!     width `u8`, the doc deltas bit-packed (`delta` as above, against the last doc of the previous block), the
//!     frequencies − 1 bit-packed (width 0: every frequency is 1); after the last block the bounds (since 1.4.0;
//!     readers before it do not look there): the mean length of a document the writer reckoned with `f32`, then per
//!     block the frequency `u16` (65535: the maximum of the block) and the norm `u8` of its document that scores
//!     best with that mean, then the same per [`GROUP`] blocks, the frequency as `u32`;
//! - positions, per term, per document in doc order: the first position, then the deltas, as vints (the gap
//!   between the values of an array is `POSITION_GAP` = 100, as before);
//! - dictionary: blocks of [`DICT_BLOCK`] terms, front-coded: per term `vint(shared prefix)`, `vint(suffix
//!   length)`, suffix, `vint(df)`, `vint(ttf − df)`, `vint(postings offset)`, `vint(positions offset)` (offsets
//!   relative to their section; absolute for the first term of a block, deltas from the previous term after);
//! - block index: the offset of every dictionary block in the dictionary section (`u64`, one more at the end);
//! - trailer ([`TRAILER`] bytes): rows, flags, term count, doc_count, sum_ttf, section offsets, block count,
//!   end magic.
//!
//! Bit-packed values are read 8 bytes at a time: every block is followed by at least 8 bytes of the file (the
//! trailer is longer than that), which the reader checks once per block.

use crate::error::{EsError, EsResult};
use crate::text::Bm25;
use rdb_common::sync::Arc;
use rdb_format::storage::{Mapped, Storage, StorageWrite};
use roaring::RoaringBitmap;

pub const MAGIC: &[u8; 8] = b"RTXD0003";
const END: &[u8; 8] = b"RTXD3END";
/// Documents per postings block.
pub const BLOCK: usize = 128;
/// Terms per dictionary block.
pub const DICT_BLOCK: usize = 32;
const SKIP_BYTES: usize = 24;
/// Blocks that have a bound together.
pub const GROUP: usize = 32;
const BOUND_BYTES: usize = 3;
const GROUP_BYTES: usize = 5;
const TRAILER: usize = 8 + 11 * 8 + 8;
/// No (more) document.
pub const NO_MORE: u32 = u32::MAX;

fn corrupt(path: &str, what: &str) -> EsError {
    EsError::new(500, "corrupt_index_exception", format!("{path}: text index: {what}"))
}

// ------------------------------------------------------------------------------------------ primitives

#[inline]
pub fn put_vint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Moves `i` past `n` varints of `b` without decoding them (eight bytes at a time: a varint ends at each byte
/// below 0x80); `None` if `b` ends first.
pub fn skip_vints(b: &[u8], i: &mut usize, mut n: u64) -> Option<()> {
    const HIGH: u64 = 0x8080_8080_8080_8080;
    let mut at = *i;
    while n > 0 {
        if let Some(w) = b.get(at..at + 8) {
            let w = u64::from_le_bytes(w.try_into().ok()?);
            // a set bit 7 of a byte here marks the last byte of a varint
            let ends = !w & HIGH;
            let k = ends.count_ones() as u64;
            if k < n {
                n -= k;
                at += 8;
                continue;
            }
            // the n-th end within this word
            let mut m = ends;
            for _ in 1..n {
                m &= m - 1;
            }
            at += (m.trailing_zeros() / 8) as usize + 1;
            break;
        }
        if *b.get(at)? < 0x80 {
            n -= 1;
        }
        at += 1;
    }
    *i = at;
    Some(())
}

/// Reads a vint at `*i` (advanced past it); `None` past the end of `b` or on an overlong encoding.
#[inline]
pub fn get_vint(b: &[u8], i: &mut usize) -> Option<u64> {
    let mut v = 0u64;
    let mut shift = 0u32;
    loop {
        let x = *b.get(*i)?;
        *i += 1;
        v |= ((x & 0x7f) as u64) << shift;
        if x < 0x80 {
            return Some(v);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

#[inline]
fn width(max: u32) -> u32 {
    32 - max.leading_zeros()
}

#[inline]
fn packed_len(n: usize, w: u32) -> usize {
    (n * w as usize).div_ceil(8)
}

/// Appends `vals` packed at `w` bits each (least significant bits first).
fn pack32(out: &mut Vec<u8>, vals: &[u32], w: u32) {
    if w == 0 {
        return;
    }
    let start = out.len();
    out.resize(start + packed_len(vals.len(), w) + 8, 0);
    let buf = &mut out[start..];
    let mut bit = 0usize;
    for &v in vals {
        let o = bit >> 3;
        let s = bit & 7;
        let cur = u64::from_le_bytes(buf[o..o + 8].try_into().unwrap_or([0; 8]));
        let x = cur | ((v as u64) << s);
        buf[o..o + 8].copy_from_slice(&x.to_le_bytes());
        bit += w as usize;
    }
    out.truncate(start + packed_len(vals.len(), w));
}

/// Unpacks `out.len()` values of `w` bits from `b[at..]`; the caller made sure that 8 bytes past the packed
/// data are inside `b`.
#[inline]
fn unpack32(b: &[u8], at: usize, w: u32, out: &mut [u32]) {
    if w == 0 {
        out.iter_mut().for_each(|x| *x = 0);
        return;
    }
    macro_rules! widths {
        ($($w:literal)*) => {
            match w {
                $($w if out.len() == BLOCK => return unpack_block::<$w>(b, at, out),)*
                _ => {}
            }
        };
    }
    widths!(1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16);
    let mask = if w == 32 { u32::MAX as u64 } else { (1u64 << w) - 1 };
    let mut bit = at * 8;
    for x in out.iter_mut() {
        let o = bit >> 3;
        let word = u64::from_le_bytes(b[o..o + 8].try_into().unwrap_or([0; 8]));
        *x = ((word >> (bit & 7)) & mask) as u32;
        bit += w as usize;
    }
}

/// [`unpack32`] of a whole block of a width known to the compiler: eight values are `W` bytes, so all shifts are constants.
fn unpack_block<const W: usize>(b: &[u8], at: usize, out: &mut [u32]) {
    let b = &b[at..at + BLOCK / 8 * W + 8];
    for (c, eight) in out.chunks_exact_mut(8).enumerate() {
        let from = &b[c * W..c * W + W + 8];
        for (k, x) in eight.iter_mut().enumerate() {
            let bit = k * W;
            *x = (rd_u64(from, bit / 8) >> (bit % 8)) as u32 & ((1 << W) - 1);
        }
    }
}

/// The documents of gaps (how many are left out before each), `base` the first there may be; gives the last. Eight at a
/// time by three rounds of additions, so that only one addition of eight waits for the one before it.
fn add_up(base: u32, docs: &mut [u32]) -> u32 {
    let mut d = base.wrapping_sub(1);
    let (eights, rest) = docs.as_chunks_mut::<8>();
    for e in eights {
        let mut s = e.map(|x| x.wrapping_add(1));
        for by in [1, 2, 4] {
            let was = s;
            for k in by..8 {
                s[k] = s[k].wrapping_add(was[k - by]);
            }
        }
        *e = s.map(|x| x.wrapping_add(d));
        d = d.wrapping_add(s[7]);
    }
    for x in rest {
        d = d.wrapping_add(1).wrapping_add(*x);
        *x = d;
    }
    d
}

#[inline]
fn rd_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap_or([0; 4]))
}

#[inline]
fn rd_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap_or([0; 8]))
}

/// Encodes the sorted positions of one document (first absolute, then deltas) as vints.
pub fn encode_positions(pos: &[u32], out: &mut Vec<u8>) {
    let mut prev = 0u32;
    for (i, &p) in pos.iter().enumerate() {
        put_vint(out, if i == 0 { p } else { p - prev } as u64);
        prev = p;
    }
}

// ------------------------------------------------------------------------------------------ writer

/// The document of a block or of a group that scores best for its frequency and norm.
#[derive(Clone, Copy, Default)]
struct Best {
    tf: f32,
    freq: u32,
    norm: u8,
}

impl Best {
    #[inline]
    fn or(self, o: Best) -> Best {
        if o.tf > self.tf {
            o
        } else {
            self
        }
    }
}

/// The postings of the term being written.
#[derive(Default)]
struct TermState {
    df: u32,
    ttf: u64,
    /// documents and frequencies of the block being filled
    docs: Vec<u32>,
    freqs: Vec<u32>,
    /// last doc of the blocks written so far
    prev: Option<u32>,
    blocks: Vec<u8>,
    skips: Vec<u8>,
    /// the bounds of the blocks and of the groups written so far, and what the next ones are made of
    bounds: Vec<u8>,
    groups: Vec<u8>,
    in_group: usize,
    group: Best,
    /// positions offset (relative to the term's) of the block being filled
    block_pos: u64,
    /// positions bytes of the term written so far
    pos_len: u64,
}

impl TermState {
    fn end_group(&mut self) {
        if self.in_group > 0 {
            self.groups.extend_from_slice(&self.group.freq.to_le_bytes());
            self.groups.push(self.group.norm);
            self.group = Best::default();
            self.in_group = 0;
        }
    }
}

/// Streaming writer of a v3 text index: terms in byte order, each term's documents ascending.
pub struct TextWriter<'a> {
    storage: &'a dyn Storage,
    path: String,
    tmp: String,
    pos_tmp: String,
    dict_tmp: String,
    main: Option<Box<dyn StorageWrite>>,
    /// the positions and the dictionary go to scratch files only once they outgrow their buffers (most indexes
    /// of a flush fit, and are put into the main file from memory)
    pos: Option<Box<dyn StorageWrite>>,
    dict: Option<Box<dyn StorageWrite>>,
    pos_spilled: bool,
    dict_spilled: bool,
    /// the file is in its place
    done: bool,
    main_buf: Vec<u8>,
    pos_buf: Vec<u8>,
    dict_buf: Vec<u8>,
    /// bytes written to the main file, the positions and the dictionary temporary files (buffers included)
    main_len: u64,
    pos_len: u64,
    dict_len: u64,
    norms: &'a [u8],
    rows: u32,
    approximate: bool,
    norms_off: u64,
    present_off: u64,
    present_len: u64,
    post_off: u64,
    block_offs: Vec<u64>,
    n_terms: u64,
    in_block: usize,
    last_term: Vec<u8>,
    prev_post: u64,
    prev_pos: u64,
    term: Vec<u8>,
    cur: TermState,
    sum_ttf: u64,
    scratch: Vec<u32>,
    vbuf: Vec<u8>,
    /// the tokens of a document of the field, on the average
    avgdl: f32,
}

static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl<'a> TextWriter<'a> {
    /// Starts the index file `path` of a segment of `norms.len()` rows (temporary files next to it until
    /// [`TextWriter::finish`]).
    pub fn create(
        storage: &'a dyn Storage,
        path: &str,
        norms: &'a [u8],
        present: &RoaringBitmap,
        approximate: bool,
    ) -> EsResult<TextWriter<'a>> {
        let seq = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tmp = format!("{path}.{seq}.tmp");
        let pos_tmp = format!("{path}.{seq}.p.tmp");
        let dict_tmp = format!("{path}.{seq}.t.tmp");
        let mut w = TextWriter {
            storage,
            path: path.to_string(),
            main: Some(storage.create(&tmp)?),
            // (read back into the main file by `finish` and deleted: scratch files)
            pos: None,
            dict: None,
            pos_spilled: false,
            dict_spilled: false,
            done: false,
            tmp,
            pos_tmp,
            dict_tmp,
            main_buf: Vec::with_capacity(1 << 20),
            pos_buf: Vec::with_capacity(1 << 20),
            dict_buf: Vec::with_capacity(1 << 16),
            main_len: 0,
            pos_len: 0,
            dict_len: 0,
            norms,
            rows: norms.len() as u32,
            approximate,
            norms_off: 0,
            present_off: 0,
            present_len: 0,
            post_off: 0,
            block_offs: Vec::new(),
            n_terms: 0,
            in_block: 0,
            last_term: Vec::new(),
            prev_post: 0,
            prev_pos: 0,
            term: Vec::new(),
            cur: TermState::default(),
            sum_ttf: 0,
            scratch: Vec::with_capacity(BLOCK),
            vbuf: Vec::new(),
            avgdl: {
                // (a norm stands for the lengths up to the next one: the middle of them; any mean gives true bounds, one
                // near that of the searches gives close ones)
                let len = |n: u8| match n {
                    0 => 0.0,
                    u8::MAX => crate::text::byte4_to_int(n) as f64,
                    n => (crate::text::byte4_to_int(n) as f64 + crate::text::byte4_to_int(n + 1) as f64 - 1.0) / 2.0,
                };
                let sum: f64 = norms.iter().map(|&n| len(n)).sum();
                let docs = norms.iter().filter(|n| **n > 0).count();
                ((sum / docs.max(1) as f64) as f32).max(1.0)
            },
        };
        w.main_put(MAGIC)?;
        w.norms_off = w.main_len;
        w.main_put(norms)?;
        let mut pb = Vec::new();
        present
            .serialize_into(&mut pb)
            .map_err(|e| EsError::new(500, "exception", e.to_string()))?;
        w.present_off = w.main_len;
        w.present_len = pb.len() as u64;
        w.main_put(&pb)?;
        w.post_off = w.main_len;
        Ok(w)
    }

    fn main_put(&mut self, b: &[u8]) -> EsResult<()> {
        self.main_buf.extend_from_slice(b);
        self.main_len += b.len() as u64;
        if self.main_buf.len() >= 1 << 20 {
            if let Some(w) = self.main.as_mut() {
                w.write_all(&self.main_buf)?;
            }
            self.main_buf.clear();
        }
        Ok(())
    }

    /// Writes the positions buffer to the scratch file once it is full (`force`: whatever it holds, when the
    /// file was started).
    fn pos_flush(&mut self, force: bool) -> EsResult<()> {
        if self.pos_buf.len() >= 1 << 20 || (force && self.pos_spilled) {
            if !self.pos_spilled {
                self.pos = Some(self.storage.create_scratch(&self.pos_tmp)?);
                self.pos_spilled = true;
            }
            if let Some(w) = self.pos.as_mut() {
                w.write_all(&self.pos_buf)?;
            }
            self.pos_buf.clear();
        }
        Ok(())
    }

    /// Starts the next term (greater than the previous one).
    pub fn start_term(&mut self, term: &[u8]) {
        self.term.clear();
        self.term.extend_from_slice(term);
        let c = &mut self.cur;
        c.df = 0;
        c.ttf = 0;
        c.docs.clear();
        c.freqs.clear();
        c.prev = None;
        c.blocks.clear();
        c.skips.clear();
        c.bounds.clear();
        c.groups.clear();
        c.in_group = 0;
        c.group = Best::default();
        c.block_pos = 0;
        c.pos_len = 0;
    }

    /// Adds a document of the current term (ascending) with its frequency and its positions as
    /// [`encode_positions`] writes them.
    pub fn add_doc(&mut self, doc: u32, freq: u32, positions: &[u8]) -> EsResult<()> {
        if self.cur.docs.is_empty() {
            self.cur.block_pos = self.cur.pos_len;
        }
        self.cur.docs.push(doc);
        self.cur.freqs.push(freq);
        self.cur.df += 1;
        self.cur.ttf += freq as u64;
        self.pos_buf.extend_from_slice(positions);
        self.cur.pos_len += positions.len() as u64;
        self.pos_len += positions.len() as u64;
        self.pos_flush(false)?;
        if self.cur.docs.len() == BLOCK {
            self.end_block();
        }
        Ok(())
    }

    /// Encodes the block being filled (at least one document) into the term's blocks.
    fn end_block(&mut self) {
        let c = &mut self.cur;
        let n = c.docs.len();
        let s = &mut self.scratch;
        s.clear();
        let mut prev = c.prev;
        for &d in &c.docs {
            s.push(match prev {
                None => d,
                Some(p) => d - p - 1,
            });
            prev = Some(d);
        }
        let dw = width(s.iter().copied().max().unwrap_or(0));
        let max_f = c.freqs.iter().copied().max().unwrap_or(1);
        let fw = width(max_f - 1);
        let mut min_norm = u8::MAX;
        let mut best = Best::default();
        for (&d, &f) in c.docs.iter().zip(&c.freqs) {
            let n = self.norms.get(d as usize).copied().unwrap_or(0);
            min_norm = min_norm.min(n);
            best = best.or(Best {
                tf: f as f32 * Bm25::inv_norm(self.avgdl, n),
                freq: f,
                norm: n,
            });
        }
        if c.bounds.is_empty() {
            c.bounds.extend_from_slice(&self.avgdl.to_le_bytes());
        }
        c.bounds
            .extend_from_slice(&(best.freq.min(u16::MAX as u32) as u16).to_le_bytes());
        c.bounds.push(best.norm);
        c.group = c.group.or(best);
        c.in_group += 1;
        if c.in_group == GROUP {
            c.end_group();
        }
        let last = c.docs[n - 1];
        c.skips.extend_from_slice(&last.to_le_bytes());
        c.skips.extend_from_slice(&(c.blocks.len() as u32).to_le_bytes());
        c.skips.extend_from_slice(&c.block_pos.to_le_bytes());
        c.skips.extend_from_slice(&max_f.to_le_bytes());
        c.skips.extend_from_slice(&[min_norm, 1, 0, 0]);
        c.blocks.push(dw as u8);
        c.blocks.push(fw as u8);
        pack32(&mut c.blocks, s, dw);
        s.clear();
        s.extend(c.freqs.iter().map(|f| f - 1));
        pack32(&mut c.blocks, s, fw);
        c.prev = Some(last);
        c.docs.clear();
        c.freqs.clear();
    }

    /// Ends the current term: its postings go to the file and it gets its dictionary entry. A term without
    /// documents is left out.
    pub fn finish_term(&mut self) -> EsResult<()> {
        if self.cur.df == 0 {
            return Ok(());
        }
        let post = self.main_len - self.post_off;
        let pos = self.pos_len - self.cur.pos_len;
        if (self.cur.df as usize) < BLOCK {
            let mut b = std::mem::take(&mut self.vbuf);
            b.clear();
            let mut prev: Option<u32> = None;
            for (&d, &f) in self.cur.docs.iter().zip(&self.cur.freqs) {
                let delta = match prev {
                    None => d,
                    Some(p) => d - p - 1,
                } as u64;
                put_vint(&mut b, (delta << 1) | (f == 1) as u64);
                if f != 1 {
                    put_vint(&mut b, f as u64);
                }
                prev = Some(d);
            }
            self.main_put(&b)?;
            self.vbuf = b;
        } else {
            if !self.cur.docs.is_empty() {
                self.end_block();
            }
            self.cur.end_group();
            let cur = std::mem::take(&mut self.cur);
            self.main_put(&cur.skips)?;
            self.main_put(&cur.blocks)?;
            self.main_put(&cur.bounds)?;
            self.main_put(&cur.groups)?;
            self.cur = cur;
        }
        // dictionary entry
        let first = self.in_block == 0;
        if first {
            self.block_offs.push(self.dict_len);
            self.prev_post = 0;
            self.prev_pos = 0;
        }
        let shared = if first {
            0
        } else {
            self.last_term
                .iter()
                .zip(&self.term)
                .take_while(|(a, b)| a == b)
                .count()
        };
        let d = &mut self.dict_buf;
        let at = d.len();
        put_vint(d, shared as u64);
        put_vint(d, (self.term.len() - shared) as u64);
        d.extend_from_slice(&self.term[shared..]);
        put_vint(d, self.cur.df as u64);
        put_vint(d, self.cur.ttf - self.cur.df as u64);
        put_vint(d, post - self.prev_post);
        put_vint(d, pos - self.prev_pos);
        self.dict_len += (d.len() - at) as u64;
        if d.len() >= 1 << 20 {
            if !self.dict_spilled {
                self.dict = Some(self.storage.create_scratch(&self.dict_tmp)?);
                self.dict_spilled = true;
            }
            if let Some(w) = self.dict.as_mut() {
                w.write_all(d)?;
            }
            d.clear();
        }
        self.prev_post = post;
        self.prev_pos = pos;
        std::mem::swap(&mut self.last_term, &mut self.term);
        self.in_block = (self.in_block + 1) % DICT_BLOCK;
        self.n_terms += 1;
        self.sum_ttf += self.cur.ttf;
        self.cur.df = 0;
        Ok(())
    }

    /// The sum of the frequencies of the terms written so far.
    pub fn sum_ttf(&self) -> u64 {
        self.sum_ttf
    }

    /// Writes the remaining sections and the trailer and renames the file into place.
    pub fn finish(mut self, doc_count: u64, sum_ttf: u64) -> EsResult<()> {
        self.finish_inner(doc_count, sum_ttf)?;
        self.done = true;
        Ok(())
    }

    /// Appends the `len` bytes of the scratch file `src` to the main file.
    fn copy_back(&mut self, src: &str, len: u64) -> EsResult<()> {
        let mut off = 0u64;
        while off < len {
            let n = (len - off).min(8 << 20) as usize;
            let b = self.storage.read_at(src, off, n)?;
            self.main_put(&b)?;
            off += n as u64;
        }
        Ok(())
    }

    fn finish_inner(&mut self, doc_count: u64, sum_ttf: u64) -> EsResult<()> {
        self.pos_flush(true)?;
        if self.dict_spilled {
            if let Some(w) = self.dict.as_mut() {
                w.write_all(&self.dict_buf)?;
            }
            self.dict_buf.clear();
        }
        if let Some(w) = self.pos.take() {
            w.finish()?;
        }
        if let Some(w) = self.dict.take() {
            w.finish()?;
        }
        let pos_off = self.main_len;
        // the positions, then the dictionary: read back from a scratch file, or from memory
        if self.pos_spilled {
            self.copy_back(&self.pos_tmp.clone(), self.pos_len)?;
        } else {
            let b = std::mem::take(&mut self.pos_buf);
            self.main_put(&b)?;
        }
        if self.dict_spilled {
            self.copy_back(&self.dict_tmp.clone(), self.dict_len)?;
        } else {
            let b = std::mem::take(&mut self.dict_buf);
            self.main_put(&b)?;
        }
        let dict_off = pos_off + self.pos_len;
        let index_off = self.main_len;
        let n_blocks = self.block_offs.len() as u64;
        let mut tail = Vec::with_capacity((self.block_offs.len() + 1) * 8 + TRAILER);
        for o in &self.block_offs {
            tail.extend_from_slice(&o.to_le_bytes());
        }
        tail.extend_from_slice(&self.dict_len.to_le_bytes());
        tail.extend_from_slice(&self.rows.to_le_bytes());
        tail.extend_from_slice(&(self.approximate as u32).to_le_bytes());
        for v in [
            self.n_terms,
            doc_count,
            sum_ttf,
            self.norms_off,
            self.present_off,
            self.present_len,
            self.post_off,
            pos_off,
            dict_off,
            index_off,
            n_blocks,
        ] {
            tail.extend_from_slice(&v.to_le_bytes());
        }
        tail.extend_from_slice(END);
        self.main_put(&tail)?;
        let mut w = self.main.take().ok_or_else(|| corrupt(&self.path, "writer closed"))?;
        w.write_all(&self.main_buf)?;
        self.main_buf.clear();
        w.finish()?;
        self.storage.rename_unsynced(&self.tmp, &self.path)?;
        Ok(())
    }
}

/// Whether or not it was finished, the scratch files go.
impl Drop for TextWriter<'_> {
    fn drop(&mut self) {
        (self.main, self.pos, self.dict) = (None, None, None);
        let _firm = rdb_common::sync::Firm::new();
        let all = [
            (self.pos_spilled, &self.pos_tmp),
            (self.dict_spilled, &self.dict_tmp),
            (!self.done, &self.tmp),
        ];
        for (_, f) in all.iter().filter(|(there, _)| *there) {
            let _ = self.storage.delete(f);
        }
    }
}

// ------------------------------------------------------------------------------------------ reader

/// A term's dictionary entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TermInfo {
    /// number of the term in dictionary order
    pub ord: u32,
    pub df: u32,
    pub ttf: u64,
    /// file offsets of the term's postings and positions
    pub post: u64,
    pub pos: u64,
}

/// An open v3 index file.
pub struct TextFile {
    map: Arc<dyn Mapped>,
    path: String,
    pub rows: u32,
    pub n_terms: u64,
    pub doc_count: u64,
    pub sum_ttf: u64,
    norms_off: usize,
    present_off: usize,
    present_len: usize,
    post_off: u64,
    pos_off: u64,
    dict_off: usize,
    index_off: usize,
    n_blocks: usize,
}

impl TextFile {
    /// Opens the file; `Ok(None)` when it is not a v3 index (an older format: the caller rebuilds it).
    pub fn open(storage: &dyn Storage, path: &str) -> EsResult<Option<TextFile>> {
        let map = storage.map(path)?;
        let b = map.bytes();
        if b.len() < 8 || &b[..8] != MAGIC {
            return Ok(None);
        }
        let bad = |w: &str| corrupt(path, w);
        if b.len() < 8 + TRAILER || &b[b.len() - 8..] != END {
            return Err(bad("trailer"));
        }
        let t = b.len() - TRAILER;
        let rows = rd_u32(b, t);
        // (t + 4: the flags, bit 0 the analyzer was approximate; written for tools, reading needs none)
        let v = |i: usize| rd_u64(b, t + 8 + i * 8);
        let (n_terms, doc_count, sum_ttf) = (v(0), v(1), v(2));
        let (norms_off, present_off, present_len, post_off, pos_off, dict_off, index_off, n_blocks) =
            (v(3), v(4), v(5), v(6), v(7), v(8), v(9), v(10));
        // (in order, so that what lies inside needs no look again; a sum may not run over)
        let within = |from: u64, n: u64, to: u64| from.checked_add(n).is_some_and(|end| end <= to);
        let dict = n_blocks.checked_add(1).and_then(|n| n.checked_mul(8));
        let ok = within(norms_off, u64::from(rows), present_off)
            && within(present_off, present_len, post_off)
            && post_off <= pos_off
            && pos_off <= dict_off
            && dict_off <= index_off
            && dict.is_some_and(|n| within(index_off, n, t as u64))
            && n_blocks.saturating_mul(DICT_BLOCK as u64) >= n_terms
            && (n_blocks == 0 || n_terms > (n_blocks - 1) * DICT_BLOCK as u64);
        if !ok {
            return Err(bad("section offsets"));
        }
        let f = TextFile {
            path: path.to_string(),
            rows,
            n_terms,
            doc_count,
            sum_ttf,
            norms_off: norms_off as usize,
            present_off: present_off as usize,
            present_len: present_len as usize,
            post_off,
            pos_off,
            dict_off: dict_off as usize,
            index_off: index_off as usize,
            n_blocks: n_blocks as usize,
            map,
        };
        if f.n_blocks > 0 && f.block_at(f.n_blocks) as u64 > index_off {
            return Err(bad("dictionary size"));
        }
        Ok(Some(f))
    }

    #[inline]
    pub fn bytes(&self) -> &[u8] {
        self.map.bytes()
    }

    /// The mapping and the byte range of the norms in it.
    pub fn norms_view(&self) -> (Arc<dyn Mapped>, usize, usize) {
        (self.map.clone(), self.norms_off, self.rows as usize)
    }

    /// The bytes of the terms with their postings and positions, and those of the norms with the rows that have the field.
    pub fn sizes(&self) -> (u64, u64) {
        let all = self.bytes().len() as u64;
        (all - self.post_off, self.post_off)
    }

    pub fn path(&self) -> &str {
        &self.path
    }

    pub fn norms(&self) -> &[u8] {
        &self.bytes()[self.norms_off..self.norms_off + self.rows as usize]
    }

    pub fn present(&self) -> EsResult<RoaringBitmap> {
        let b = &self.bytes()[self.present_off..self.present_off + self.present_len];
        RoaringBitmap::deserialize_from(b).map_err(|e| corrupt(&self.path, &e.to_string()))
    }

    /// File offset of dictionary block `i` (`i == n_blocks`: the end of the dictionary).
    fn block_at(&self, i: usize) -> usize {
        self.dict_off + rd_u64(self.bytes(), self.index_off + i * 8) as usize
    }

    /// The first term of dictionary block `i`.
    fn first_term(&self, i: usize) -> EsResult<&[u8]> {
        let b = self.bytes();
        let mut at = self.block_at(i);
        let bad = || corrupt(&self.path, "dictionary block");
        let _shared = get_vint(b, &mut at).ok_or_else(bad)?;
        let l = get_vint(b, &mut at).ok_or_else(bad)? as usize;
        b.get(at..at + l).ok_or_else(bad)
    }

    /// The dictionary block whose range holds `t` (the last block whose first term is <= `t`).
    fn block_of(&self, t: &[u8]) -> EsResult<usize> {
        let (mut lo, mut hi) = (0usize, self.n_blocks);
        // first block with first term > t
        while lo < hi {
            let m = (lo + hi) / 2;
            if self.first_term(m)? <= t {
                lo = m + 1;
            } else {
                hi = m;
            }
        }
        Ok(lo.saturating_sub(1))
    }

    /// Terms from the start of dictionary block `i`.
    fn iter_block(&self, i: usize) -> TermIter<'_> {
        TermIter {
            f: self,
            block: i,
            at: if i < self.n_blocks { self.block_at(i) } else { 0 },
            end: if i < self.n_blocks { self.block_at(i + 1) } else { 0 },
            in_block: 0,
            term: Vec::new(),
            info: TermInfo {
                ord: (i * DICT_BLOCK) as u32,
                df: 0,
                ttf: 0,
                post: 0,
                pos: 0,
            },
            pending: false,
        }
    }

    /// The entry of a term.
    pub fn find(&self, t: &[u8]) -> EsResult<Option<TermInfo>> {
        if self.n_blocks == 0 {
            return Ok(None);
        }
        let mut it = self.iter_block(self.block_of(t)?);
        while it.next()? {
            match it.term().cmp(t) {
                std::cmp::Ordering::Less => {}
                std::cmp::Ordering::Equal => return Ok(Some(it.info)),
                std::cmp::Ordering::Greater => return Ok(None),
            }
            if it.in_block == 0 {
                break;
            }
        }
        Ok(None)
    }

    /// The entry and the term of term number `ord`.
    pub fn by_ord(&self, ord: u32) -> EsResult<(TermInfo, Vec<u8>)> {
        if ord as u64 >= self.n_terms {
            return Err(corrupt(&self.path, &format!("no term {ord}")));
        }
        let mut it = self.iter_block(ord as usize / DICT_BLOCK);
        while it.next()? {
            if it.info.ord == ord {
                return Ok((it.info, it.term));
            }
        }
        Err(corrupt(&self.path, &format!("no term {ord}")))
    }

    /// Terms from the first one `>= start`, in dictionary order.
    pub fn terms_from(&self, start: &[u8]) -> EsResult<TermIter<'_>> {
        if self.n_blocks == 0 {
            return Ok(self.iter_block(0));
        }
        let mut it = self.iter_block(self.block_of(start)?);
        it.skip_below(start)?;
        Ok(it)
    }

    /// All terms in dictionary order.
    pub fn all_terms(&self) -> TermIter<'_> {
        self.iter_block(0)
    }

    /// A cursor over the postings of a term.
    pub fn postings(&self, ti: &TermInfo) -> EsResult<PostingsCursor<'_>> {
        PostingsCursor::new(self, ti)
    }
}

/// Dictionary terms in order (from [`TextFile::terms_from`] / [`TextFile::all_terms`]).
pub struct TermIter<'a> {
    f: &'a TextFile,
    block: usize,
    at: usize,
    end: usize,
    in_block: usize,
    term: Vec<u8>,
    info: TermInfo,
    /// the current term was read by `skip_below` and is returned by the next `next`
    pending: bool,
}

impl<'a> TermIter<'a> {
    /// Moves to the next term; `false` at the end of the dictionary.
    pub fn next(&mut self) -> EsResult<bool> {
        if self.pending {
            self.pending = false;
            return Ok(true);
        }
        self.read()
    }

    fn read(&mut self) -> EsResult<bool> {
        let f = self.f;
        if self.block >= f.n_blocks {
            return Ok(false);
        }
        if self.at >= self.end {
            self.block += 1;
            if self.block >= f.n_blocks {
                return Ok(false);
            }
            self.at = f.block_at(self.block);
            self.end = f.block_at(self.block + 1);
            self.in_block = 0;
        }
        let b = f.bytes();
        let bad = || corrupt(&f.path, "dictionary entry");
        let mut at = self.at;
        let shared = get_vint(b, &mut at).ok_or_else(bad)? as usize;
        let l = get_vint(b, &mut at).ok_or_else(bad)? as usize;
        if shared > self.term.len() || (self.in_block == 0 && shared != 0) {
            return Err(bad());
        }
        self.term.truncate(shared);
        self.term.extend_from_slice(b.get(at..at + l).ok_or_else(bad)?);
        at += l;
        let df = get_vint(b, &mut at).ok_or_else(bad)?;
        let ttf = get_vint(b, &mut at).ok_or_else(bad)? + df;
        let dp = get_vint(b, &mut at).ok_or_else(bad)?;
        let dq = get_vint(b, &mut at).ok_or_else(bad)?;
        let (post, pos) = if self.in_block == 0 {
            (f.post_off + dp, f.pos_off + dq)
        } else {
            (self.info.post + dp, self.info.pos + dq)
        };
        if df == 0 || df > u32::MAX as u64 || post >= f.pos_off || pos > f.dict_off as u64 || at > self.end {
            return Err(bad());
        }
        self.info = TermInfo {
            ord: (self.block * DICT_BLOCK + self.in_block) as u32,
            df: df as u32,
            ttf,
            post,
            pos,
        };
        self.at = at;
        self.in_block = (self.in_block + 1) % DICT_BLOCK;
        Ok(true)
    }

    /// Reads up to the first term `>= start` and holds it for the next `next`.
    fn skip_below(&mut self, start: &[u8]) -> EsResult<()> {
        while self.read()? {
            if self.term.as_slice() >= start {
                self.pending = true;
                return Ok(());
            }
        }
        Ok(())
    }

    /// The current term's bytes.
    pub fn term(&self) -> &[u8] {
        &self.term
    }

    pub fn info(&self) -> TermInfo {
        self.info
    }
}

/// A forward cursor over the postings of one term: positioned on the term's first document when created,
/// [`NO_MORE`] after the last. A corrupt block ends the cursor and is reported by [`PostingsCursor::status`].
pub struct PostingsCursor<'a> {
    b: &'a [u8],
    f: &'a TextFile,
    df: u32,
    blocked: bool,
    skip_at: usize,
    blocks_at: usize,
    nb: usize,
    pos_base: usize,
    blk: usize,
    docs: [u32; BLOCK],
    freqs: [u32; BLOCK],
    n: usize,
    i: usize,
    doc: u32,
    /// positions: `pos_at` is the start of the positions of document `pos_i` of the block
    pos_at: usize,
    pos_i: usize,
    /// start of the positions of the last document whose positions were read (`pos_i - 1`)
    last_pos_at: usize,
    /// bounds of a term without skip table (one block)
    one_max_freq: u32,
    one_min_norm: u8,
    /// where the bounds of the blocks and of the groups are, when the file has them
    bounds: Option<(usize, usize)>,
    mean: f32,
    bad: bool,
}

impl<'a> PostingsCursor<'a> {
    fn new(f: &'a TextFile, ti: &TermInfo) -> EsResult<PostingsCursor<'a>> {
        let b = f.bytes();
        let mut c = PostingsCursor {
            b,
            f,
            df: ti.df,
            blocked: ti.df as usize >= BLOCK,
            skip_at: ti.post as usize,
            blocks_at: 0,
            nb: (ti.df as usize).div_ceil(BLOCK),
            pos_base: ti.pos as usize,
            blk: 0,
            docs: [0; BLOCK],
            freqs: [0; BLOCK],
            n: 0,
            i: 0,
            doc: NO_MORE,
            pos_at: ti.pos as usize,
            pos_i: 0,
            last_pos_at: ti.pos as usize,
            one_max_freq: 0,
            one_min_norm: 0,
            bounds: None,
            mean: 1.0,
            bad: false,
        };
        if c.blocked {
            c.blocks_at = c.skip_at + c.nb * SKIP_BYTES;
            if c.blocks_at > f.pos_off as usize {
                return Err(corrupt(&f.path, "skip table"));
            }
            if b[c.skip_at + 21] == 1 {
                let last = c.skip_at + (c.nb - 1) * SKIP_BYTES;
                let at = c.blocks_at + rd_u32(b, last + 4) as usize;
                let n = c.df as usize - (c.nb - 1) * BLOCK;
                let end = b
                    .get(at..at + 2)
                    .map(|w| at + 2 + packed_len(n, w[0] as u32) + packed_len(n, w[1] as u32));
                let groups = end.map(|e| e + 4 + c.nb * BOUND_BYTES);
                let whole = |g: &usize| g + c.nb.div_ceil(GROUP) * GROUP_BYTES <= f.pos_off as usize;
                let groups = groups.filter(whole).ok_or_else(|| corrupt(&f.path, "bounds"))?;
                let blocks = groups - c.nb * BOUND_BYTES;
                c.bounds = Some((blocks, groups));
                c.mean = f32::from_bits(rd_u32(b, blocks - 4));
            }
            c.load_block(0);
        } else {
            let mut at = ti.post as usize;
            let mut prev: Option<u32> = None;
            let n = ti.df as usize;
            let norms = f.norms();
            let mut mn = u8::MAX;
            for j in 0..n {
                let Some(v) = get_vint(b, &mut at) else {
                    return Err(corrupt(&f.path, "postings"));
                };
                let fr = if v & 1 == 1 {
                    1
                } else {
                    get_vint(b, &mut at).ok_or_else(|| corrupt(&f.path, "postings"))? as u32
                };
                let delta = (v >> 1) as u32;
                let d = match prev {
                    None => delta,
                    Some(p) => p.wrapping_add(1).wrapping_add(delta),
                };
                if prev.is_some_and(|p| d <= p) || d >= f.rows {
                    return Err(corrupt(&f.path, "postings order"));
                }
                c.docs[j] = d;
                c.freqs[j] = fr;
                c.one_max_freq = c.one_max_freq.max(fr);
                mn = mn.min(norms[d as usize]);
                prev = Some(d);
            }
            c.one_min_norm = if n == 0 { 0 } else { mn };
            c.n = n;
            c.doc = if n == 0 { NO_MORE } else { c.docs[0] };
        }
        Ok(c)
    }

    /// Decodes block `k` (of a term with a skip table) and moves to its first document.
    fn load_block(&mut self, k: usize) {
        self.load::<true>(k)
    }

    /// `FREQS` false: without the frequencies, for who only wants the documents.
    fn load<const FREQS: bool>(&mut self, k: usize) {
        let b = self.b;
        let e = self.skip_at + k * SKIP_BYTES;
        let doc_off = rd_u32(b, e + 4) as usize;
        let pos_off = rd_u64(b, e + 8) as usize;
        let n = if k + 1 == self.nb {
            self.df as usize - k * BLOCK
        } else {
            BLOCK
        };
        let base = if k == 0 {
            0
        } else {
            rd_u32(b, e - SKIP_BYTES).wrapping_add(1)
        };
        let at = self.blocks_at + doc_off;
        let ok = at + 2 <= b.len() && {
            let (dw, fw) = (b[at] as u32, b[at + 1] as u32);
            dw <= 32 && fw <= 32 && at + 2 + packed_len(n, dw) + packed_len(n, fw) + 8 <= b.len()
        };
        if !ok {
            self.fail();
            return;
        }
        let (dw, fw) = (b[at] as u32, b[at + 1] as u32);
        unpack32(b, at + 2, dw, &mut self.docs[..n]);
        if FREQS {
            unpack32(b, at + 2 + packed_len(n, dw), fw, &mut self.freqs[..n]);
            for x in &mut self.freqs[..n] {
                *x += 1;
            }
        }
        // (gaps of 24 bits cannot run over the end of the numbers and come back: with wider ones a document may lie
        // before the one before it, or after the last)
        let sum = |docs: &[u32]| docs.iter().map(|x| u64::from(*x) + 1).sum::<u64>();
        let over = dw > 24 && u64::from(base) + sum(&self.docs[..n]) > u64::from(self.f.rows);
        let d = add_up(base, &mut self.docs[..n]);
        if d != rd_u32(b, e) || d >= self.f.rows || over {
            self.fail();
            return;
        }
        self.blk = k;
        self.n = n;
        self.i = 0;
        self.doc = self.docs[0];
        self.pos_at = self.pos_base + pos_off;
        self.last_pos_at = self.pos_at;
        self.pos_i = 0;
    }

    fn fail(&mut self) {
        self.bad = true;
        self.doc = NO_MORE;
        self.n = 0;
        self.i = 0;
        self.blk = self.nb;
    }

    /// An error when the cursor stopped on a corrupt block.
    pub fn status(&self) -> EsResult<()> {
        if self.bad {
            return Err(corrupt(&self.f.path, "postings block"));
        }
        Ok(())
    }

    /// Documents of the term.
    pub fn df(&self) -> u32 {
        self.df
    }

    #[inline]
    pub fn doc(&self) -> u32 {
        self.doc
    }

    #[inline]
    pub fn freq(&self) -> u32 {
        self.freqs[self.i]
    }

    /// The next document ([`NO_MORE`] after the last).
    #[inline]
    pub fn next(&mut self) -> u32 {
        if self.doc == NO_MORE {
            return NO_MORE;
        }
        self.i += 1;
        if self.i < self.n {
            self.doc = self.docs[self.i];
        } else if self.blocked && self.blk + 1 < self.nb {
            self.load_block(self.blk + 1);
        } else {
            self.doc = NO_MORE;
        }
        self.doc
    }

    /// The first document `>= target` (the current one when it is).
    #[inline]
    pub fn advance(&mut self, target: u32) -> u32 {
        self.go::<true>(target)
    }

    /// [`PostingsCursor::advance`] for who asks only about documents: the frequencies are not read.
    #[inline]
    pub fn advance_docs(&mut self, target: u32) -> u32 {
        self.go::<false>(target)
    }

    #[inline]
    fn go<const FREQS: bool>(&mut self, target: u32) -> u32 {
        if self.doc >= target {
            return self.doc;
        }
        if self.docs[self.n - 1] < target {
            if !self.blocked || self.blk + 1 >= self.nb {
                self.doc = NO_MORE;
                return NO_MORE;
            }
            // the first later block whose last doc is >= target
            let b = self.b;
            let last = |k: usize| rd_u32(b, self.skip_at + k * SKIP_BYTES);
            let (mut lo, mut hi) = (self.blk + 1, self.nb);
            // gallop from the next block, then binary search
            let mut step = 1;
            while lo + step < hi && last(lo + step - 1) < target {
                lo += step;
                step *= 2;
            }
            hi = hi.min(lo + step);
            while lo < hi {
                let m = (lo + hi) / 2;
                if last(m) < target {
                    lo = m + 1;
                } else {
                    hi = m;
                }
            }
            if lo >= self.nb {
                self.doc = NO_MORE;
                return NO_MORE;
            }
            self.load::<FREQS>(lo);
            if self.doc == NO_MORE {
                return NO_MORE;
            }
        }
        let docs = &self.docs[self.i..self.n];
        let j = if docs.len() > 16 {
            docs.partition_point(|&d| d < target)
        } else {
            docs.iter().position(|&d| d >= target).unwrap_or(docs.len())
        };
        self.i += j;
        self.doc = self.docs[self.i];
        self.doc
    }

    /// Positions of the current document (ascending) into `out` (cleared first).
    pub fn positions(&mut self, out: &mut Vec<u32>) -> EsResult<()> {
        out.clear();
        if self.doc == NO_MORE {
            return Ok(());
        }
        let b = self.b;
        let bad = || corrupt(&self.f.path, "positions");
        if self.pos_i == self.i + 1 {
            // (read again)
            self.pos_at = self.last_pos_at;
            self.pos_i = self.i;
        }
        if self.pos_i < self.i {
            let n: u64 = self.freqs[self.pos_i..self.i].iter().map(|f| *f as u64).sum();
            skip_vints(b, &mut self.pos_at, n).ok_or_else(bad)?;
            self.pos_i = self.i;
        }
        self.last_pos_at = self.pos_at;
        let (mut p, mut left) = (0u32, self.freqs[self.i]);
        while left > 0 {
            // (eight of one byte at once: most words are less than 128 apart)
            if let Some(eight) = b
                .get(self.pos_at..self.pos_at + 8)
                .filter(|e| left >= 8 && e.iter().all(|x| *x < 0x80))
            {
                out.extend(eight.iter().map(|x| {
                    p = p.wrapping_add(*x as u32);
                    p
                }));
                self.pos_at += 8;
                left -= 8;
                continue;
            }
            p = p.wrapping_add(get_vint(b, &mut self.pos_at).ok_or_else(bad)? as u32);
            out.push(p);
            left -= 1;
        }
        self.pos_i += 1;
        Ok(())
    }

    /// The encoded positions of the current document (as [`encode_positions`] wrote them).
    pub fn raw_positions(&mut self) -> EsResult<&'a [u8]> {
        if self.doc == NO_MORE {
            return Ok(&[]);
        }
        let b = self.b;
        let bad = || corrupt(&self.f.path, "positions");
        if self.pos_i == self.i + 1 {
            self.pos_at = self.last_pos_at;
            self.pos_i = self.i;
        }
        if self.pos_i < self.i {
            let n: u64 = self.freqs[self.pos_i..self.i].iter().map(|f| *f as u64).sum();
            skip_vints(b, &mut self.pos_at, n).ok_or_else(bad)?;
            self.pos_i = self.i;
        }
        let start = self.pos_at;
        skip_vints(b, &mut self.pos_at, self.freqs[self.i] as u64).ok_or_else(bad)?;
        self.last_pos_at = start;
        self.pos_i += 1;
        Ok(&b[start..self.pos_at])
    }

    /// Number of postings blocks (1 for a term without skip table).
    pub fn blocks(&self) -> usize {
        self.nb
    }

    /// The block the cursor is in.
    pub fn block(&self) -> usize {
        self.blk
    }

    /// Whether the cursor is on the last document of its block (or exhausted): the next one, if any, is in a
    /// later block.
    #[inline]
    pub fn last_in_block(&self) -> bool {
        self.doc == NO_MORE || self.i + 1 >= self.n
    }

    /// (last doc, maximum frequency, minimum norm) of block `k`.
    #[inline]
    pub fn block_info(&self, k: usize) -> (u32, u32, u8) {
        if !self.blocked {
            return (self.docs[self.n.max(1) - 1], self.one_max_freq, self.one_min_norm);
        }
        let e = self.skip_at + k * SKIP_BYTES;
        (rd_u32(self.b, e), rd_u32(self.b, e + 16), self.b[e + 20])
    }

    /// Whether the file has the bounds of blocks and of groups of [`GROUP`] blocks.
    #[inline]
    pub fn has_bounds(&self) -> bool {
        self.bounds.is_some()
    }

    /// The last document of block `k` (of a term with a skip table).
    #[inline]
    pub fn last_of(&self, k: usize) -> u32 {
        match self.blocked {
            true => rd_u32(self.b, self.skip_at + k * SKIP_BYTES),
            false => self.docs[self.n.max(1) - 1],
        }
    }

    /// The first block from `k` on (`k` is the cursor's block or a later one) with a document `>= target`; the number of
    /// blocks when there is none.
    #[inline]
    pub fn block_with(&self, mut k: usize, target: u32) -> usize {
        let (mut step, nb) = (1, self.nb);
        if k >= nb || self.last_of(k) >= target {
            return k;
        }
        while k + step < nb && self.last_of(k + step) < target {
            k += step;
            step *= 2;
        }
        // (`k` ends before the target, `hi` does not or is past the end)
        let mut hi = (k + step).min(nb);
        let mut lo = k + 1;
        while lo < hi {
            let m = (lo + hi) / 2;
            match self.last_of(m) < target {
                true => lo = m + 1,
                false => hi = m,
            }
        }
        lo
    }

    /// An upper bound of the scores `sim` gives the documents of block `k`.
    #[inline]
    pub fn block_bound(&self, k: usize, sim: &Bm25) -> f32 {
        let Some((at, _)) = self.bounds else {
            let (_, max, least) = self.block_info(k);
            return sim.score(max as f32, least);
        };
        let p = &self.b[at + k * BOUND_BYTES..][..BOUND_BYTES];
        let freq = match u16::from_le_bytes([p[0], p[1]]) {
            u16::MAX => self.block_info(k).1,
            f => f as u32,
        };
        sim.bound(freq as f32, p[2], self.mean)
    }

    /// [`PostingsCursor::block_bound`] of the blocks of group `g`, where the file has it.
    #[inline]
    pub fn group_bound(&self, g: usize, sim: &Bm25) -> Option<f32> {
        let at = self.bounds?.1 + g * GROUP_BYTES;
        Some(sim.bound(rd_u32(self.b, at) as f32, self.b[at + 4], self.mean))
    }

    /// Gives `f` the current document and the later ones before `hi` with their frequencies, some at a time, and moves on
    /// to the first `>= hi`.
    #[inline]
    pub fn each_before(&mut self, hi: u32, mut f: impl FnMut(&[u32], &[u32])) {
        while self.doc < hi {
            let docs = &self.docs[self.i..self.n];
            let whole = docs[docs.len() - 1] < hi;
            let k = if whole {
                docs.len()
            } else {
                docs.partition_point(|&d| d < hi)
            };
            f(&docs[..k], &self.freqs[self.i..self.i + k]);
            if !whole {
                self.i += k;
                self.doc = self.docs[self.i];
            } else if self.blocked && self.blk + 1 < self.nb {
                self.load_block(self.blk + 1);
            } else {
                self.doc = NO_MORE;
            }
        }
    }

    /// Sets bit `d - base` of `words` for the current document and the later ones before `hi`, where the cursor then is.
    /// (It is good for nothing else after that: the frequencies are not read.)
    pub fn set_bits(&mut self, base: u32, hi: u32, words: &mut [u64]) {
        self.runs_before(hi, |docs| {
            // (documents far apart have a word each)
            if (docs[docs.len() - 1] - docs[0]) as usize / 32 >= docs.len() {
                for &d in docs {
                    let d = d - base;
                    words[(d / 64) as usize] |= 1 << (d % 64);
                }
                return;
            }
            // (a word is written once for all its neighbours: of a frequent term several are in one)
            let (mut at, mut bits) = (0, 0u64);
            for &d in docs {
                let d = d - base;
                if (d / 64) as usize != at {
                    words[at] |= bits;
                    (at, bits) = ((d / 64) as usize, 0);
                }
                bits |= 1 << (d % 64);
            }
            words[at] |= bits;
        });
    }

    /// Sets the byte `row % ROWS` of every document before `hi` from the current one on, the end of the part of `ROWS`
    /// rows it is in, and moves to the first after it. Where the documents are close to each other this is faster than
    /// bits, of which each waits for the one before it.
    pub fn set_bytes<const ROWS: usize>(&mut self, hi: u32, bytes: &mut [u8; ROWS]) {
        self.runs_before(hi, |docs| docs.iter().for_each(|&d| bytes[d as usize % ROWS] = 1));
    }

    /// Puts the documents before `hi` from the current one on into `out`, which has room for them, and tells how many.
    pub fn docs_before(&mut self, hi: u32, out: &mut [u32]) -> usize {
        let mut n = 0;
        self.runs_before(hi, |docs| {
            out[n..n + docs.len()].copy_from_slice(docs);
            n += docs.len();
        });
        n
    }

    /// Gives `f` the documents before `hi` from the current one on, a block at a time, without their frequencies.
    #[inline]
    fn runs_before(&mut self, hi: u32, mut f: impl FnMut(&[u32])) {
        while self.doc < hi {
            let docs = &self.docs[self.i..self.n];
            let whole = docs[docs.len() - 1] < hi;
            let k = if whole {
                docs.len()
            } else {
                docs.partition_point(|&d| d < hi)
            };
            f(&docs[..k]);
            if !whole {
                self.i += k;
                self.doc = self.docs[self.i];
            } else if self.blocked && self.blk + 1 < self.nb {
                self.load::<false>(self.blk + 1);
            } else {
                self.doc = NO_MORE;
            }
        }
    }

    /// Adds the current and all later documents to `out` (the cursor ends exhausted).
    pub fn add_all(&mut self, out: &mut Vec<u32>) {
        while self.doc != NO_MORE {
            out.extend_from_slice(&self.docs[self.i..self.n]);
            self.i = self.n - 1;
            self.next();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The bound of a block and of a group is what its best document scores at least, and not much more; the rows found by
    /// bits are those found one by one.
    #[test]
    fn bounds_hold_for_every_document() {
        let rows = 40_000u32;
        let mut x = 11u64;
        let mut rnd = move |n: u64| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 33) % n
        };
        let norms: Vec<u8> = (0..rows).map(|_| 1 + rnd(50) as u8).collect();
        let present: RoaringBitmap = (0..rows).collect();
        let st = rdb_format::storage::MemStorage::new();
        let mut w = TextWriter::create(&st, "x", &norms, &present, false).unwrap();
        // (one in `every`, the last term with frequencies above what a pair holds)
        let of: Vec<(u64, u64)> = vec![(1, 5), (3, 40), (7, 2), (200, 9), (310, 9), (5000, 3), (2, 700)];
        let mut all: Vec<Vec<(u32, u32)>> = Vec::new();
        for (t, &(every, most)) in of.iter().enumerate() {
            w.start_term(format!("t{t}").as_bytes());
            let mut docs = Vec::new();
            for d in 0..rows {
                if rnd(every) == 0 {
                    let upto = 1 + rnd(most);
                    let f = 1 + rnd(upto) as u32;
                    let mut pb = Vec::new();
                    encode_positions(&(0..f).collect::<Vec<_>>(), &mut pb);
                    w.add_doc(d, f, &pb).unwrap();
                    docs.push((d, f));
                }
            }
            w.finish_term().unwrap();
            all.push(docs);
        }
        let ttf = w.sum_ttf();
        w.finish(rows as u64, ttf).unwrap();
        let f = TextFile::open(&st, "x").unwrap().unwrap();
        // (the mean of the writer, a little off it, and far off)
        for mean in [30u64, 31, 29, 60, 9] {
            let sim = Bm25::new(1.0, 1.0, 1, mean);
            for (t, docs) in all.iter().enumerate() {
                let ti = f.find(format!("t{t}").as_bytes()).unwrap().unwrap();
                let c = f.postings(&ti).unwrap();
                assert_eq!(c.has_bounds(), docs.len() >= BLOCK, "{t}");
                let of = |d: &[(u32, u32)]| {
                    d.iter()
                        .map(|&(d, f)| sim.score(f as f32, norms[d as usize]))
                        .fold(0f32, f32::max)
                };
                let mut loose = 0f64;
                for (k, d) in docs.chunks(BLOCK).enumerate() {
                    assert_eq!(c.last_of(k), d[d.len() - 1].0);
                    let (bound, best) = (c.block_bound(k, &sim), of(d));
                    assert!(bound >= best, "{t} {k}: {bound} {best}");
                    loose = loose.max((bound / best) as f64);
                }
                assert!(
                    !c.has_bounds() || mean.abs_diff(30) > 1 || loose < 1.02,
                    "{t} {mean}: {loose}"
                );
                for (g, d) in docs.chunks(BLOCK * GROUP).enumerate().filter(|_| c.has_bounds()) {
                    assert!(c.group_bound(g, &sim).unwrap() >= of(d), "{t} {g}");
                }
                for (lo, hi) in [(0, rows), (0, 1), (777, 21_003), (130, 131), (39_000, rows)] {
                    let mut c = f.postings(&ti).unwrap();
                    c.advance(lo);
                    let mut words = vec![0u64; rows as usize / 64 + 1];
                    c.set_bits(0, hi, &mut words);
                    let got: Vec<u32> = (0..rows)
                        .filter(|d| words[*d as usize / 64] >> (d % 64) & 1 == 1)
                        .collect();
                    let want: Vec<u32> = docs.iter().map(|d| d.0).filter(|d| (lo..hi).contains(d)).collect();
                    assert_eq!(got, want, "{t} {lo}..{hi}");
                    assert_eq!(c.doc(), docs.iter().map(|d| d.0).find(|d| *d >= hi).unwrap_or(NO_MORE));
                }
            }
        }
    }

    /// The bytes of an index file are pinned, for one whose positions and dictionary fit in memory and for one
    /// that goes through the scratch files (over 1 MB of each).
    /// A file without terms is checked like any other, and offsets whose sums run over are refused.
    #[test]
    fn damaged_offsets_are_an_error() {
        for terms in [0, 3] {
            let st = rdb_format::storage::MemStorage::new();
            let present: RoaringBitmap = (0..5).collect();
            let mut w = TextWriter::create(&st, "x", &[1; 5], &present, false).unwrap();
            for t in 0..terms {
                w.start_term(format!("t{t}").as_bytes());
                w.add_doc(t, 1, &[0]).unwrap();
                w.finish_term().unwrap();
            }
            w.finish(5, 5).unwrap();
            let good = st.read_all("x").unwrap();
            assert_eq!(TextFile::open(&st, "x").unwrap().unwrap().present().unwrap(), present);
            // (norms_off to n_blocks)
            for i in 3..11 {
                for v in [u64::MAX, u64::MAX / 2, u64::MAX - 7, good.len() as u64] {
                    let mut bad = good.clone();
                    let at = bad.len() - TRAILER + 8 + i * 8;
                    bad[at..at + 8].copy_from_slice(&v.to_le_bytes());
                    st.put("y", &bad).unwrap();
                    assert!(TextFile::open(&st, "y").is_err(), "{terms} terms, value {i} is {v}");
                }
            }
        }
    }

    #[test]
    fn index_file_bytes_are_pinned() {
        let mut got = Vec::new();
        for (terms, docs) in [(300usize, 40u32), (80_000, 30)] {
            let st = rdb_format::storage::MemStorage::new();
            let rows = docs as usize;
            let norms: Vec<u8> = (0..rows).map(|r| (r % 200) as u8 + 1).collect();
            let present: RoaringBitmap = (0..docs).collect();
            let mut w = TextWriter::create(&st, "x", &norms, &present, false).unwrap();
            let mut pb = Vec::new();
            for t in 0..terms {
                w.start_term(format!("term{t:08}").as_bytes());
                for d in (0..docs).filter(|d| !(d + t as u32).is_multiple_of(3)) {
                    let freq = 1 + (d + t as u32) % 4;
                    let pos: Vec<u32> = (0..freq).map(|k| k * 3 + d % 5).collect();
                    pb.clear();
                    encode_positions(&pos, &mut pb);
                    w.add_doc(d, freq, &pb).unwrap();
                }
                w.finish_term().unwrap();
            }
            let ttf = w.sum_ttf();
            w.finish(docs as u64, ttf).unwrap();
            let b = st.read_at("x", 0, st.size("x").unwrap() as usize).unwrap();
            assert_eq!(st.list("").unwrap_or_default().len(), 1, "scratch files left behind");
            got.push((b.len(), crc32fast::hash(&b)));
        }
        assert_eq!(got, [(36596, 867454670), (7427772, 1467685263)]);
    }

    #[test]
    fn skip_vints_lands_where_decoding_does() {
        let mut b = Vec::new();
        let vals: Vec<u64> = (0..500u64).map(|i| (i * 7919) % (1 << (i % 30))).collect();
        for &v in &vals {
            put_vint(&mut b, v);
        }
        for start in [0usize, 1, 3, 17, 100] {
            for n in [0u64, 1, 2, 7, 8, 9, 63, 200] {
                if start + n as usize > vals.len() {
                    continue;
                }
                let mut want = 0usize;
                for _ in 0..start {
                    get_vint(&b, &mut want).unwrap();
                }
                let mut got = want;
                for _ in 0..n {
                    get_vint(&b, &mut want).unwrap();
                }
                skip_vints(&b, &mut got, n).unwrap();
                assert_eq!(got, want, "start {start}, n {n}");
            }
        }
        let mut at = 0;
        assert!(skip_vints(&b, &mut at, vals.len() as u64 + 1).is_none());
    }
}
