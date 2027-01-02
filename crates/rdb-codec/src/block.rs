//! Column block: nulls + value vector + common compression.
//!
//! Layout (after decompression): `[presence u8] ...`
//! * `0 ALL`    — all rows set: a vector of `rows` values;
//! * `1 NONE`   — all null: nothing else (an empty block takes 2 bytes);
//! * `2 BITMAP` — bitmap (`ceil(rows/8)` bytes) + dense vector of `rows` values
//!   (a null slot holds the previous value, which is almost free for FOR/ALP/RLE and keeps random access);
//! * `3 SPARSE` — `count u32`, positions (integer vector, delta), vector of `count` values.
//! * `4 COMPACT` - bitmap + vector of the set values only (nulls make up 1/8 of the rows or more).
use crate::bitmap::Bitmap;
use crate::compress::{self, Compression};
use crate::double::{self, F64Scheme, F64View};
use crate::int::{self, IntView};
use crate::{bitpack, Rd};
use rdb_common::float::{higher, lower};
use rdb_common::{Error, Result};
use std::sync::OnceLock;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    I64,
    F64,
}

/// Block statistics for the min/max index. For F64, min/max are stored as f64 bits (NaN is not counted).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct BlockStats {
    pub null_count: u32,
    pub has_minmax: bool,
    /// The block contains NaN (not part of min/max, but when sorting NaN is the largest value).
    pub has_nan: bool,
    /// Sum of the set values of the block: for F64 — f64 bits in `sum[0]`, for I64 — i128 (low and high halves).
    /// Allows computing sum/avg over fully selected blocks without reading data.
    pub sum: [u64; 2],
    pub min: u64,
    pub max: u64,
}

const P_ALL: u8 = 0;
const P_NONE: u8 = 1;
const P_BITMAP: u8 = 2;
const P_SPARSE: u8 = 3;
/// Bitmap + only the set values (contiguous). Used when nulls make up ≥ 1/8: the value vector
/// is shorter, there are no filler runs; the value index of a row is the rank of its bit (the rank index is built on parse).
const P_COMPACT: u8 = 4;

fn presence_header(rows: usize, validity: Option<&Bitmap>, raw: &mut Vec<u8>) -> (u8, Vec<u32>) {
    let valid = validity.map_or(rows, |b| b.count_ones());
    if valid == rows {
        raw.push(P_ALL);
        (P_ALL, vec![])
    } else if valid == 0 {
        raw.push(P_NONE);
        (P_NONE, vec![])
    } else if valid * 32 <= rows {
        raw.push(P_SPARSE);
        let pos: Vec<u32> = validity
            .map(|b| b.iter_ones().map(|i| i as u32).collect())
            .unwrap_or_default();
        raw.extend_from_slice(&(pos.len() as u32).to_le_bytes());
        let p64: Vec<i64> = pos.iter().map(|p| *p as i64).collect();
        int::encode(&p64, raw);
        (P_SPARSE, pos)
    } else if (rows - valid) * 8 >= rows {
        raw.push(P_COMPACT);
        let pos: Vec<u32> = validity
            .map(|b| b.iter_ones().map(|i| i as u32).collect())
            .unwrap_or_default();
        if let Some(b) = validity {
            b.to_bytes(raw);
        }
        (P_COMPACT, pos)
    } else {
        raw.push(P_BITMAP);
        if let Some(b) = validity {
            b.to_bytes(raw);
        }
        (P_BITMAP, vec![])
    }
}

macro_rules! encode_block {
    ($name:ident, $t:ty, $zero:expr, $enc:expr, $stats:expr, $sum:expr) => {
        /// Encode a block; `validity = None` — all values set. The result is appended to `out`.
        pub fn $name(values: &[$t], validity: Option<&Bitmap>, comp: Compression, out: &mut Vec<u8>) -> BlockStats {
            let rows = values.len();
            let mut raw = Vec::with_capacity(rows * 2 + 16);
            let (p, pos) = presence_header(rows, validity, &mut raw);
            let mut stats = BlockStats {
                null_count: (rows - validity.map_or(rows, |b| b.count_ones())) as u32,
                ..Default::default()
            };
            stats.sum = $sum(values, validity);
            let vals = block_values(values, validity, p, &pos, $zero);
            if p != P_NONE {
                $stats(&vals, &mut stats);
                $enc(&vals, comp, &mut raw);
            }
            compress::wrap(comp, &raw, out);
            stats
        }
    };
}

/// The value vector stored for presence `p`: all values (ALL), none (NONE), only the set ones (SPARSE,
/// COMPACT), or a dense vector whose null slots hold the previous set value (BITMAP).
fn block_values<'a, T: Copy>(
    values: &'a [T],
    validity: Option<&Bitmap>,
    p: u8,
    pos: &[u32],
    zero: T,
) -> std::borrow::Cow<'a, [T]> {
    use std::borrow::Cow;
    match p {
        P_ALL => Cow::Borrowed(values),
        P_NONE => Cow::Owned(vec![]),
        P_SPARSE | P_COMPACT => Cow::Owned(pos.iter().map(|i| values[*i as usize]).collect()),
        _ => {
            let b = validity.unwrap_or_else(|| unreachable_bitmap());
            let mut last = b.iter_ones().next().map(|i| values[i]).unwrap_or(zero);
            let mut v = Vec::with_capacity(values.len());
            for (i, x) in values.iter().enumerate() {
                if b.get(i) {
                    last = *x;
                }
                v.push(last);
            }
            Cow::Owned(v)
        }
    }
}

fn unreachable_bitmap() -> &'static Bitmap {
    static EMPTY: OnceLock<Bitmap> = OnceLock::new();
    EMPTY.get_or_init(Bitmap::default)
}

fn stats_i64(vals: &[i64], s: &mut BlockStats) {
    if let (Some(mn), Some(mx)) = (vals.iter().min(), vals.iter().max()) {
        s.has_minmax = true;
        s.min = *mn as u64;
        s.max = *mx as u64;
    }
}
fn sum_i64(values: &[i64], validity: Option<&Bitmap>) -> [u64; 2] {
    let s: i128 = values
        .iter()
        .enumerate()
        .filter(|(i, _)| validity.is_none_or(|v| v.get(*i)))
        .map(|(_, v)| *v as i128)
        .sum();
    [s as u64, (s >> 64) as u64]
}
fn sum_f64(values: &[f64], validity: Option<&Bitmap>) -> [u64; 2] {
    [crate::simd::sum_f64(values, validity).0.to_bits(), 0]
}
fn stats_f64(vals: &[f64], s: &mut BlockStats) {
    let (mut mn, mut mx) = (f64::INFINITY, f64::NEG_INFINITY);
    let mut any = false;
    for v in vals {
        if !v.is_nan() {
            any = true;
            mn = lower(mn, *v);
            mx = higher(mx, *v);
        } else {
            s.has_nan = true;
        }
    }
    if any {
        s.has_minmax = true;
        s.min = mn.to_bits();
        s.max = mx.to_bits();
    }
}

encode_block!(
    encode_block_i64,
    i64,
    0i64,
    |v: &[i64], _c, raw: &mut Vec<u8>| int::encode(v, raw),
    stats_i64,
    sum_i64
);
encode_block!(
    encode_block_f64,
    f64,
    0f64,
    |v: &[f64], c, raw: &mut Vec<u8>| double::encode(v, F64Scheme::Auto, c, raw),
    stats_f64,
    sum_f64
);

/// Spread the set values over the rows in place: `out` holds the values of the rows `pos` (ascending,
/// below `rows`) in order; afterwards it holds `rows` values, the null slots zero. Works back to front:
/// value `k` moves to row `pos[k] >= k`, and every row written before it is above `pos[k]`, so nothing is
/// overwritten before it is read.
fn scatter_sparse<T: Copy + Default>(pos: &[u32], rows: usize, out: &mut Vec<T>) {
    debug_assert_eq!(out.len(), pos.len());
    out.resize(rows, T::default());
    for (k, &p) in pos.iter().enumerate().rev() {
        let v = out[k];
        // slot `k` is not a row written so far (those are above `pos[k] >= k`); if it is a row of a value
        // still to come, that write sets it later
        out[k] = T::default();
        out[p as usize] = v; // below `rows` (checked in parse)
    }
}

/// Like [`scatter_sparse`], with the rows given by the set bits of `bm` (`out` holds `bm.count_ones()` values).
fn scatter_bitmap<T: Copy + Default>(bm: &Bitmap, out: &mut Vec<T>) {
    let rows = bm.len();
    // values not yet placed: those of the rows before the current word
    let mut k = out.len();
    debug_assert_eq!(k, bm.count_ones());
    out.resize(rows, T::default());
    let mut tmp = [T::default(); 64];
    for (wi, &w) in bm.words().iter().enumerate().rev() {
        let base = wi * 64;
        let end = (base + 64).min(rows);
        let c = w.count_ones() as usize;
        // the word's values are `out[k - c..k]`, with `k - c <= base` (the rows before the word): they may
        // overlap the word's own slots, so they go through `tmp` unless the word is full
        if c == 64 {
            out.copy_within(k - 64..k, base);
        } else {
            tmp[..c].copy_from_slice(&out[k - c..k]);
            let dst = &mut out[base..end];
            dst.fill(T::default());
            let mut w = w;
            for v in &tmp[..c] {
                dst[w.trailing_zeros() as usize] = *v;
                w &= w - 1;
            }
        }
        k -= c;
    }
}

#[derive(Debug)]
enum Presence {
    All,
    None,
    Bitmap(Bitmap),
    Sparse(Vec<u32>),
    /// Presence map + prefix sums of ones per word (rank in O(1)).
    Compact {
        bm: Bitmap,
        ranks: Vec<u32>,
    },
}

/// Description of fast random access (without parsing headers on every access).
#[derive(Debug)]
enum Fast {
    ConstI(i64),
    ForI {
        min: i64,
        width: u32,
        off: usize,
    },
    /// RLE: `ends[k]` is the exclusive end of run `k` (value index), `values[k]` its value. Both come from
    /// parsing the vector anyway; the auto scheme picks RLE only for `runs * 4 <= n`, so at most 3 bytes per
    /// value and usually far less.
    RleI {
        ends: Vec<u32>,
        values: Vec<i64>,
    },
    Alp {
        pow: f64,
        inner: Box<Fast>,
        exc_pos: Vec<u32>,
        exc_bits: Vec<u64>,
    },
    RawF(usize),
    /// Byte-stream-split: 8 streams of `nvals` bytes from this offset of `raw`.
    BssF(usize),
    BitsI(Box<Fast>),
    /// Delta, XOR: sequential encodings without checkpoints; the block is unpacked once on the first read.
    Slow,
}

impl Fast {
    /// Extra heap of the access structure and whether reads go through the unpacked vector.
    fn heap(&self) -> (usize, bool) {
        match self {
            Fast::RleI { ends, values } => (ends.capacity() * 4 + values.capacity() * 8, false),
            Fast::Alp { inner, exc_pos, .. } => {
                let (h, slow) = inner.heap();
                (h + exc_pos.capacity() * 12, slow)
            }
            Fast::BitsI(inner) => inner.heap(),
            Fast::Slow => (0, true),
            _ => (0, false),
        }
    }
}

#[derive(Debug)]
enum Decoded {
    I(Vec<i64>),
    F(Vec<f64>),
}

/// A block in encoded form (common compression removed). These are the blocks kept in the cache:
/// random access and computations go without unpacking where possible.
#[derive(Debug)]
pub struct EncodedBlock {
    kind: Kind,
    rows: usize,
    raw: Vec<u8>,
    presence: Presence,
    values_off: usize,
    nvals: usize,
    fast: Fast,
    decoded: OnceLock<Decoded>,
}

fn fast_int(v: IntView<'_>, raw: &[u8]) -> Fast {
    match v {
        IntView::Const(c) => Fast::ConstI(c),
        IntView::For { min, width, data } => Fast::ForI {
            min,
            width,
            off: data.as_ptr() as usize - raw.as_ptr() as usize,
        },
        IntView::Rle { values, lengths } => {
            // lengths are positive and sum to the value count (checked in parse), which is below 2^24
            let mut acc = 0u32;
            let ends = lengths
                .iter()
                .map(|l| {
                    acc += *l as u32;
                    acc
                })
                .collect();
            Fast::RleI { ends, values }
        }
        IntView::Delta { .. } => Fast::Slow,
    }
}

impl EncodedBlock {
    /// Parse a block read from storage. All structure validation happens here.
    pub fn parse(kind: Kind, rows: usize, stored: &[u8]) -> Result<Self> {
        if rows > 1 << 24 {
            return Err(Error::corrupt(format!("block row count {rows} too large")));
        }
        // upper bound on the block size: presence map + worst case of the codec (8 bytes per value + 12 bytes per exception)
        let raw = compress::unwrap_bounded(stored, rows.saturating_mul(24) + 4096)?.into_owned();
        let mut r = Rd::new(&raw);
        let (presence, nvals) = match r.u8()? {
            P_ALL => (Presence::All, rows),
            P_NONE => (Presence::None, 0),
            P_BITMAP => (
                Presence::Bitmap(Bitmap::from_bytes(r.take(rows.div_ceil(8))?, rows)),
                rows,
            ),
            P_COMPACT => {
                let bm = Bitmap::from_bytes(r.take(rows.div_ceil(8))?, rows);
                let mut ranks = Vec::with_capacity(bm.words().len());
                let mut acc = 0u32;
                for w in bm.words() {
                    ranks.push(acc);
                    acc += w.count_ones();
                }
                if acc == 0 {
                    return Err(Error::corrupt("compact block without values"));
                }
                (Presence::Compact { bm, ranks }, acc as usize)
            }
            P_SPARSE => {
                let cnt = r.u32()? as usize;
                if cnt == 0 || cnt > rows {
                    return Err(Error::corrupt("sparse block count invalid"));
                }
                let mut pos = Vec::new();
                let used = int::decode(r.rest(), cnt, &mut pos)?;
                r.take(used)?;
                let mut out = Vec::with_capacity(cnt);
                let mut prev = -1i64;
                for p in pos {
                    if p <= prev || p >= rows as i64 {
                        return Err(Error::corrupt("sparse block positions invalid"));
                    }
                    prev = p;
                    out.push(p as u32);
                }
                (Presence::Sparse(out), cnt)
            }
            t => return Err(Error::corrupt(format!("unknown presence tag {t}"))),
        };
        let values_off = r.pos;
        let fast = if matches!(presence, Presence::None) {
            Fast::Slow
        } else {
            match kind {
                Kind::I64 => fast_int(IntView::parse(r.rest(), nvals)?.0, &raw),
                Kind::F64 => match F64View::parse(r.rest(), nvals)?.0 {
                    F64View::Alp {
                        pow,
                        ints,
                        exc_pos,
                        exc_bits,
                    } => Fast::Alp {
                        pow,
                        inner: Box::new(fast_int(ints, &raw)),
                        exc_pos,
                        exc_bits,
                    },
                    F64View::Raw(d) => Fast::RawF(d.as_ptr() as usize - raw.as_ptr() as usize),
                    F64View::Bss(d) => Fast::BssF(d.as_ptr() as usize - raw.as_ptr() as usize),
                    F64View::Bits(v) => Fast::BitsI(Box::new(fast_int(v, &raw))),
                    F64View::Xor(_) => Fast::Slow,
                },
            }
        };
        Ok(EncodedBlock {
            kind,
            rows,
            raw,
            presence,
            values_off,
            nvals,
            fast,
            decoded: OnceLock::new(),
        })
    }

    /// The block with every `-0.0` of it as `0.0`, for every way to read it.
    pub fn with_one_zero(mut self) -> Result<Self> {
        let negative = (-0.0f64).to_bits();
        // (where the bytes of each value have a place of their own they are changed there: encoded anew the block might
        // become one without random access)
        let of_bits = match &self.fast {
            _ if matches!(self.presence, Presence::None) => None,
            // (of the first byte of each value to the next of its bytes, and to the next value)
            Fast::RawF(off) => Some((*off, 1, 8)),
            Fast::BssF(off) => Some((*off, self.nvals, 1)),
            _ => None,
        };
        if let Some((off, byte, value)) = of_bits {
            for first in (0..self.nvals).map(|i| off + i * value) {
                let bits = (0..8).fold(0u64, |v, b| v | (self.raw[first + b * byte] as u64) << (8 * b));
                if bits == negative {
                    self.raw[first + 7 * byte] = 0;
                }
            }
            return Ok(self);
        }
        let mut values = Vec::new();
        if self.kind != Kind::F64 {
            return Ok(self);
        }
        self.decode_f64(&mut values)?;
        if !values.iter().any(|v| v.to_bits() == negative) {
            return Ok(self);
        }
        for v in &mut values {
            *v = if v.to_bits() == negative { 0.0 } else { *v };
        }
        let mut stored = Vec::new();
        encode_block_f64(&values, self.validity().as_ref(), Compression::None, &mut stored);
        Self::parse(Kind::F64, self.rows, &stored)
    }

    pub fn kind(&self) -> Kind {
        self.kind
    }
    pub fn rows(&self) -> usize {
        self.rows
    }
    /// Block memory for cache accounting. Upper estimate: for encodings without random access this
    /// already includes the unpacked vector that appears on the first random read (previously it was not counted,
    /// and the real cache memory exceeded the accounted amount several times over on wide tables).
    pub fn heap_bytes(&self) -> usize {
        let presence = match &self.presence {
            Presence::Bitmap(b) => b.heap_bytes(),
            Presence::Sparse(p) => p.capacity() * 4,
            Presence::Compact { bm, ranks } => bm.heap_bytes() + ranks.capacity() * 4,
            _ => 0,
        };
        let (access, slow) = if matches!(self.presence, Presence::None) {
            (0, false)
        } else {
            self.fast.heap()
        };
        self.raw.capacity() + 160 + presence + access + if slow { self.nvals * 8 } else { 0 }
    }
    pub fn all_null(&self) -> bool {
        matches!(self.presence, Presence::None)
    }
    /// Constant block without nulls (computation without unpacking).
    pub fn const_i64(&self) -> Option<i64> {
        match (&self.presence, &self.fast) {
            (Presence::All, Fast::ConstI(v)) => Some(*v),
            _ => None,
        }
    }

    /// Bitmap of set values; `None` — all are set.
    pub fn validity(&self) -> Option<Bitmap> {
        match &self.presence {
            Presence::All => None,
            Presence::None => Some(Bitmap::new(self.rows, false)),
            Presence::Bitmap(b) => Some(b.clone()),
            Presence::Compact { bm, .. } => Some(bm.clone()),
            Presence::Sparse(pos) => {
                let mut b = Bitmap::new(self.rows, false);
                for p in pos {
                    b.set(*p as usize);
                }
                Some(b)
            }
        }
    }

    /// Validity words of the block into `out` (cleared; `rows.div_ceil(64)` words, bit `i` of word `i / 64`
    /// set when row `i` has a value, bits past the row count zero): all ones without nulls, all zero when
    /// every row is null. Allocates nothing beyond growing `out`.
    pub fn validity_into(&self, out: &mut Vec<u64>) {
        let words = self.rows.div_ceil(64);
        out.clear();
        match &self.presence {
            Presence::All => {
                out.resize(words, !0);
                let tail = self.rows % 64;
                if let (Some(last), true) = (out.last_mut(), tail != 0) {
                    *last = (1u64 << tail) - 1;
                }
            }
            Presence::None => out.resize(words, 0),
            // `Bitmap` keeps exactly `rows.div_ceil(64)` words with the tail masked
            Presence::Bitmap(b) | Presence::Compact { bm: b, .. } => out.extend_from_slice(b.words()),
            Presence::Sparse(pos) => {
                out.resize(words, 0);
                for &p in pos {
                    out[p as usize >> 6] |= 1u64 << (p & 63); // below `rows` (checked in parse)
                }
            }
        }
    }

    #[inline]
    fn value_index(&self, row: usize) -> Option<usize> {
        if row >= self.rows {
            return None;
        }
        match &self.presence {
            Presence::All => Some(row),
            Presence::None => None,
            Presence::Bitmap(b) => b.get(row).then_some(row),
            Presence::Compact { bm, ranks } => {
                let w = bm.words()[row >> 6];
                let bit = 1u64 << (row & 63);
                (w & bit != 0).then(|| ranks[row >> 6] as usize + (w & (bit - 1)).count_ones() as usize)
            }
            Presence::Sparse(pos) => pos.binary_search(&(row as u32)).ok(),
        }
    }

    fn vals(&self) -> &[u8] {
        &self.raw[self.values_off..]
    }

    fn decoded(&self) -> Result<&Decoded> {
        if let Some(d) = self.decoded.get() {
            return Ok(d);
        }
        let d = match self.kind {
            Kind::I64 => {
                let mut v = Vec::new();
                int::decode(self.vals(), self.nvals, &mut v)?;
                Decoded::I(v)
            }
            Kind::F64 => {
                let mut v = Vec::new();
                double::decode(self.vals(), self.nvals, &mut v)?;
                Decoded::F(v)
            }
        };
        Ok(self.decoded.get_or_init(|| d))
    }

    /// Value `idx` (an index into the value vector, below `nvals`) of an integer access structure.
    #[inline]
    fn fast_i(&self, f: &Fast, idx: usize) -> Option<i64> {
        match f {
            Fast::ConstI(v) => Some(*v),
            Fast::ForI { min, width, off } => {
                Some((bitpack::get(&self.raw[*off..], *width, idx) as i64).wrapping_add(*min))
            }
            Fast::RleI { ends, values } => values.get(ends.partition_point(|e| *e as usize <= idx)).copied(),
            _ => None,
        }
    }

    /// Value `idx` of a byte-stream-split vector at `off`: one byte from each of the 8 streams.
    #[inline]
    fn bss_get(&self, off: usize, idx: usize) -> Option<f64> {
        let n = self.nvals;
        let s = self.raw.get(off..off + n * 8)?; // length checked in parse
        let mut t = [0u8; 8];
        for (k, x) in t.iter_mut().enumerate() {
            *x = *s.get(k * n + idx)?;
        }
        Some(f64::from_bits(u64::from_le_bytes(t)))
    }

    /// Whether the row's value is set.
    #[inline]
    pub fn is_valid(&self, row: usize) -> bool {
        self.value_index(row).is_some()
    }

    /// Batched random read of doubles by block row numbers: a dense loop without per-row branches
    /// (a few instructions per value), so the processor keeps many independent memory accesses
    /// in flight at once. Works for ALP over FOR/CONST without exceptions; for a null a filler
    /// value is returned — the caller checks `is_valid` only for the rows it cares about.
    /// Returns `false` if the block's encoding is unsuitable (then `out` is not filled).
    pub fn gather_f64_dense(&self, idx: &[u32], out: &mut Vec<f64>) -> bool {
        if self.kind != Kind::F64 || !matches!(self.presence, Presence::All | Presence::Bitmap(_)) {
            return false;
        }
        let Fast::Alp {
            pow, inner, exc_pos, ..
        } = &self.fast
        else {
            return false;
        };
        if !exc_pos.is_empty() || idx.iter().any(|i| *i as usize >= self.rows) {
            return false;
        }
        out.clear();
        let pow = *pow;
        match &**inner {
            Fast::ConstI(v) => out.resize(idx.len(), *v as f64 / pow),
            Fast::ForI { min, width, off } => {
                let (data, width, min) = (&self.raw[*off..], *width, *min);
                out.extend(
                    idx.iter()
                        .map(|i| (bitpack::get(data, width, *i as usize) as i64).wrapping_add(min) as f64 / pow),
                );
            }
            _ => return false,
        }
        true
    }

    /// Value of a row without unpacking the block: O(1) for CONST, FOR, RAW, BSS (8 byte loads) and ALP/INTBITS
    /// over them, O(log runs) for RLE, plus O(log exceptions) for ALP with exceptions and O(log values) for a
    /// sparse block. Delta and XOR have no checkpoints: their block is unpacked once, on the first read.
    pub fn get_i64(&self, row: usize) -> Result<Option<i64>> {
        let Some(idx) = self.value_index(row) else {
            return Ok(None);
        };
        if self.kind != Kind::I64 {
            return Err(Error::InvalidArgument("get_i64 on a double block".into()));
        }
        if let Some(v) = self.fast_i(&self.fast, idx) {
            return Ok(Some(v));
        }
        match self.decoded()? {
            Decoded::I(v) => Ok(v.get(idx).copied()),
            Decoded::F(_) => Ok(None),
        }
    }

    /// Like [`Self::get_i64`]; integer blocks are converted to f64.
    pub fn get_f64(&self, row: usize) -> Result<Option<f64>> {
        let Some(idx) = self.value_index(row) else {
            return Ok(None);
        };
        let fast = match &self.fast {
            Fast::Alp {
                pow,
                inner,
                exc_pos,
                exc_bits,
            } => {
                match (!exc_pos.is_empty())
                    .then(|| exc_pos.binary_search(&(idx as u32)).ok())
                    .flatten()
                {
                    Some(k) => Some(f64::from_bits(exc_bits[k])),
                    None => self.fast_i(inner, idx).map(|x| x as f64 / pow),
                }
            }
            Fast::RawF(off) => self
                .raw
                .get(off + idx * 8..off + idx * 8 + 8)
                .map(|s| f64::from_bits(u64::from_le_bytes([s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7]]))),
            Fast::BssF(off) => self.bss_get(*off, idx),
            Fast::BitsI(inner) => self.fast_i(inner, idx).map(|x| f64::from_bits(x as u64)),
            f @ (Fast::ConstI(_) | Fast::ForI { .. } | Fast::RleI { .. }) => self.fast_i(f, idx).map(|x| x as f64),
            Fast::Slow => None,
        };
        if let Some(v) = fast {
            return Ok(Some(v));
        }
        match self.decoded()? {
            Decoded::I(v) => Ok(v.get(idx).map(|x| *x as f64)),
            Decoded::F(v) => Ok(v.get(idx).copied()),
        }
    }

    /// The rows of `rows` (ascending, below the row count) that have a value, as `f(row, index in the value
    /// vector)`; the bits of `rows` in `valid` are set or cleared, the other bits are left as they are.
    #[inline]
    fn select(&self, rows: &[u32], valid: &mut [u64], mut f: impl FnMut(usize, usize)) {
        let set = |valid: &mut [u64], r: u32| valid[r as usize >> 6] |= 1u64 << (r & 63);
        let clear = |valid: &mut [u64], r: u32| valid[r as usize >> 6] &= !(1u64 << (r & 63));
        match &self.presence {
            Presence::All => {
                for &r in rows {
                    set(valid, r);
                    f(r as usize, r as usize);
                }
            }
            Presence::None => rows.iter().for_each(|&r| clear(valid, r)),
            Presence::Bitmap(bm) => {
                let words = bm.words();
                for &r in rows {
                    if words[r as usize >> 6] >> (r & 63) & 1 == 1 {
                        set(valid, r);
                        f(r as usize, r as usize);
                    } else {
                        clear(valid, r);
                    }
                }
            }
            Presence::Compact { bm, ranks } => {
                let words = bm.words();
                for &r in rows {
                    let (w, bit) = (words[r as usize >> 6], 1u64 << (r & 63));
                    if w & bit != 0 {
                        set(valid, r);
                        f(
                            r as usize,
                            ranks[r as usize >> 6] as usize + (w & (bit - 1)).count_ones() as usize,
                        );
                    } else {
                        clear(valid, r);
                    }
                }
            }
            Presence::Sparse(pos) => {
                let mut k = 0usize;
                for &r in rows {
                    while k < pos.len() && pos[k] < r {
                        k += 1;
                    }
                    if pos.get(k) == Some(&r) {
                        set(valid, r);
                        f(r as usize, k);
                    } else {
                        clear(valid, r);
                    }
                }
            }
        }
    }

    /// The values of an integer access structure (see [`Self::fast_i`]) for the rows `rows`, put through `f` into
    /// the slots of their rows. `false`: the structure has no random access (nothing was written).
    #[inline]
    fn gather_fast<T>(
        &self,
        fast: &Fast,
        rows: &[u32],
        out: &mut [T],
        valid: &mut [u64],
        f: impl Fn(i64) -> T + Copy,
    ) -> bool {
        match fast {
            Fast::ConstI(v) => self.select(rows, valid, |r, _| out[r] = f(*v)),
            Fast::ForI { min, width, off } => {
                let (data, width, min) = (&self.raw[*off..], *width, *min);
                self.select(rows, valid, |r, i| {
                    out[r] = f((bitpack::get(data, width, i) as i64).wrapping_add(min))
                });
            }
            Fast::RleI { ends, values } => {
                // the value indexes ascend with the rows: the run is looked for from the last one on
                let mut k = 0usize;
                self.select(rows, valid, |r, i| {
                    if ends[k] as usize <= i {
                        k += ends[k..].partition_point(|e| *e as usize <= i);
                    }
                    out[r] = f(values[k]);
                });
            }
            _ => return false,
        }
        true
    }

    fn check_rows(&self, rows: &[u32], out: usize, valid: usize) -> Result<()> {
        debug_assert!(rows.windows(2).all(|w| w[0] < w[1]));
        let top = rows.last().map_or(0, |r| *r as usize + 1);
        if top > self.rows || out < self.rows || valid < self.rows.div_ceil(64) {
            return Err(Error::InvalidArgument(format!(
                "gather of row {top} of {} into {out} slots",
                self.rows
            )));
        }
        Ok(())
    }

    /// The values of the rows `rows` (ascending) of an integer block, each put through `f` into the slot of its
    /// row: `out[r]` and bit `r` of `valid` are what a decode of the whole block and [`Self::validity_into`] give
    /// for a row `r` of `rows`; slots of other rows and of nulls are left as they are. `out` holds a slot, and
    /// `valid` a bit, for every row of the block. Costs the selected rows, not the block (delta blocks are
    /// unpacked once, see [`Self::get_i64`]).
    pub fn gather_int<T>(
        &self,
        rows: &[u32],
        out: &mut [T],
        valid: &mut [u64],
        f: impl Fn(i64) -> T + Copy,
    ) -> Result<()> {
        if self.kind != Kind::I64 {
            return Err(Error::InvalidArgument("gather_int on a double block".into()));
        }
        self.check_rows(rows, out.len(), valid.len())?;
        if matches!(self.presence, Presence::None) {
            self.select(rows, valid, |_, _| {});
        } else if !self.gather_fast(&self.fast, rows, out, valid, f) {
            if let Decoded::I(v) = self.decoded()? {
                self.select(rows, valid, |r, i| out[r] = f(v[i]));
            }
        }
        Ok(())
    }

    /// [`Self::gather_int`] of a double block, or of an integer block converted to doubles.
    pub fn gather_f64(&self, rows: &[u32], out: &mut [f64], valid: &mut [u64]) -> Result<()> {
        if self.kind == Kind::I64 {
            return self.gather_int(rows, out, valid, |v| v as f64);
        }
        self.check_rows(rows, out.len(), valid.len())?;
        if matches!(self.presence, Presence::None) {
            self.select(rows, valid, |_, _| {});
            return Ok(());
        }
        let done = match &self.fast {
            Fast::Alp {
                pow,
                inner,
                exc_pos,
                exc_bits,
            } => {
                let pow = *pow;
                let done = self.gather_fast(inner, rows, out, valid, |v| v as f64 / pow);
                if done && !exc_pos.is_empty() {
                    // the exceptions among the rows: both lists ascend
                    let mut k = 0usize;
                    self.select(rows, valid, |r, i| {
                        while k < exc_pos.len() && (exc_pos[k] as usize) < i {
                            k += 1;
                        }
                        if exc_pos.get(k).is_some_and(|p| *p as usize == i) {
                            out[r] = f64::from_bits(exc_bits[k]);
                        }
                    });
                }
                done
            }
            Fast::RawF(off) => {
                let data = &self.raw[*off..*off + self.nvals * 8];
                self.select(rows, valid, |r, i| {
                    let mut t = [0u8; 8];
                    t.copy_from_slice(&data[i * 8..i * 8 + 8]);
                    out[r] = f64::from_bits(u64::from_le_bytes(t));
                });
                true
            }
            Fast::BssF(off) => {
                let (n, data) = (self.nvals, &self.raw[*off..*off + self.nvals * 8]);
                self.select(rows, valid, |r, i| {
                    let mut t = [0u8; 8];
                    for (k, x) in t.iter_mut().enumerate() {
                        *x = data[k * n + i];
                    }
                    out[r] = f64::from_bits(u64::from_le_bytes(t));
                });
                true
            }
            Fast::BitsI(inner) => self.gather_fast(inner, rows, out, valid, |v| f64::from_bits(v as u64)),
            _ => false,
        };
        if !done {
            if let Decoded::F(v) = self.decoded()? {
                self.select(rows, valid, |r, i| out[r] = v[i]);
            }
        }
        Ok(())
    }

    /// Spread the `nvals` decoded values in `out` over the block's rows (null slots zero), in place.
    fn scatter<T: Copy + Default>(&self, out: &mut Vec<T>) {
        match &self.presence {
            Presence::Sparse(pos) => scatter_sparse(pos, self.rows, out),
            Presence::Compact { bm, .. } => scatter_bitmap(bm, out),
            Presence::None => {
                out.clear();
                out.resize(self.rows, T::default());
            }
            Presence::All | Presence::Bitmap(_) => {}
        }
    }

    /// Unpack into a dense vector of `rows` values (a null slot holds an arbitrary value; zero for sparse,
    /// compact and all-null blocks). Allocates nothing beyond growing `out`.
    pub fn decode_i64(&self, out: &mut Vec<i64>) -> Result<()> {
        if self.kind != Kind::I64 {
            return Err(Error::InvalidArgument("decode_i64 on a double block".into()));
        }
        if !matches!(self.presence, Presence::None) {
            int::decode(self.vals(), self.nvals, out)?;
        }
        self.scatter(out);
        Ok(())
    }

    /// Unpack the whole block as `u32` (dictionary codes) — half the memory and bus bandwidth
    /// of `i64`. Values outside the u32 range are truncated: the caller uses this only for codes.
    /// Allocates nothing beyond growing `out`.
    pub fn decode_u32(&self, out: &mut Vec<u32>) -> Result<()> {
        if self.kind != Kind::I64 {
            return Err(Error::InvalidArgument("decode_u32 on a double block".into()));
        }
        if !matches!(self.presence, Presence::None) {
            IntView::parse(self.vals(), self.nvals)?
                .0
                .decode_map(self.nvals, out, |v| v as u32)?;
        }
        self.scatter(out);
        Ok(())
    }

    /// Unpack as double (integer blocks are converted to f64). Allocates nothing beyond growing `out`
    /// (INTBITS reuses a per-thread scratch vector).
    pub fn decode_f64(&self, out: &mut Vec<f64>) -> Result<()> {
        if !matches!(self.presence, Presence::None) {
            match self.kind {
                Kind::I64 => IntView::parse(self.vals(), self.nvals)?
                    .0
                    .decode_map(self.nvals, out, |v| v as f64)?,
                Kind::F64 => {
                    double::decode(self.vals(), self.nvals, out)?;
                }
            }
        }
        self.scatter(out);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    /// Every way to read a block that may be damaged.
    fn read_all(kind: Kind, rows: usize, stored: &[u8]) {
        let Ok(b) = EncodedBlock::parse(kind, rows, stored) else {
            return;
        };
        let (mut out, mut valid) = (vec![0.0; rows], vec![0; rows.div_ceil(64)]);
        for step in [1, 7] {
            let some: Vec<u32> = (0..rows as u32).step_by(step).collect();
            let _ = b.gather_f64(&some, &mut out, &mut valid);
            let _ = b.gather_int(&some, &mut vec![0; rows], &mut valid, |v| v);
            let _ = b.gather_f64_dense(&some, &mut Vec::new());
        }
        for i in 0..rows {
            let _ = b.get_f64(i);
            let _ = b.get_i64(i);
        }
        let _ = b.decode_f64(&mut Vec::new());
        let _ = b.decode_i64(&mut Vec::new());
        let _ = b.decode_u32(&mut Vec::new());
        let _ = b.validity();
        let _ = b.with_one_zero();
    }

    #[test]
    fn a_block_with_random_access_keeps_it_without_negative_zeros() {
        let noise = |i: usize| f64::from_bits(rdb_common::hash::hash_u64(i as u64) >> 2);
        let mut values: Vec<f64> = (0..500).map(noise).collect();
        for i in [0, 7, 499] {
            values[i] = -0.0;
        }
        for stored in super::access_tests::of_doubles(&values, &[double::F64Scheme::Raw, double::F64Scheme::Bss]) {
            let blk = EncodedBlock::parse(Kind::F64, 500, &stored).unwrap();
            let blk = blk.with_one_zero().unwrap();
            assert!(!blk.fast.heap().1, "{:?}", blk.fast);
            for (i, v) in values.iter().enumerate() {
                let want = if *v == 0.0 { 0.0 } else { *v };
                assert_eq!(blk.get_f64(i).unwrap().map(f64::to_bits), Some(want.to_bits()), "{i}");
            }
        }
    }

    fn check_f64(values: &[f64], valid: &[bool], comp: Compression) -> usize {
        let bm = Bitmap::from_fn(values.len(), |i| valid[i]);
        let validity = (!bm.all()).then_some(&bm);
        let mut stored = Vec::new();
        let stats = encode_block_f64(values, validity, comp, &mut stored);
        assert_eq!(stats.null_count as usize, valid.iter().filter(|v| !**v).count());
        let blk = EncodedBlock::parse(Kind::F64, values.len(), &stored).unwrap();
        let mut out = Vec::new();
        blk.decode_f64(&mut out).unwrap();
        let v = blk.validity();
        let (mut mn, mut mx) = (f64::INFINITY, f64::NEG_INFINITY);
        for i in 0..values.len() {
            let is_valid = v.as_ref().is_none_or(|b| b.get(i));
            assert_eq!(is_valid, valid[i]);
            let g = blk.get_f64(i).unwrap();
            if valid[i] {
                assert_eq!(out[i].to_bits(), values[i].to_bits());
                assert_eq!(g.map(f64::to_bits), Some(values[i].to_bits()));
                if !values[i].is_nan() {
                    mn = mn.min(values[i]);
                    mx = mx.max(values[i]);
                }
            } else {
                assert!(g.is_none());
            }
        }
        assert!(blk.get_f64(values.len()).unwrap().is_none());
        let nan = (0..values.len()).any(|i| valid[i] && values[i].is_nan());
        assert_eq!((stats.has_minmax, stats.has_nan), (mn <= mx, nan));
        assert_eq!(stats.sum, sum_f64(values, validity));
        if stats.has_minmax {
            assert_eq!((f64::from_bits(stats.min), f64::from_bits(stats.max)), (mn, mx));
        }
        stored.len()
    }

    fn check_i64(values: &[i64], valid: &[bool], comp: Compression) -> usize {
        let bm = Bitmap::from_fn(values.len(), |i| valid[i]);
        let validity = (!bm.all()).then_some(&bm);
        let mut stored = Vec::new();
        let stats = encode_block_i64(values, validity, comp, &mut stored);
        let blk = EncodedBlock::parse(Kind::I64, values.len(), &stored).unwrap();
        let (mut out, mut outf) = (Vec::new(), Vec::new());
        blk.decode_i64(&mut out).unwrap();
        blk.decode_f64(&mut outf).unwrap();
        let v = blk.validity();
        for i in 0..values.len() {
            assert_eq!(v.as_ref().is_none_or(|b| b.get(i)), valid[i]);
            if valid[i] {
                assert_eq!(out[i], values[i]);
                assert_eq!(outf[i], values[i] as f64);
                assert_eq!(blk.get_i64(i).unwrap(), Some(values[i]));
            } else {
                assert_eq!(blk.get_i64(i).unwrap(), None);
            }
        }
        let vv: Vec<i64> = values
            .iter()
            .zip(valid)
            .filter(|(_, ok)| **ok)
            .map(|(v, _)| *v)
            .collect();
        assert_eq!(stats.has_minmax, !vv.is_empty());
        if stats.has_minmax {
            assert_eq!(
                (stats.min as i64, stats.max as i64),
                (*vv.iter().min().unwrap(), *vv.iter().max().unwrap())
            );
        }
        stored.len()
    }

    #[test]
    fn presence_modes_and_sizes() {
        let n = 65536;
        let vals: Vec<f64> = (0..n as u64)
            .map(|i| (rdb_common::hash::hash_u64(i) % 10000) as f64 / 100.0)
            .collect();
        let all = vec![true; n];
        let none = vec![false; n];
        assert_eq!(check_f64(&vals, &none, Compression::Lz4), 2, "empty block = 2 bytes");
        let sparse: Vec<bool> = (0..n).map(|i| i % 1000 == 3).collect();
        let s = check_f64(&vals, &sparse, Compression::Lz4);
        assert!(s < 400, "sparse block: {s} bytes for 66 values");
        let half: Vec<bool> = (0..n as u64)
            .map(|i| rdb_common::hash::hash_u64(i ^ 99).is_multiple_of(2))
            .collect();
        let h = check_f64(&vals, &half, Compression::Lz4);
        let a = check_f64(&vals, &all, Compression::Lz4);
        assert!(h < a + n / 8 + 64);
        for comp in [Compression::None, Compression::Zstd] {
            check_f64(&vals, &half, comp);
            check_i64(&vals.iter().map(|v| *v as i64).collect::<Vec<_>>(), &half, comp);
        }
        check_f64(&[], &[], Compression::Lz4);
        // constant integer block — computation without unpacking
        let mut stored = Vec::new();
        encode_block_i64(&[42; 1000], None, Compression::Lz4, &mut stored);
        assert_eq!(
            EncodedBlock::parse(Kind::I64, 1000, &stored).unwrap().const_i64(),
            Some(42)
        );
    }

    #[test]
    fn wrong_kind_or_rows_is_error_not_panic() {
        let mut stored = Vec::new();
        encode_block_f64(&[1.5, 2.5, 3.5], None, Compression::None, &mut stored);
        let blk = EncodedBlock::parse(Kind::F64, 3, &stored).unwrap();
        assert!(blk.decode_i64(&mut Vec::new()).is_err());
        assert!(blk.get_i64(0).is_err());
        assert!(EncodedBlock::parse(Kind::F64, 4000, &stored).is_err());
        assert!(EncodedBlock::parse(Kind::I64, 3, &stored).is_err());
        assert!(EncodedBlock::parse(Kind::F64, usize::MAX, &stored).is_err());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(200))]
        #[test]
        fn f64_roundtrip(rows in proptest::collection::vec((any::<u64>(), -5000i64..5000, 0u8..4), 0..700), density in 0u32..101, comp in 0u8..3) {
            // zstd is an external C library, miri cannot call it
            let comp = [Compression::None, Compression::Lz4, if cfg!(miri) { Compression::Lz4 } else { Compression::Zstd }][comp as usize];
            let values: Vec<f64> = rows.iter().map(|(b, d, k)| if *k == 0 { f64::from_bits(*b) } else { *d as f64 / 100.0 }).collect();
            let valid: Vec<bool> = rows.iter().map(|(b, _, _)| (rdb_common::hash::hash_u64(*b) % 100) < density as u64).collect();
            check_f64(&values, &valid, comp);
        }
        #[test]
        fn i64_roundtrip(rows in proptest::collection::vec((any::<i64>(), 0i64..100), 0..700), density in 0u32..101, narrow in any::<bool>()) {
            let values: Vec<i64> = rows.iter().map(|(a, b)| if narrow { *b } else { *a }).collect();
            let valid: Vec<bool> = rows.iter().map(|(a, _)| (rdb_common::hash::hash_u64(*a as u64) % 100) < density as u64).collect();
            check_i64(&values, &valid, Compression::Lz4);
        }
        #[test]
        fn garbage_never_panics(bytes in proptest::collection::vec(any::<u8>(), 0..300), rows in 0usize..3000, f in any::<bool>()) {
            read_all(if f { Kind::F64 } else { Kind::I64 }, rows, &bytes);
            // (one in some hundred thousand has a header by chance)
            let mut headed = vec![0, [P_ALL, P_BITMAP, P_COMPACT, P_SPARSE, P_NONE][rows % 5]];
            headed.extend_from_slice(&bytes);
            read_all(if f { Kind::F64 } else { Kind::I64 }, rows % 200, &headed);
        }
        #[test]
        fn bitflips_of_every_codec_never_panic(seed in any::<u64>(), rows in 1usize..300, flips in proptest::collection::vec((any::<usize>(), 0u8..8), 1..4)) {
            for (kind, mut stored) in super::access_tests::every_codec(rows, seed) {
                for (i, bit) in &flips {
                    let i = i % stored.len();
                    stored[i] ^= 1 << bit;
                }
                read_all(kind, rows, &stored);
            }
        }
        #[test]
        fn bitflips_never_panic(vals in proptest::collection::vec(-1000i64..1000, 1..300), flip in any::<usize>(), bit in 0u8..8) {
            let values: Vec<f64> = vals.iter().map(|v| *v as f64 / 4.0).collect();
            let bm = Bitmap::from_fn(values.len(), |i| i % 3 != 0);
            let mut stored = Vec::new();
            encode_block_f64(&values, Some(&bm), Compression::Lz4, &mut stored);
            let i = flip % stored.len();
            stored[i] ^= 1 << bit;
            read_all(Kind::F64, values.len(), &stored);
        }
    }
}

/// Point access, validity words and in-place decodes on every codec × presence kind, against full decodes
/// and against the previous (allocating) decode implementations.
#[cfg(test)]
mod access_tests {
    use super::*;
    use crate::int::IntScheme;
    use std::collections::BTreeSet;
    use std::time::Instant;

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
    }

    impl Fast {
        fn name(&self) -> String {
            match self {
                Fast::ConstI(_) => "const".into(),
                Fast::ForI { .. } => "for".into(),
                Fast::RleI { .. } => "rle".into(),
                Fast::Alp { inner, exc_pos, .. } => {
                    format!("alp({}{})", inner.name(), if exc_pos.is_empty() { "" } else { "+exc" })
                }
                Fast::RawF(_) => "raw".into(),
                Fast::BssF(_) => "bss".into(),
                Fast::BitsI(inner) => format!("bits({})", inner.name()),
                Fast::Slow => "slow".into(),
            }
        }
    }

    impl EncodedBlock {
        fn presence_name(&self) -> &'static str {
            match self.presence {
                Presence::All => "all",
                Presence::None => "none",
                Presence::Bitmap(_) => "bitmap",
                Presence::Sparse(_) => "sparse",
                Presence::Compact { .. } => "compact",
            }
        }
        /// The previous behaviour: every point read through the vector unpacked once.
        fn force_slow(&mut self) {
            self.fast = Fast::Slow;
        }
    }

    /// The previous `expand` (allocating path of the old compact decode).
    fn expand<T: Copy + Default>(bm: &Bitmap, vals: &[T], out: &mut Vec<T>) {
        out.clear();
        out.resize(bm.len(), T::default());
        for (k, i) in bm.iter_ones().enumerate() {
            out[i] = vals[k];
        }
    }

    /// The previous `decode_i64`.
    fn old_decode_i64(b: &EncodedBlock, out: &mut Vec<i64>) {
        match &b.presence {
            Presence::None => {
                out.clear();
                out.resize(b.rows, 0);
            }
            Presence::Sparse(pos) => {
                let mut vals = Vec::new();
                int::decode(b.vals(), b.nvals, &mut vals).unwrap();
                out.clear();
                out.resize(b.rows, 0);
                for (p, v) in pos.iter().zip(vals) {
                    out[*p as usize] = v;
                }
            }
            Presence::Compact { bm, .. } => {
                let mut vals = Vec::new();
                int::decode(b.vals(), b.nvals, &mut vals).unwrap();
                expand(bm, &vals, out);
            }
            _ => {
                int::decode(b.vals(), b.nvals, out).unwrap();
            }
        }
    }

    /// The previous `decode_f64` (integer blocks through `old_decode_i64`).
    fn old_decode_f64(b: &EncodedBlock, out: &mut Vec<f64>) {
        if b.kind == Kind::I64 {
            let mut tmp = Vec::new();
            old_decode_i64(b, &mut tmp);
            out.clear();
            out.extend(tmp.iter().map(|v| *v as f64));
            return;
        }
        match &b.presence {
            Presence::None => {
                out.clear();
                out.resize(b.rows, 0.0);
            }
            Presence::Sparse(pos) => {
                let mut vals = Vec::new();
                double::decode(b.vals(), b.nvals, &mut vals).unwrap();
                out.clear();
                out.resize(b.rows, 0.0);
                for (p, v) in pos.iter().zip(vals) {
                    out[*p as usize] = v;
                }
            }
            Presence::Compact { bm, .. } => {
                let mut vals = Vec::new();
                double::decode(b.vals(), b.nvals, &mut vals).unwrap();
                expand(bm, &vals, out);
            }
            _ => {
                double::decode(b.vals(), b.nvals, out).unwrap();
            }
        }
    }

    /// A block like `encode_block_*`, with the value codec forced. `Compression::None` keeps the bytes as is.
    fn build(values: &[i64], fvalues: Option<&[f64]>, valid: &[bool], int_s: IntScheme, f_s: F64Scheme) -> Vec<u8> {
        let rows = valid.len();
        let bm = Bitmap::from_fn(rows, |i| valid[i]);
        let validity = (!bm.all()).then_some(&bm);
        let mut raw = Vec::new();
        let (p, pos) = presence_header(rows, validity, &mut raw);
        if p != P_NONE {
            match fvalues {
                None => int::encode_with(&block_values(values, validity, p, &pos, 0), int_s, &mut raw),
                Some(f) => double::encode(
                    &block_values(f, validity, p, &pos, 0.0),
                    f_s,
                    Compression::None,
                    &mut raw,
                ),
            }
        }
        let mut out = Vec::new();
        compress::wrap(Compression::None, &raw, &mut out);
        out
    }

    /// The doubles without nulls in each of the codecs.
    pub(super) fn of_doubles(values: &[f64], schemes: &[F64Scheme]) -> Vec<Vec<u8>> {
        let valid = vec![true; values.len()];
        let of = |s: &F64Scheme| build(&[], Some(values), &valid, IntScheme::Auto, *s);
        schemes.iter().map(of).collect()
    }

    /// Blocks of `rows` rows of every codec and every kind of presence.
    pub(super) fn every_codec(rows: usize, seed: u64) -> Vec<(Kind, Vec<u8>)> {
        let mut rng = Rng(seed | 1);
        let mut out = Vec::new();
        for valid in presences(rows, &mut rng) {
            for (v, s) in int_data(rows, &mut rng).iter().zip([
                IntScheme::For,
                IntScheme::For,
                IntScheme::Delta,
                IntScheme::Auto,
                IntScheme::Rle,
            ]) {
                out.push((Kind::I64, build(v, None, &valid, s, F64Scheme::Auto)));
            }
            let doubles = f64_data(rows, &mut rng);
            for (i, s) in [
                F64Scheme::Alp,
                F64Scheme::Bss,
                F64Scheme::Xor,
                F64Scheme::Raw,
                F64Scheme::IntBits,
            ]
            .into_iter()
            .enumerate()
            {
                let v = &doubles[(i + seed as usize % doubles.len()) % doubles.len()];
                out.push((Kind::F64, build(&[], Some(v), &valid, IntScheme::Auto, s)));
            }
        }
        out
    }

    fn words_of(v: Option<Bitmap>, rows: usize) -> Vec<u64> {
        v.unwrap_or_else(|| Bitmap::new(rows, true)).words().to_vec()
    }

    thread_local! {
        /// The blocks that [`EncodedBlock::gather_f64_dense`] took.
        static DENSE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// Everything about one block; returns "presence/codec".
    fn check(stored: &[u8], kind: Kind, valid: &[bool], what: &str) -> String {
        let rows = valid.len();
        let blk = EncodedBlock::parse(kind, rows, stored).unwrap();
        // point reads first, on a block nobody has decoded
        let mut pts_i = Vec::with_capacity(rows);
        let mut pts_f = Vec::with_capacity(rows);
        for (r, ok) in valid.iter().enumerate() {
            assert_eq!(blk.is_valid(r), *ok, "{what} valid {r}");
            if kind == Kind::I64 {
                pts_i.push(blk.get_i64(r).unwrap());
            }
            pts_f.push(blk.get_f64(r).unwrap());
        }
        let slow = blk.fast.heap().1 && !blk.all_null();
        assert_eq!(
            blk.decoded.get().is_some(),
            slow && valid.iter().any(|v| *v),
            "{what}: unpacked only if slow"
        );
        // validity words
        let mut w = vec![7u64; 3];
        blk.validity_into(&mut w);
        assert_eq!(w, words_of(blk.validity(), rows), "{what} validity_into");
        assert_eq!(w.len(), rows.div_ceil(64));
        // decodes against the previous implementations and against point reads
        let (mut a, mut b) = (vec![1.0f64; 5], Vec::new());
        blk.decode_f64(&mut a).unwrap();
        old_decode_f64(&blk, &mut b);
        assert_eq!(a.len(), rows);
        assert_eq!(
            a.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
            b.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
            "{what} decode_f64"
        );
        for r in 0..rows {
            assert_eq!(
                pts_f[r].map(f64::to_bits),
                valid[r].then_some(a[r].to_bits()),
                "{what} get_f64 {r}"
            );
        }
        if kind == Kind::I64 {
            let (mut a, mut b, mut c) = (vec![9i64; 3], Vec::new(), vec![5u32; 7]);
            blk.decode_i64(&mut a).unwrap();
            old_decode_i64(&blk, &mut b);
            assert_eq!(a, b, "{what} decode_i64");
            blk.decode_u32(&mut c).unwrap();
            assert_eq!(c, b.iter().map(|v| *v as u32).collect::<Vec<_>>(), "{what} decode_u32");
            for r in 0..rows {
                assert_eq!(pts_i[r], valid[r].then_some(a[r]), "{what} get_i64 {r}");
            }
        } else {
            assert!(blk.decode_i64(&mut Vec::new()).is_err() && blk.decode_u32(&mut Vec::new()).is_err());
        }
        assert!(blk.get_f64(rows).unwrap().is_none() && !blk.is_valid(rows));
        // gathers of some rows: the slots and bits of those rows as the decodes have them, the others untouched
        let words = words_of(blk.validity(), rows);
        for step in [1usize, 2, 7, 97, 5000] {
            for first in [0, step / 2, rows - 1] {
                let sel: Vec<u32> = (first..rows).step_by(step).map(|r| r as u32).collect();
                for init in [0u64, !0] {
                    let mut v = vec![init; rows.div_ceil(64)];
                    let mut f = vec![f64::from_bits(7); rows];
                    blk.gather_f64(&sel, &mut f, &mut v).unwrap();
                    let mut picked = vec![false; rows];
                    for &r in &sel {
                        let r = r as usize;
                        picked[r] = true;
                        assert_eq!(
                            v[r >> 6] >> (r & 63) & 1,
                            words[r >> 6] >> (r & 63) & 1,
                            "{what} bit {r}"
                        );
                        let want = if valid[r] { a[r].to_bits() } else { 7 };
                        assert_eq!(f[r].to_bits(), want, "{what} gather_f64 {r} step {step}");
                    }
                    for r in (0..rows).filter(|r| !picked[*r]) {
                        assert_eq!((v[r >> 6] >> (r & 63) & 1, f[r].to_bits()), (init & 1, 7), "{what} {r}");
                    }
                    let mut i = vec![7i64; rows];
                    if kind == Kind::I64 {
                        blk.gather_int(&sel, &mut i, &mut v, |x| x).unwrap();
                        for &r in &sel {
                            assert_eq!(i[r as usize], pts_i[r as usize].unwrap_or(7), "{what} gather_int {r}");
                        }
                    } else {
                        assert!(blk.gather_int(&sel, &mut i, &mut v, |x| x).is_err());
                    }
                }
            }
        }
        // (only where the codec allows it, and then a null is anything)
        let some: Vec<u32> = (0..rows as u32).rev().step_by(3).collect();
        let mut dense = vec![1.0; 2];
        if blk.gather_f64_dense(&some, &mut dense) {
            assert_eq!(dense.len(), some.len());
            for (r, v) in some.iter().zip(&dense).filter(|(r, _)| valid[**r as usize]) {
                assert_eq!(v.to_bits(), a[*r as usize].to_bits(), "{what} gather_f64_dense {r}");
            }
            DENSE.with(|n| n.set(n.get() + 1));
        }
        assert!(!blk.gather_f64_dense(&[rows as u32], &mut dense));
        assert!(blk
            .gather_f64(&[rows as u32], &mut vec![0.0; rows], &mut vec![0; rows.div_ceil(64)])
            .is_err());
        format!("{}/{}", blk.presence_name(), blk.fast.name())
    }

    /// Presence patterns: none missing, ~5% nulls (bitmap), ~2% set (sparse), ~50% nulls (compact),
    /// all null, and runs of nulls (whole empty and whole full words).
    fn presences(rows: usize, rng: &mut Rng) -> Vec<Vec<bool>> {
        vec![
            vec![true; rows],
            (0..rows).map(|_| rng.below(100) >= 5).collect(),
            (0..rows).map(|_| rng.below(100) < 2).collect(),
            (0..rows).map(|_| rng.below(2) == 0).collect(),
            vec![false; rows],
            (0..rows).map(|i| (i / 150) % 3 != 0).collect(),
        ]
    }

    fn int_data(rows: usize, rng: &mut Rng) -> Vec<Vec<i64>> {
        let mut out = vec![
            // full range with extremes
            (0..rows)
                .map(|i| match i % 7 {
                    0 => i64::MIN,
                    1 => i64::MAX,
                    2 => 0,
                    3 => -1,
                    _ => rng.next() as i64,
                })
                .collect(),
            (0..rows).map(|_| rng.below(1000) as i64 - 500).collect(),
            // sorted (delta)
            (0..rows)
                .map(|i| 1_600_000_000_000 + i as i64 * 1000 + rng.below(10) as i64)
                .collect(),
            vec![42; rows],
        ];
        // runs (RLE), including extremes as run values
        let mut runs = Vec::with_capacity(rows);
        while runs.len() < rows {
            let v = match rng.below(5) {
                0 => i64::MIN,
                1 => i64::MAX,
                _ => rng.below(1 << 40) as i64 - (1 << 39),
            };
            let len = 1 + rng.below(80) as usize;
            runs.extend(std::iter::repeat_n(v, len.min(rows - runs.len())));
        }
        out.push(runs);
        out
    }

    fn f64_data(rows: usize, rng: &mut Rng) -> Vec<Vec<f64>> {
        let specials = [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            -0.0,
            f64::MIN_POSITIVE / 4.0,
            f64::MAX,
            f64::MIN,
        ];
        let mut runs = Vec::with_capacity(rows);
        while runs.len() < rows {
            let v = (rng.below(2_000_000) as f64 - 1e6) / 100.0;
            let len = 1 + rng.below(80) as usize;
            runs.extend(std::iter::repeat_n(v, len.min(rows - runs.len())));
        }
        let mut bits_runs = Vec::with_capacity(rows);
        while bits_runs.len() < rows {
            let v = f64::from_bits(rng.next());
            let len = 1 + rng.below(80) as usize;
            bits_runs.extend(std::iter::repeat_n(v, len.min(rows - bits_runs.len())));
        }
        vec![
            // decimals (ALP over FOR) with a few exceptions
            (0..rows)
                .map(|i| {
                    if i % 97 == 5 {
                        specials[i % specials.len()]
                    } else {
                        (rng.below(2_000_000) as f64 - 1e6) / 100.0
                    }
                })
                .collect(),
            // sorted decimals (ALP over delta)
            (0..rows).map(|i| i as f64 * 0.25 + 1000.0).collect(),
            runs,
            bits_runs,
            vec![1.5; rows],
            // arbitrary bits with extremes
            (0..rows)
                .map(|i| {
                    if i % 5 == 0 {
                        specials[i % specials.len()]
                    } else {
                        f64::from_bits(rng.next())
                    }
                })
                .collect(),
        ]
    }

    #[test]
    fn point_access_validity_and_decodes_on_every_codec_and_presence() {
        let mut rng = Rng(0x2545_f491_4f6c_dd1d);
        let mut seen = BTreeSet::new();
        // (Miri is a thousand times as slow: it takes hours for the long ones, and sees one in eleven of the others)
        let mut nth = 0;
        let mut left_out = || {
            nth += 1;
            cfg!(miri) && nth % 11 != 1
        };
        let all: &[usize] = if cfg!(miri) { &[65, 1] } else { &[8192, 1000, 65, 64, 1] };
        for &rows in all {
            for valid in presences(rows, &mut rng) {
                for (d, vals) in int_data(rows, &mut rng).iter().enumerate() {
                    for s in [IntScheme::Auto, IntScheme::For, IntScheme::Delta, IntScheme::Rle] {
                        if left_out() {
                            continue;
                        }
                        let stored = build(vals, None, &valid, s, F64Scheme::Auto);
                        let what = format!("i64 rows {rows} data {d} {s:?}");
                        seen.insert(check(&stored, Kind::I64, &valid, &what));
                    }
                }
                for (d, vals) in f64_data(rows, &mut rng).iter().enumerate() {
                    for s in [
                        F64Scheme::Auto,
                        F64Scheme::Alp,
                        F64Scheme::Bss,
                        F64Scheme::Xor,
                        F64Scheme::Raw,
                        F64Scheme::IntBits,
                    ] {
                        if left_out() {
                            continue;
                        }
                        let stored = build(&[], Some(vals), &valid, IntScheme::Auto, s);
                        let what = format!("f64 rows {rows} data {d} {s:?}");
                        seen.insert(check(&stored, Kind::F64, &valid, &what));
                    }
                }
            }
        }
        assert!(DENSE.with(|n| n.get()) > 0);
        if cfg!(miri) {
            return;
        }
        let want = [
            "all/const",
            "all/for",
            "all/rle",
            "all/slow",
            "bitmap/rle",
            "sparse/for",
            "compact/rle",
            "compact/slow",
            "none/slow",
            "all/alp(for+exc)",
            "compact/alp(for)",
            "bitmap/alp(rle)",
            "all/alp(rle)",
            "all/alp(slow)",
            "all/alp(const)",
            "all/bss",
            "all/raw",
            "all/bits(rle)",
            "all/bits(for)",
            "all/bits(const)",
            "sparse/bss",
            "compact/alp(rle)",
            "bitmap/bits(rle)",
        ];
        for w in want {
            assert!(seen.contains(w), "not covered: {w}; covered: {seen:?}");
        }
    }

    /// Scatter in place against the straightforward version, on edge layouts.
    #[test]
    fn scatter_in_place_edges() {
        let mut rng = Rng(77);
        for rows in [1usize, 63, 64, 65, 128, 129, 1000] {
            for density in [0u64, 1, 50, 99, 100] {
                let set: Vec<bool> = (0..rows).map(|_| rng.below(100) < density).collect();
                if !set.iter().any(|v| *v) {
                    continue;
                }
                let pos: Vec<u32> = (0..rows as u32).filter(|i| set[*i as usize]).collect();
                let vals: Vec<i64> = pos.iter().map(|p| *p as i64 * 10 + 1).collect();
                let want: Vec<i64> = (0..rows).map(|i| if set[i] { i as i64 * 10 + 1 } else { 0 }).collect();
                let mut a = vals.clone();
                scatter_sparse(&pos, rows, &mut a);
                assert_eq!(a, want, "sparse rows {rows} density {density}");
                let mut b = vals.clone();
                scatter_bitmap(&Bitmap::from_fn(rows, |i| set[i]), &mut b);
                assert_eq!(b, want, "bitmap rows {rows} density {density}");
            }
        }
    }

    fn time_reads(blk: &EncodedBlock, idx: &[u32], kind: Kind) -> f64 {
        let t = Instant::now();
        let mut acc = 0u64;
        for &i in idx {
            acc = acc.wrapping_add(match kind {
                Kind::I64 => blk.get_i64(i as usize).unwrap().unwrap_or(0) as u64,
                Kind::F64 => blk.get_f64(i as usize).unwrap().unwrap_or(0.0).to_bits(),
            });
        }
        std::hint::black_box(acc);
        t.elapsed().as_nanos() as f64 / idx.len() as f64
    }

    /// ns per point read per codec: steady state (block already touched) and first read of a fresh block,
    /// new access structures vs the previous unpack-once path, plus decode times of sparse/compact blocks.
    /// `cargo test --release -p rdb-codec point_read_bench -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn point_read_bench() {
        const N: usize = 8192;
        let mut rng = Rng(12345);
        let all = vec![true; N];
        let idx: Vec<u32> = (0..2_000_000).map(|_| rng.below(N as u64) as u32).collect();
        let ints = int_data(N, &mut rng);
        let fls = f64_data(N, &mut rng);
        let cases: Vec<(&str, Kind, Vec<u8>)> = vec![
            (
                "i64 const",
                Kind::I64,
                build(&ints[3], None, &all, IntScheme::Auto, F64Scheme::Auto),
            ),
            (
                "i64 for",
                Kind::I64,
                build(&ints[1], None, &all, IntScheme::For, F64Scheme::Auto),
            ),
            (
                "i64 delta",
                Kind::I64,
                build(&ints[2], None, &all, IntScheme::Delta, F64Scheme::Auto),
            ),
            (
                "i64 rle",
                Kind::I64,
                build(&ints[4], None, &all, IntScheme::Rle, F64Scheme::Auto),
            ),
            (
                "f64 alp(for)",
                Kind::F64,
                build(&[], Some(&fls[0]), &all, IntScheme::Auto, F64Scheme::Alp),
            ),
            (
                "f64 alp(delta)",
                Kind::F64,
                build(&[], Some(&fls[1]), &all, IntScheme::Auto, F64Scheme::Alp),
            ),
            (
                "f64 alp(rle)",
                Kind::F64,
                build(&[], Some(&fls[2]), &all, IntScheme::Auto, F64Scheme::Alp),
            ),
            (
                "f64 bits(rle)",
                Kind::F64,
                build(&[], Some(&fls[3]), &all, IntScheme::Auto, F64Scheme::IntBits),
            ),
            (
                "f64 bss",
                Kind::F64,
                build(&[], Some(&fls[5]), &all, IntScheme::Auto, F64Scheme::Bss),
            ),
            (
                "f64 xor",
                Kind::F64,
                build(&[], Some(&fls[5]), &all, IntScheme::Auto, F64Scheme::Xor),
            ),
            (
                "f64 raw",
                Kind::F64,
                build(&[], Some(&fls[5]), &all, IntScheme::Auto, F64Scheme::Raw),
            ),
        ];
        println!(
            "{:<16} {:>10} {:>10} {:>12} {:>12} {:>10} {:>10}",
            "codec", "warm new", "warm old", "1st new", "1st old", "heap new", "heap old"
        );
        for (name, kind, stored) in &cases {
            let new = EncodedBlock::parse(*kind, N, stored).unwrap();
            let mut old = EncodedBlock::parse(*kind, N, stored).unwrap();
            old.force_slow();
            let _ = (
                time_reads(&new, &idx[..1000], *kind),
                time_reads(&old, &idx[..1000], *kind),
            );
            let (wn, wo) = (time_reads(&new, &idx, *kind), time_reads(&old, &idx, *kind));
            // first read of a fresh block (parsing excluded)
            let first = |slow: bool| {
                let mut blks: Vec<EncodedBlock> = (0..200)
                    .map(|_| EncodedBlock::parse(*kind, N, stored).unwrap())
                    .collect();
                if slow {
                    blks.iter_mut().for_each(|b| b.force_slow());
                }
                let t = Instant::now();
                for (k, b) in blks.iter().enumerate() {
                    std::hint::black_box(b.get_f64(idx[k] as usize).unwrap());
                }
                t.elapsed().as_nanos() as f64 / blks.len() as f64
            };
            let (fnew, fold) = (first(false), first(true));
            println!(
                "{:<16} {:>8.1}ns {:>8.1}ns {:>10.0}ns {:>10.0}ns {:>9}B {:>9}B  [{}]",
                name,
                wn,
                wo,
                fnew,
                fold,
                new.heap_bytes(),
                old.heap_bytes(),
                new.fast.name()
            );
        }
        // decodes of blocks with nulls: in place vs the previous allocating versions
        println!("\n{:<28} {:>10} {:>10}", "decode (8192 rows)", "new", "old");
        for (pname, valid) in [
            ("sparse", (0..N).map(|_| rng.below(100) < 2).collect::<Vec<_>>()),
            ("compact", (0..N).map(|_| rng.below(2) == 0).collect()),
        ] {
            let si = build(&ints[1], None, &valid, IntScheme::For, F64Scheme::Auto);
            let sf = build(&[], Some(&fls[0]), &valid, IntScheme::Auto, F64Scheme::Alp);
            let bi = EncodedBlock::parse(Kind::I64, N, &si).unwrap();
            let bf = EncodedBlock::parse(Kind::F64, N, &sf).unwrap();
            let (mut oi, mut of, mut ou) = (Vec::new(), Vec::new(), Vec::new());
            let reps = 2000;
            let time = |f: &mut dyn FnMut()| {
                f();
                let t = Instant::now();
                for _ in 0..reps {
                    f();
                }
                t.elapsed().as_nanos() as f64 / reps as f64
            };
            let rows: [(&str, f64, f64); 4] = [
                (
                    "decode_i64",
                    time(&mut || bi.decode_i64(&mut oi).unwrap()),
                    time(&mut || old_decode_i64(&bi, &mut oi)),
                ),
                (
                    "decode_u32",
                    time(&mut || bi.decode_u32(&mut ou).unwrap()),
                    time(&mut || {
                        let mut t = Vec::new();
                        old_decode_i64(&bi, &mut t);
                        ou.clear();
                        ou.extend(t.iter().map(|v| *v as u32));
                    }),
                ),
                (
                    "decode_f64 (int block)",
                    time(&mut || bi.decode_f64(&mut of).unwrap()),
                    time(&mut || old_decode_f64(&bi, &mut of)),
                ),
                (
                    "decode_f64 (alp block)",
                    time(&mut || bf.decode_f64(&mut of).unwrap()),
                    time(&mut || old_decode_f64(&bf, &mut of)),
                ),
            ];
            for (n, a, b) in rows {
                println!("{:<28} {:>8.0}ns {:>8.0}ns", format!("{pname} {n}"), a, b);
            }
        }
    }
}
