//! Further values of multi-valued columns, kept in a file of their own per (segment, column): `{base}.mv{col}`
//! (for a table of nested objects `{base}.{tag}mv{col}`), read in place from `Storage::map`.
//!
//! The column itself stays single-valued — it holds the smallest value of every row — so everything that reads
//! one value per row (and every column without arrays) works exactly as before, with no per-row branch. Rows that
//! have more values are listed here; code that must see all values of a field checks once per segment whether
//! the column has this structure.
//!
//! File layout (all integers little endian, readable in place from the mapping):
//!
//! ```text
//! off  size
//!   0     4  magic "RMV1" (0x3156_4D52)
//!   4     4  version (1)
//!   8     1  kind: 0 = i64, 1 = f64, 2 = u32 dictionary code
//!   9     1  width: bits per packed value, 0..=64
//!  10     2  zero
//!  12     4  n: rows that have further values
//!  16     4  nv: further values in all
//!  20     4  zero
//!  24     8  base: the smallest value key (see below)
//!  32  4n      rows: n × u32, strictly ascending
//!      4(n+1)  offs: (n + 1) × u32, offs[0] = 0, non-decreasing, offs[n] = nv; the further values of rows[i]
//!              are the values offs[i]..offs[i + 1]
//!      P + 8   vals: nv values of `width` bits each, packed LSB first into P = ceil(nv × width / 8) bytes,
//!              then 8 zero bytes so that an 8-byte read at the byte of any value stays inside the file
//! ```
//!
//! A value is stored as `key - base` where `key` is an order-preserving u64 image of the value: `i64` with its
//! sign bit flipped, the bits of an `f64` (exact round trip, NaN payloads included), a code as is. `width` is the
//! bit length of the largest `key - base`. The values of a row are ascending and none is smaller than the row's
//! value in the column (the semantics of the former in-memory structure, unchanged).
//!
//! The header, the section bounds and the `rows`/`offs` invariants are validated once at open, so the per-row
//! accessors only do (still bounds-checked, never panicking) reads.
//!
//! Segments written before this file existed carry the same data, as [`LegacyMultiCol`], in their meta file;
//! they are converted once at open into an owned buffer in this layout and read through the same accessors.
use crate::error::{EsError, EsResult};
use rdb_common::sync::Arc;
use rdb_engine::scan::Pred;
use rdb_engine::schema::{cmp_i64_f64, exact_i64};
use rdb_format::storage::{Mapped, Storage};
use rdb_format::view;
use roaring::RoaringBitmap;
use std::marker::PhantomData;
use std::ops::Range;

const MAGIC: u32 = 0x3156_4D52; // "RMV1"
const VERSION: u32 = 1;
const HDR: usize = 32;
const PAD: usize = 8;
const SIGN: u64 = 1 << 63;

/// The type of the values of a multi-value structure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MvKind {
    I,
    F,
    /// codes in the dictionary of the column (the dictionary holds these values too)
    K,
}

impl MvKind {
    fn tag(self) -> u8 {
        match self {
            MvKind::I => 0,
            MvKind::F => 1,
            MvKind::K => 2,
        }
    }
}

/// A value type of a multi-value structure and its order-preserving u64 key.
pub trait MvValue: Copy + 'static {
    fn key(self) -> u64;
    fn from_key(k: u64) -> Self;
}
impl MvValue for i64 {
    #[inline]
    fn key(self) -> u64 {
        self as u64 ^ SIGN
    }
    #[inline]
    fn from_key(k: u64) -> Self {
        (k ^ SIGN) as i64
    }
}
impl MvValue for f64 {
    #[inline]
    fn key(self) -> u64 {
        self.to_bits()
    }
    #[inline]
    fn from_key(k: u64) -> Self {
        f64::from_bits(k)
    }
}
impl MvValue for u32 {
    #[inline]
    fn key(self) -> u64 {
        self as u64
    }
    #[inline]
    fn from_key(k: u64) -> Self {
        k as u32
    }
}

/// Owned values, as a structure is built (and as the meta file of an old segment holds them).
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub enum MvData {
    I(Vec<i64>),
    F(Vec<f64>),
    K(Vec<u32>),
}

impl MvData {
    pub fn len(&self) -> usize {
        match self {
            MvData::I(v) => v.len(),
            MvData::F(v) => v.len(),
            MvData::K(v) => v.len(),
        }
    }

    pub fn kind(&self) -> MvKind {
        match self {
            MvData::I(_) => MvKind::I,
            MvData::F(_) => MvKind::F,
            MvData::K(_) => MvKind::K,
        }
    }

    fn empty(kind: MvKind) -> MvData {
        match kind {
            MvKind::I => MvData::I(Vec::new()),
            MvKind::F => MvData::F(Vec::new()),
            MvKind::K => MvData::K(Vec::new()),
        }
    }

    fn keys(&self) -> Box<dyn Iterator<Item = u64> + '_> {
        match self {
            MvData::I(v) => Box::new(v.iter().map(|x| x.key())),
            MvData::F(v) => Box::new(v.iter().map(|x| x.key())),
            MvData::K(v) => Box::new(v.iter().map(|x| x.key())),
        }
    }
}

/// The multi-value structure of a column in the meta file: the whole data in segments written before the
/// `.mv` file existed; in newer segments only a marker (`rows` and `offs` both empty — never a valid old
/// structure, whose `offs` has `rows.len() + 1` entries) saying that the data is in `{base}.mv{col}`.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct LegacyMultiCol {
    pub rows: Vec<u32>,
    pub offs: Vec<u32>,
    pub vals: MvData,
}

impl LegacyMultiCol {
    /// The marker of a structure kept in its own file.
    pub fn marker(kind: MvKind) -> LegacyMultiCol {
        LegacyMultiCol {
            rows: Vec::new(),
            offs: Vec::new(),
            vals: MvData::empty(kind),
        }
    }

    pub fn is_marker(&self) -> bool {
        self.rows.is_empty() && self.offs.is_empty()
    }
}

/// Bit-packed values of one kind with O(1) random access.
#[derive(Clone, Copy)]
pub struct Packed<'a, T> {
    bytes: &'a [u8],
    len: usize,
    width: u32,
    mask: u64,
    base: u64,
    _t: PhantomData<T>,
}

impl<'a, T: MvValue> Packed<'a, T> {
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    fn key(&self, i: usize) -> u64 {
        if self.width == 0 || i >= self.len {
            return self.base;
        }
        let bit = i * self.width as usize;
        let (byte, sh) = (bit >> 3, (bit & 7) as u32);
        // in bounds by the layout validated at open (8 bytes of padding after the packed values)
        let mut x = view::u64_at(self.bytes, byte).unwrap_or(0) >> sh;
        if sh + self.width > 64 {
            x |= (view::u8_at(self.bytes, byte + 8).unwrap_or(0) as u64) << (64 - sh);
        }
        self.base.wrapping_add(x & self.mask)
    }

    /// Value `i` (`i < len()`).
    #[inline]
    pub fn get(&self, i: usize) -> T {
        T::from_key(self.key(i))
    }

    /// The values of an index range (as `range(row)` returns it), in order.
    pub fn slice(self, r: Range<usize>) -> impl DoubleEndedIterator<Item = T> + ExactSizeIterator + 'a {
        r.map(move |i| self.get(i))
    }

    /// All values, in order.
    pub fn iter(self) -> impl DoubleEndedIterator<Item = T> + ExactSizeIterator + 'a {
        self.slice(0..self.len)
    }
}

/// The values of a multi-value structure by kind.
#[derive(Clone, Copy)]
pub enum MvVals<'a> {
    I(Packed<'a, i64>),
    F(Packed<'a, f64>),
    /// codes in the dictionary of the column (the dictionary holds these values too)
    K(Packed<'a, u32>),
}

/// Values of a multi-valued column beyond the first (see the module documentation).
#[derive(Clone)]
pub struct MultiCol {
    buf: Arc<dyn Mapped>,
    kind: MvKind,
    /// rows with further values
    n: usize,
    /// further values in all
    nv: usize,
    width: u32,
    base: u64,
    /// backed by a `.mv` file (false: built in memory, or converted from an old meta file)
    file: bool,
}

impl std::fmt::Debug for MultiCol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MultiCol")
            .field("kind", &self.kind)
            .field("rows", &self.n)
            .field("vals", &self.nv)
            .field("width", &self.width)
            .field("file", &self.file)
            .finish()
    }
}

/// Equal data (the encoding is deterministic).
impl PartialEq for MultiCol {
    fn eq(&self, o: &MultiCol) -> bool {
        self.buf.bytes() == o.buf.bytes()
    }
}

fn corrupt(what: &str, m: impl std::fmt::Display) -> EsError {
    EsError::new(
        500,
        "corrupt_index_exception",
        format!("multi-value file [{what}]: {m}"),
    )
}

fn packed_len(nv: usize, width: u32) -> Option<usize> {
    nv.checked_mul(width as usize)?.checked_add(7).map(|b| b / 8)
}

#[inline]
fn rd32(b: &[u8], at: usize) -> u32 {
    view::u32_at(b, at).unwrap_or(0)
}

impl MultiCol {
    fn offs_at(&self) -> usize {
        HDR + 4 * self.n
    }

    fn vals_at(&self) -> usize {
        HDR + 8 * self.n + 4
    }

    /// The type of the values.
    pub fn kind(&self) -> MvKind {
        self.kind
    }

    /// Number of rows that have further values.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.n
    }

    /// Number of further values in all.
    #[cfg(test)]
    pub fn nvals(&self) -> usize {
        self.nv
    }

    /// Whether the structure is read from its own `.mv` file of the segment.
    pub fn in_file(&self) -> bool {
        self.file
    }

    /// The encoded bytes (the `.mv` file content).
    #[cfg(test)]
    pub fn bytes(&self) -> &[u8] {
        self.buf.bytes()
    }

    #[inline]
    fn row_at(&self, b: &[u8], i: usize) -> u32 {
        rd32(b, HDR + 4 * i)
    }

    #[inline]
    fn off(&self, b: &[u8], i: usize) -> usize {
        rd32(b, self.offs_at() + 4 * i) as usize
    }

    /// The values, to be indexed by the ranges of [`MultiCol::range`] / [`MultiCol::iter`].
    #[inline]
    pub fn vals(&self) -> MvVals<'_> {
        let b = self.buf.bytes();
        let bytes = b.get(self.vals_at()..).unwrap_or(&[]);
        let mask = if self.width >= 64 {
            u64::MAX
        } else {
            (1u64 << self.width) - 1
        };
        macro_rules! p {
            () => {
                Packed {
                    bytes,
                    len: self.nv,
                    width: self.width,
                    mask,
                    base: self.base,
                    _t: PhantomData,
                }
            };
        }
        match self.kind {
            MvKind::I => MvVals::I(p!()),
            MvKind::F => MvVals::F(p!()),
            MvKind::K => MvVals::K(p!()),
        }
    }

    /// The further values of `row` as an index range into [`MultiCol::vals`] (empty for a single-valued row).
    #[inline]
    pub fn range(&self, row: u32) -> Range<usize> {
        let b = self.buf.bytes();
        let (mut lo, mut hi) = (0usize, self.n);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.row_at(b, mid) < row {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo < self.n && self.row_at(b, lo) == row {
            self.off(b, lo)..self.off(b, lo + 1)
        } else {
            0..0
        }
    }

    /// Number of multi-valued rows (the length of [`MultiCol::iter`]).
    pub fn multi_rows(&self) -> usize {
        self.n
    }

    /// The `i`-th multi-valued row and the range of its further values (`i < multi_rows()`).
    #[inline]
    pub fn entry(&self, i: usize) -> (u32, Range<usize>) {
        let b = self.buf.bytes();
        (self.row_at(b, i), self.off(b, i)..self.off(b, i + 1))
    }

    /// (row, range of its further values) for every multi-valued row, in row order.
    pub fn iter(&self) -> impl Iterator<Item = (u32, Range<usize>)> + '_ {
        let b = self.buf.bytes();
        (0..self.n).map(move |i| (self.row_at(b, i), self.off(b, i)..self.off(b, i + 1)))
    }

    /// Encodes a structure: `rows` strictly ascending, `offs` with `rows.len() + 1` entries from 0 to
    /// `vals.len()`, non-decreasing.
    fn encode(rows: &[u32], offs: &[u32], vals: &MvData) -> (Vec<u8>, u32, u64) {
        let base = vals.keys().min().unwrap_or(0);
        let top = vals.keys().map(|k| k - base).max().unwrap_or(0);
        let width = 64 - top.leading_zeros();
        let nv = vals.len();
        let plen = packed_len(nv, width).unwrap_or(0);
        let mut out = Vec::with_capacity(HDR + 8 * rows.len() + 4 + plen + PAD);
        out.extend_from_slice(&MAGIC.to_le_bytes());
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.push(vals.kind().tag());
        out.push(width as u8);
        out.extend_from_slice(&[0, 0]);
        out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
        out.extend_from_slice(&(nv as u32).to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        out.extend_from_slice(&base.to_le_bytes());
        for r in rows {
            out.extend_from_slice(&r.to_le_bytes());
        }
        for o in offs {
            out.extend_from_slice(&o.to_le_bytes());
        }
        if width > 0 {
            let (mut acc, mut bits) = (0u128, 0u32);
            for k in vals.keys() {
                acc |= ((k - base) as u128) << bits;
                bits += width;
                while bits >= 8 {
                    out.push(acc as u8);
                    acc >>= 8;
                    bits -= 8;
                }
            }
            if bits > 0 {
                out.push(acc as u8);
            }
        }
        out.extend_from_slice(&[0u8; PAD]);
        (out, width, base)
    }

    /// An in-memory structure from its parts (see [`MultiCol::encode`] for what they must satisfy).
    pub fn from_parts(rows: &[u32], offs: &[u32], vals: &MvData) -> MultiCol {
        let (bytes, width, base) = Self::encode(rows, offs, vals);
        MultiCol {
            buf: Arc::new(bytes),
            kind: vals.kind(),
            n: rows.len(),
            nv: vals.len(),
            width,
            base,
            file: false,
        }
    }

    /// The structure with every `-0.0` of it as `0.0` (the values of a row stay ascending).
    pub fn with_one_zero(self: Arc<Self>) -> Arc<MultiCol> {
        let negative = |v: &f64| v.to_bits() == (-0.0f64).to_bits();
        let MvVals::F(vals) = self.vals() else { return self };
        if !vals.iter().any(|v| negative(&v)) {
            return self;
        }
        let vals = vals.iter().map(|v| if negative(&v) { 0.0 } else { v }).collect();
        let rows: Vec<u32> = self.iter().map(|(row, _)| row).collect();
        let offs: Vec<u32> = std::iter::once(0)
            .chain(self.iter().map(|(_, r)| r.end as u32))
            .collect();
        let mut out = Self::from_parts(&rows, &offs, &MvData::F(vals));
        // (its file is still one of the files of the segment)
        out.file = self.file;
        Arc::new(out)
    }

    /// A structure without rows.
    pub fn empty(kind: MvKind) -> MultiCol {
        Self::from_parts(&[], &[0], &MvData::empty(kind))
    }

    /// From (row, value) pairs ordered by row, values of a row ascending.
    pub fn build<T: Copy>(pairs: &[(u32, T)], wrap: impl FnOnce(Vec<T>) -> MvData) -> MultiCol {
        let mut rows = Vec::new();
        let mut offs = Vec::new();
        let mut vals = Vec::with_capacity(pairs.len());
        for (row, v) in pairs {
            if rows.last() != Some(row) {
                rows.push(*row);
                offs.push(vals.len() as u32);
            }
            vals.push(*v);
        }
        offs.push(vals.len() as u32);
        Self::from_parts(&rows, &offs, &wrap(vals))
    }

    /// The structure of an old meta file, converted into this layout (validated like a file).
    pub fn from_legacy(l: &LegacyMultiCol, what: &str) -> EsResult<MultiCol> {
        let ok = l.offs.len() == l.rows.len() + 1
            && l.offs[0] == 0
            && l.offs.windows(2).all(|w| w[0] <= w[1])
            && l.rows.windows(2).all(|w| w[0] < w[1])
            && l.offs[l.rows.len()] as usize == l.vals.len();
        if !ok {
            return Err(corrupt(what, "invalid rows or offsets"));
        }
        Ok(Self::from_parts(&l.rows, &l.offs, &l.vals))
    }

    /// Back to the form of an old meta file.
    #[cfg(test)]
    pub fn to_legacy(&self) -> LegacyMultiCol {
        let b = self.buf.bytes();
        let vals = match self.vals() {
            MvVals::I(v) => MvData::I(v.iter().collect()),
            MvVals::F(v) => MvData::F(v.iter().collect()),
            MvVals::K(v) => MvData::K(v.iter().collect()),
        };
        LegacyMultiCol {
            rows: (0..self.n).map(|i| self.row_at(b, i)).collect(),
            offs: (0..=self.n).map(|i| self.off(b, i) as u32).collect(),
            vals,
        }
    }

    /// Validates an encoded structure (`what` names it in errors).
    pub fn parse(buf: Arc<dyn Mapped>, file: bool, what: &str) -> EsResult<MultiCol> {
        let b = buf.bytes();
        let c = |e: rdb_common::Error| corrupt(what, e);
        if view::u32_at(b, 0).map_err(c)? != MAGIC {
            return Err(corrupt(what, "bad magic"));
        }
        let version = view::u32_at(b, 4).map_err(c)?;
        if version != VERSION {
            return Err(corrupt(what, format!("unsupported version {version}")));
        }
        let kind = match view::u8_at(b, 8).map_err(c)? {
            0 => MvKind::I,
            1 => MvKind::F,
            2 => MvKind::K,
            k => return Err(corrupt(what, format!("unknown value kind {k}"))),
        };
        let width = view::u8_at(b, 9).map_err(c)? as u32;
        if width > 64 {
            return Err(corrupt(what, format!("value width {width}")));
        }
        let n = view::u32_at(b, 12).map_err(c)? as usize;
        let nv = view::u32_at(b, 16).map_err(c)? as usize;
        let base = view::u64_at(b, 24).map_err(c)?;
        let len = n
            .checked_mul(8)
            .and_then(|x| x.checked_add(HDR + 4 + PAD))
            .and_then(|x| x.checked_add(packed_len(nv, width)?));
        if len != Some(b.len()) {
            return Err(corrupt(
                what,
                format!(
                    "length {} does not match {n} rows and {nv} values of {width} bits",
                    b.len()
                ),
            ));
        }
        let rows = view::slice(b, HDR, 4 * n).map_err(c)?;
        let offs = view::slice(b, HDR + 4 * n, 4 * (n + 1)).map_err(c)?;
        let mut prev: Option<u32> = None;
        for r in rows.chunks_exact(4) {
            let r = u32::from_le_bytes([r[0], r[1], r[2], r[3]]);
            if prev.is_some_and(|p| p >= r) {
                return Err(corrupt(what, "rows not ascending"));
            }
            prev = Some(r);
        }
        let mut last = 0u32;
        for (i, o) in offs.chunks_exact(4).enumerate() {
            let o = u32::from_le_bytes([o[0], o[1], o[2], o[3]]);
            if (i == 0 && o != 0) || o < last {
                return Err(corrupt(what, "offsets not ascending from 0"));
            }
            last = o;
        }
        if last as usize != nv {
            return Err(corrupt(what, "last offset is not the number of values"));
        }
        Ok(MultiCol {
            buf,
            kind,
            n,
            nv,
            width,
            base,
            file,
        })
    }

    /// Opens the `.mv` file of a segment column.
    pub fn open(storage: &dyn Storage, path: &str) -> EsResult<MultiCol> {
        let buf = storage.map(path).map_err(|e| match e {
            rdb_common::Error::Corrupt(_) | rdb_common::Error::NotFound(_) => corrupt(path, e),
            e => EsError::from(e),
        })?;
        Self::parse(buf, true, path)
    }

    /// Writes the structure to `path` (temporary file + rename) and opens the written file.
    pub fn write(&self, storage: &dyn Storage, path: &str) -> EsResult<MultiCol> {
        storage.put_atomic(path, self.buf.bytes())?;
        Self::open(storage, path)
    }
}

impl MultiCol {
    /// Rows one of whose further values satisfies `test` (given the index of the value in `vals`).
    fn rows_where(&self, test: impl Fn(usize) -> bool) -> RoaringBitmap {
        let mut out = RoaringBitmap::new();
        for (row, range) in self.iter() {
            if range.into_iter().any(&test) {
                out.push(row);
            }
        }
        out
    }

    /// Rows one of whose further values satisfies a column predicate (`Eq`, `In`, `Range`; anything else
    /// matches nothing here — it does not depend on which value of the row is looked at). `dict` is the
    /// dictionary of a keyword column: predicates on strings are translated to codes once, the scan compares
    /// integers.
    pub fn matching(&self, p: &Pred, dict: &[Arc<str>]) -> RoaringBitmap {
        use rdb_engine::schema::Value;
        let num = |v: &Value| match v {
            Value::I64(x) => Some(*x as f64),
            Value::F64(x) => Some(*x),
            _ => None,
        };
        if let Pred::Or(any) = p {
            return any
                .iter()
                .fold(RoaringBitmap::new(), |acc, p| acc | self.matching(p, dict));
        }
        match self.vals() {
            MvVals::K(codes) => {
                let code_of = |v: &Value| match v {
                    Value::Str(s) => dict
                        .binary_search_by(|d| d.as_bytes().cmp(s.as_slice()))
                        .ok()
                        .map(|c| c as u32),
                    _ => None,
                };
                match p {
                    Pred::Eq(_, v) => match code_of(v) {
                        Some(c) => self.rows_where(|i| codes.get(i) == c),
                        None => RoaringBitmap::new(),
                    },
                    Pred::In(_, vs) => {
                        let mut want: Vec<u32> = vs.iter().filter_map(code_of).collect();
                        want.sort_unstable();
                        self.rows_where(|i| want.binary_search(&codes.get(i)).is_ok())
                    }
                    Pred::Range { lo, hi, .. } => {
                        // the dictionary is sorted: a range of strings is a range of codes
                        let bound = |b: &rdb_engine::scan::Bound, lower: bool| match &b.value {
                            Value::Str(s) => Some(dict.partition_point(|d| {
                                let o = d.as_bytes().cmp(s.as_slice());
                                if lower == b.inclusive {
                                    o.is_lt()
                                } else {
                                    o.is_le()
                                }
                            }) as u32),
                            _ => None,
                        };
                        let from = lo.as_ref().map_or(Some(0), |b| bound(b, true));
                        let to = hi.as_ref().map_or(Some(dict.len() as u32), |b| bound(b, false));
                        match (from, to) {
                            (Some(a), Some(b)) => self.rows_where(|i| {
                                let c = codes.get(i);
                                c >= a && c < b
                            }),
                            _ => RoaringBitmap::new(),
                        }
                    }
                    _ => RoaringBitmap::new(),
                }
            }
            MvVals::I(vals) => match p {
                Pred::Eq(_, Value::I64(v)) => self.rows_where(|i| vals.get(i) == *v),
                Pred::Eq(_, v) => match num(v).and_then(exact_i64) {
                    Some(v) => self.rows_where(|i| vals.get(i) == v),
                    None => RoaringBitmap::new(),
                },
                Pred::In(_, vs) => {
                    let mut ints: Vec<i64> = vs
                        .iter()
                        .filter_map(|v| match v {
                            Value::I64(x) => Some(*x),
                            Value::F64(x) => exact_i64(*x),
                            _ => None,
                        })
                        .collect();
                    ints.sort_unstable();
                    self.rows_where(|i| ints.binary_search(&vals.get(i)).is_ok())
                }
                Pred::Range { lo, hi, .. } => {
                    // integer bounds are compared exactly; fractional ones as numbers
                    let ok = |x: i64, b: &rdb_engine::scan::Bound, lower: bool| match &b.value {
                        Value::I64(v) => match (lower, b.inclusive) {
                            (true, true) => x >= *v,
                            (true, false) => x > *v,
                            (false, true) => x <= *v,
                            (false, false) => x < *v,
                        },
                        v => num(v)
                            .and_then(|v| cmp_i64_f64(x, v))
                            .is_some_and(|o| match (lower, b.inclusive) {
                                (true, true) => o.is_ge(),
                                (true, false) => o.is_gt(),
                                (false, true) => o.is_le(),
                                (false, false) => o.is_lt(),
                            }),
                    };
                    self.rows_where(|i| {
                        let x = vals.get(i);
                        lo.as_ref().is_none_or(|b| ok(x, b, true)) && hi.as_ref().is_none_or(|b| ok(x, b, false))
                    })
                }
                _ => RoaringBitmap::new(),
            },
            MvVals::F(vals) => match p {
                Pred::Eq(_, v) => match num(v) {
                    Some(v) => self.rows_where(|i| vals.get(i) == v),
                    None => RoaringBitmap::new(),
                },
                Pred::In(_, vs) => {
                    let want = rdb_engine::scan::FloatSet::new(vs.iter().filter_map(num));
                    self.rows_where(|i| want.contains(vals.get(i)))
                }
                Pred::Range { lo, hi, .. } => {
                    let ok = |x: f64, b: &rdb_engine::scan::Bound, lower: bool| {
                        num(&b.value).is_some_and(|v| match (lower, b.inclusive) {
                            (true, true) => x >= v,
                            (true, false) => x > v,
                            (false, true) => x <= v,
                            (false, false) => x < v,
                        })
                    };
                    self.rows_where(|i| {
                        let x = vals.get(i);
                        lo.as_ref().is_none_or(|b| ok(x, b, true)) && hi.as_ref().is_none_or(|b| ok(x, b, false))
                    })
                }
                _ => RoaringBitmap::new(),
            },
        }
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
            self.next() % n
        }
    }

    /// Random (rows, offs, values) for `n` rows of up to `per` further values each, values from `gen`.
    fn random_parts<T>(
        r: &mut Rng,
        n: usize,
        per: u64,
        mut gen: impl FnMut(&mut Rng) -> T,
    ) -> (Vec<u32>, Vec<u32>, Vec<T>) {
        let (mut rows, mut offs, mut vals) = (Vec::new(), Vec::new(), Vec::new());
        let mut row = 0u32;
        for _ in 0..n {
            row += 1 + r.below(5) as u32;
            rows.push(row);
            offs.push(vals.len() as u32);
            for _ in 0..1 + r.below(per) {
                vals.push(gen(r));
            }
        }
        offs.push(vals.len() as u32);
        (rows, offs, vals)
    }

    /// Checks every accessor of `m` (and of the structure re-read from its bytes) against the parts.
    fn check(m: &MultiCol, rows: &[u32], offs: &[u32], keys: &[u64]) {
        let re = MultiCol::parse(Arc::new(m.bytes().to_vec()), true, "t").unwrap();
        assert!(re == *m);
        for m in [m, &re] {
            assert_eq!((m.len(), m.nvals()), (rows.len(), keys.len()));
            let got: Vec<(u32, Range<usize>)> = m.iter().collect();
            let want: Vec<(u32, Range<usize>)> = rows
                .iter()
                .enumerate()
                .map(|(i, r)| (*r, offs[i] as usize..offs[i + 1] as usize))
                .collect();
            assert_eq!(got, want);
            let last = rows.last().copied().unwrap_or(0);
            let mut at = 0;
            for row in 0..=last.saturating_add(2) {
                if at < rows.len() && rows[at] == row {
                    assert_eq!(m.range(row), offs[at] as usize..offs[at + 1] as usize);
                    at += 1;
                } else {
                    assert_eq!(m.range(row), 0..0, "row {row}");
                }
            }
            assert_eq!(m.range(u32::MAX), if last == u32::MAX { m.range(last) } else { 0..0 });
            let back: Vec<u64> = match m.vals() {
                MvVals::I(v) => v.iter().map(|x| x.key()).collect(),
                MvVals::F(v) => v.iter().map(|x| x.key()).collect(),
                MvVals::K(v) => v.iter().map(|x| x.key()).collect(),
            };
            assert_eq!(back, keys);
            // random access agrees with iteration, also through sub-ranges and backwards
            let n = keys.len();
            for i in 0..n {
                let k = match m.vals() {
                    MvVals::I(v) => v.get(i).key(),
                    MvVals::F(v) => v.get(i).key(),
                    MvVals::K(v) => v.get(i).key(),
                };
                assert_eq!(k, keys[i]);
            }
            if let MvVals::I(v) = m.vals() {
                let rev: Vec<i64> = v.slice(n / 3..n).rev().collect();
                let want: Vec<i64> = keys[n / 3..].iter().rev().map(|k| i64::from_key(*k)).collect();
                assert_eq!(rev, want);
            }
            assert_eq!(m.to_legacy().rows, rows);
            assert_eq!(m.to_legacy().offs, offs);
        }
    }

    #[test]
    fn round_trip_random_data() {
        let mut r = Rng(0x9e37_79b9_7f4a_7c15);
        for case in 0..200 {
            let n = match case % 5 {
                0 => 0,
                1 => 1,
                _ => r.below(300) as usize,
            };
            let per = 1 + r.below(6);
            match case % 3 {
                0 => {
                    let span = [0u64, 1, 3, 1 << 20, 1 << 40, u64::MAX][r.below(6) as usize];
                    let lo = r.next() as i64;
                    let (rows, offs, vals) = random_parts(&mut r, n, per, |r| {
                        let x = match r.below(10) {
                            0 => i64::MIN,
                            1 => i64::MAX,
                            _ => lo.wrapping_add((r.next() % span.max(1)) as i64),
                        };
                        if span == 0 {
                            lo
                        } else {
                            x
                        }
                    });
                    let m = MultiCol::from_parts(&rows, &offs, &MvData::I(vals.clone()));
                    assert_eq!(m.kind(), MvKind::I);
                    check(&m, &rows, &offs, &vals.iter().map(|x| x.key()).collect::<Vec<_>>());
                }
                1 => {
                    let (rows, offs, vals) = random_parts(&mut r, n, per, |r| match r.below(12) {
                        0 => f64::NAN,
                        1 => -0.0,
                        2 => f64::INFINITY,
                        3 => f64::NEG_INFINITY,
                        4 => f64::MIN_POSITIVE,
                        5 => f64::MAX,
                        6 => f64::MIN,
                        _ => (r.next() as i64 as f64) / 1e6,
                    });
                    let m = MultiCol::from_parts(&rows, &offs, &MvData::F(vals.clone()));
                    check(&m, &rows, &offs, &vals.iter().map(|x| x.to_bits()).collect::<Vec<_>>());
                }
                _ => {
                    let top = [1u64, 2, 255, 1 << 20, u32::MAX as u64 + 1][r.below(5) as usize];
                    let (rows, offs, vals) = random_parts(&mut r, n, per, |r| match r.below(20) {
                        0 => u32::MAX,
                        _ => r.below(top) as u32,
                    });
                    let m = MultiCol::from_parts(&rows, &offs, &MvData::K(vals.clone()));
                    check(&m, &rows, &offs, &vals.iter().map(|x| *x as u64).collect::<Vec<_>>());
                }
            }
        }
    }

    #[test]
    fn widths_follow_the_value_spread() {
        let width = |m: &MultiCol| m.bytes()[9];
        let same = MultiCol::build(&[(0u32, 7i64), (0, 7), (5, 7)], MvData::I);
        assert_eq!(width(&same), 0);
        check(&same, &[0, 5], &[0, 2, 3], &[7i64.key(); 3]);
        assert_eq!(width(&MultiCol::build(&[(0u32, 1u32), (1, 2)], MvData::K)), 1);
        assert_eq!(width(&MultiCol::build(&[(0u32, 0u32), (1, u32::MAX)], MvData::K)), 32);
        let wide = MultiCol::build(&[(0u32, i64::MIN), (0, -1), (0, 0), (1, i64::MAX)], MvData::I);
        assert_eq!(width(&wide), 64);
        if let MvVals::I(v) = wide.vals() {
            assert_eq!(v.iter().collect::<Vec<_>>(), vec![i64::MIN, -1, 0, i64::MAX]);
        }
        // 63 bits at every bit offset: values that straddle 9 bytes
        let vals: Vec<i64> = (0..64).map(|i| if i % 2 == 0 { 0 } else { (1i64 << 62) + i }).collect();
        let pairs: Vec<(u32, i64)> = vals.iter().enumerate().map(|(i, v)| (i as u32, *v)).collect();
        let m = MultiCol::build(&pairs, MvData::I);
        assert_eq!(width(&m), 63);
        if let MvVals::I(v) = m.vals() {
            assert_eq!(v.iter().collect::<Vec<_>>(), vals);
        }
        // a row at u32::MAX
        let m = MultiCol::build(&[(3u32, 1.5f64), (u32::MAX, -2.5), (u32::MAX, 9.0)], MvData::F);
        assert_eq!((m.range(u32::MAX), m.range(3), m.range(4)), (1..3, 0..1, 0..0));
        let e = MultiCol::empty(MvKind::K);
        assert_eq!((e.len(), e.nvals(), e.range(0), e.iter().count()), (0, 0, 0..0, 0));
    }

    fn corrupt_err(b: Vec<u8>) -> String {
        match MultiCol::parse(Arc::new(b), true, "t") {
            Err(e) => {
                assert_eq!(e.typ, "corrupt_index_exception");
                e.reason
            }
            Ok(m) => panic!("accepted a corrupted file: {m:?}"),
        }
    }

    #[test]
    fn truncated_and_corrupted_files_are_errors() {
        let m = MultiCol::build(&[(1u32, 5i64), (1, 9), (4, 7), (9, -3)], MvData::I);
        let good = m.bytes().to_vec();
        assert!(MultiCol::parse(Arc::new(good.clone()), true, "t").is_ok());
        for len in 0..good.len() {
            corrupt_err(good[..len].to_vec());
        }
        let mut longer = good.clone();
        longer.push(0);
        corrupt_err(longer);
        let patch = |at: usize, bytes: &[u8]| {
            let mut b = good.clone();
            b[at..at + bytes.len()].copy_from_slice(bytes);
            b
        };
        corrupt_err(patch(0, b"XMV1")); // magic
        corrupt_err(patch(4, &2u32.to_le_bytes())); // version
        corrupt_err(patch(8, &[3])); // kind
        corrupt_err(patch(9, &[65])); // width
        corrupt_err(patch(9, &[good[9] + 1])); // width: the length no longer matches
        corrupt_err(patch(12, &u32::MAX.to_le_bytes())); // rows: length overflow / mismatch
        corrupt_err(patch(16, &u32::MAX.to_le_bytes())); // values
        corrupt_err(patch(HDR, &4u32.to_le_bytes())); // rows not ascending (4, 4, 9)
        corrupt_err(patch(HDR + 4 * 3, &1u32.to_le_bytes())); // offs[0] != 0
        corrupt_err(patch(HDR + 4 * 5, &1u32.to_le_bytes())); // offs descending (0, 2, 1, 4)
        corrupt_err(patch(HDR + 4 * 6, &3u32.to_le_bytes())); // last offset != number of values
                                                              // the kind of the meta marker, an old structure that does not hold together
        let bad = LegacyMultiCol {
            rows: vec![2, 1],
            offs: vec![0, 1, 2],
            vals: MvData::K(vec![1, 2]),
        };
        assert!(MultiCol::from_legacy(&bad, "t").is_err());
    }

    #[test]
    fn files_open_through_the_storage() {
        let m = MultiCol::build(&[(0u32, 3u32), (0, 8), (6, 1)], MvData::K);
        let mem = MemStorage::new();
        assert!(MultiCol::open(&mem, "x.mv1").is_err());
        let opened = m.write(&mem, "x.mv1").unwrap();
        assert!(opened.in_file() && !m.in_file());
        assert!(opened == m);
        mem.put("x.mv2", &m.bytes()[..20]).unwrap();
        assert!(MultiCol::open(&mem, "x.mv2").is_err());
        // a real file mapping: readable after the path is deleted
        let dir = std::env::temp_dir().join(format!("rdbs-mv-{}", crate::util::new_id()));
        let fs = rdb_format::storage::LocalFs::new(&dir).unwrap();
        let mapped = m.write(&fs, "s/x.mv1").unwrap();
        fs.delete("s/x.mv1").unwrap();
        assert_eq!(mapped.range(0), 0..2);
        if let MvVals::K(v) = mapped.vals() {
            assert_eq!(v.iter().collect::<Vec<_>>(), vec![3, 8, 1]);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn predicates_over_further_values() {
        use rdb_engine::schema::Value;
        let ints = MultiCol::build(&[(1u32, 5i64), (1, 9), (4, 7)], MvData::I);
        let rows = |p: Pred| ints.matching(&p, &[]).iter().collect::<Vec<u32>>();
        assert_eq!(rows(Pred::Eq(0, Value::I64(9))), vec![1]);
        assert_eq!(rows(Pred::In(0, vec![Value::I64(7), Value::I64(5)])), vec![1, 4]);
        assert_eq!(
            rows(Pred::range(0, Some((Value::I64(6), true)), Some((Value::I64(7), true)))),
            vec![4]
        );
        assert_eq!(rows(Pred::range(0, Some((Value::I64(7), false)), None)), vec![1]);
        assert_eq!(rows(Pred::range(0, None, Some((Value::F64(5.5), false)))), vec![1]);
        // doubles beside longs: compared as numbers, without rounding
        let p53 = (1i64 << 53) + 1;
        let far = MultiCol::build(&[(1u32, p53), (2, i64::MAX), (3, i64::MIN)], MvData::I);
        let rows = |p: Pred| far.matching(&p, &[]).iter().collect::<Vec<u32>>();
        let d = |v: f64| Value::F64(v);
        assert_eq!(rows(Pred::Eq(0, d(1e30))), Vec::<u32>::new());
        assert_eq!(rows(Pred::Eq(0, d((1i64 << 53) as f64))), Vec::<u32>::new());
        assert_eq!(rows(Pred::Eq(0, d(-9223372036854775808.0))), vec![3]);
        assert_eq!(
            rows(Pred::range(0, Some((d(9223372036854775808.0), true)), None)),
            Vec::<u32>::new()
        );
        assert_eq!(
            rows(Pred::range(0, Some((d((1i64 << 53) as f64), false)), None)),
            vec![1, 2]
        );
        assert_eq!(rows(Pred::range(0, None, Some((d(1e30), false)))), vec![1, 2, 3]);
        let dict: Vec<Arc<str>> = ["apple", "bar", "baz", "cat"].iter().map(|s| Arc::from(*s)).collect();
        let words = MultiCol::build(&[(0u32, 1u32), (0, 3), (2, 2)], MvData::K);
        let rows = |p: Pred| words.matching(&p, &dict).iter().collect::<Vec<u32>>();
        let s = |x: &str| Value::Str(x.as_bytes().to_vec());
        assert_eq!(rows(Pred::Eq(0, s("cat"))), vec![0]);
        assert_eq!(rows(Pred::Eq(0, s("dog"))), Vec::<u32>::new());
        assert_eq!(rows(Pred::In(0, vec![s("baz"), s("zzz")])), vec![2]);
        assert_eq!(
            rows(Pred::range(0, Some((s("bar"), false)), Some((s("baz"), true)))),
            vec![2]
        );
        assert_eq!(rows(Pred::range(0, Some((s("b"), true)), None)), vec![0, 2]);
        assert_eq!(rows(Pred::range(0, None, Some((s("bar"), false)))), Vec::<u32>::new());
        let floats = MultiCol::build(&[(2u32, 0.5f64), (2, 2.5), (3, -1.0)], MvData::F);
        let rows = |p: Pred| floats.matching(&p, &[]).iter().collect::<Vec<u32>>();
        assert_eq!(rows(Pred::Eq(0, Value::F64(2.5))), vec![2]);
        assert_eq!(rows(Pred::range(0, None, Some((Value::I64(0), true)))), vec![3]);
    }
}

#[cfg(test)]
mod server_tests {
    use crate::api::{Server, ServerConf};
    use crate::btree::{BTreeMap, BTreeSet};
    use crate::oracle::http;
    use rdb_common::sync::Arc;
    use rdb_format::storage::{MemStorage, Storage};
    use serde_json::{json, Value as J};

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

    /// Up to `n - 1` distinct values from `f`.
    fn pick(r: &mut Rng, n: u64, f: &mut dyn FnMut(&mut Rng) -> J) -> Vec<J> {
        let mut out: Vec<J> = Vec::new();
        for _ in 0..r.below(n) {
            let v = f(r);
            if !out.contains(&v) {
                out.push(v);
            }
        }
        out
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

    fn search(s: &Server, body: &J) -> J {
        let mut r = ok(s, "POST", "/mv/_search", body);
        r.as_object_mut().unwrap().remove("took");
        r
    }

    /// The generated documents: per id, the arrays of every field (distinct values, so that per-document
    /// counts do not depend on how duplicates are kept).
    struct Doc {
        id: u32,
        l: Vec<i64>,
        big: Vec<i64>,
        d: Vec<f64>,
        k: Vec<String>,
        ip: Vec<String>,
        g: Vec<[f64; 2]>,
        date: Vec<i64>,
        n: Vec<Vec<String>>,
    }

    impl Doc {
        fn source(&self) -> J {
            let arr = |v: Vec<J>| match v.len() {
                0 => None,
                1 if self.id.is_multiple_of(2) => Some(v[0].clone()),
                _ => Some(J::Array(v)),
            };
            let mut o = serde_json::Map::new();
            o.insert("id".into(), json!(self.id));
            let fields: [(&str, Vec<J>); 7] = [
                ("l", self.l.iter().map(|x| json!(x)).collect()),
                ("big", self.big.iter().map(|x| json!(x)).collect()),
                ("d", self.d.iter().map(|x| json!(x)).collect()),
                ("k", self.k.iter().map(|x| json!(x)).collect()),
                ("ip", self.ip.iter().map(|x| json!(x)).collect()),
                ("g", self.g.iter().map(|p| json!({"lat": p[0], "lon": p[1]})).collect()),
                ("date", self.date.iter().map(|x| json!(x)).collect()),
            ];
            for (name, v) in fields {
                if let Some(v) = arr(v) {
                    o.insert(name.into(), v);
                }
            }
            if !self.n.is_empty() {
                o.insert("n".into(), self.n.iter().map(|t| json!({"t": t})).collect());
            }
            J::Object(o)
        }
    }

    fn gen_docs() -> Vec<Doc> {
        let mut r = Rng(0x2545_f491_4f6c_dd1d);
        let mut docs = Vec::new();
        for id in 0..80u32 {
            let l = pick(&mut r, 5, &mut |r| json!(r.below(1 << 40) as i64 - (1 << 39)));
            let big = pick(&mut r, 4, &mut |r| match r.below(4) {
                0 => json!(i64::MIN + 1),
                1 => json!(i64::MAX),
                _ => json!(r.next() as i64 / 4),
            });
            let d = pick(&mut r, 5, &mut |r| json!(r.below(400) as f64 / 2.0 - 100.0));
            let k = pick(&mut r, 5, &mut |r| json!(format!("k{:02}", r.below(30))));
            let ip = pick(&mut r, 4, &mut |r| json!(format!("10.0.{}.{}", r.below(3), r.below(6))));
            let g = pick(&mut r, 3, &mut |r| {
                json!([r.below(160) as f64 - 80.0 + 0.25, r.below(340) as f64 - 170.0 + 0.5])
            });
            let date = pick(&mut r, 4, &mut |r| {
                json!(1_600_000_000_000i64 + r.below(1000) as i64 * 86_400_000)
            });
            let n: Vec<Vec<String>> = (0..r.below(3))
                .map(|_| {
                    let t = pick(&mut r, 4, &mut |r| json!(format!("t{}", r.below(8))));
                    t.iter().map(|x| x.as_str().unwrap().to_string()).collect()
                })
                .collect();
            let i64s = |v: Vec<J>| v.iter().map(|x| x.as_i64().unwrap()).collect::<Vec<i64>>();
            docs.push(Doc {
                id,
                l: i64s(l),
                big: i64s(big),
                d: d.iter().map(|x| x.as_f64().unwrap()).collect(),
                k: k.iter().map(|x| x.as_str().unwrap().to_string()).collect(),
                ip: ip.iter().map(|x| x.as_str().unwrap().to_string()).collect(),
                g: g.iter()
                    .map(|x| [x[0].as_f64().unwrap(), x[1].as_f64().unwrap()])
                    .collect(),
                date: i64s(date),
                n,
            });
        }
        docs
    }

    /// The requests compared across segments, merge and the old meta format.
    fn requests() -> Vec<J> {
        let sort_id = json!([{"id": "asc"}]);
        let mut out = vec![
            json!({"size": 100, "sort": sort_id, "docvalue_fields": ["l", "big", "d", "k", "ip", "date", "g"],
                   "_source": false, "track_total_hits": true}),
            json!({"size": 0, "aggs": {
                "k": {"terms": {"field": "k", "size": 100}},
                "l": {"stats": {"field": "l"}},
                "d": {"stats": {"field": "d"}},
                "dh": {"histogram": {"field": "d", "interval": 25}},
                "ip": {"terms": {"field": "ip", "size": 100}},
                "dt": {"date_histogram": {"field": "date", "calendar_interval": "year"}},
                "kc": {"cardinality": {"field": "k"}},
                "bmin": {"min": {"field": "big"}},
                "bmax": {"max": {"field": "big"}},
                "gb": {"geo_bounds": {"field": "g"}},
                "nested": {"nested": {"path": "n"}, "aggs": {"t": {"terms": {"field": "n.t", "size": 20}}}}
            }}),
            json!({"size": 100, "_source": false, "sort": [{"l": {"order": "desc", "mode": "max"}}, {"id": "asc"}]}),
            json!({"size": 100, "_source": false, "sort": [{"l": {"order": "asc", "mode": "min"}}, {"id": "asc"}]}),
            json!({"size": 100, "_source": false, "sort": [{"big": {"order": "desc", "mode": "max"}}, {"id": "asc"}]}),
            json!({"size": 100, "_source": false, "sort": [{"d": {"order": "asc", "mode": "avg"}}, {"id": "asc"}]}),
            json!({"size": 100, "_source": false, "sort": [{"k": {"order": "desc", "mode": "max"}}, {"id": "asc"}]}),
            json!({"size": 100, "_source": false, "sort": sort_id, "track_total_hits": true,
                   "query": {"geo_distance": {"distance": "3000km", "g": {"lat": 10.0, "lon": 20.0}}}}),
            json!({"size": 100, "_source": false, "sort": sort_id, "track_total_hits": true,
                   "query": {"range": {"date": {"gte": 1_650_000_000_000i64, "lt": 1_660_000_000_000i64}}}}),
            json!({"size": 100, "_source": false, "sort": sort_id, "track_total_hits": true,
                   "query": {"nested": {"path": "n", "query": {"term": {"n.t": "t3"}}}}}),
            json!({"size": 100, "_source": false, "sort": sort_id, "track_total_hits": true,
                   "query": {"range": {"d": {"gt": 10.0, "lte": 40.5}}}}),
        ];
        for k in ["k00", "k07", "k13", "k29"] {
            out.push(
                json!({"size": 100, "_source": false, "sort": sort_id, "track_total_hits": true,
                            "query": {"bool": {"filter": [{"term": {"k": k}}]}}}),
            );
        }
        for ip in ["10.0.1.3", "10.0.2.0"] {
            out.push(
                json!({"size": 100, "_source": false, "sort": sort_id, "track_total_hits": true,
                            "query": {"term": {"ip": ip}}}),
            );
        }
        out
    }

    fn run(s: &Server) -> Vec<J> {
        requests().iter().map(|b| search(s, b)).collect()
    }

    fn ids(r: &J) -> Vec<u64> {
        r["hits"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["_id"].as_str().unwrap().parse().unwrap())
            .collect()
    }

    /// Checks the results against values computed from the documents.
    fn check_expected(res: &[J], docs: &[&Doc]) {
        // docvalue_fields: every value of a row, ascending
        let hits = res[0]["hits"]["hits"].as_array().unwrap();
        assert_eq!(hits.len(), docs.len());
        for (h, d) in hits.iter().zip(docs) {
            assert_eq!(h["_id"], json!(d.id.to_string()));
            let mut l = d.l.clone();
            l.sort_unstable();
            let mut big = d.big.clone();
            big.sort_unstable();
            let mut dd = d.d.clone();
            dd.sort_by(f64::total_cmp);
            let mut k = d.k.clone();
            k.sort();
            let field = |f: &str| h["fields"].get(f).cloned().unwrap_or(json!([]));
            assert_eq!(field("l"), json!(l), "l of {}", d.id);
            assert_eq!(field("big"), json!(big), "big of {}", d.id);
            assert_eq!(field("d"), json!(dd), "d of {}", d.id);
            assert_eq!(field("k"), json!(k), "k of {}", d.id);
        }
        // terms on k: documents per value
        let mut counts: BTreeMap<&str, u64> = BTreeMap::new();
        for d in docs {
            for k in &d.k {
                *counts.entry(k).or_default() += 1;
            }
        }
        let got: BTreeMap<String, u64> = res[1]["aggregations"]["k"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| (b["key"].as_str().unwrap().to_string(), b["doc_count"].as_u64().unwrap()))
            .collect();
        let want: BTreeMap<String, u64> = counts.iter().map(|(k, c)| (k.to_string(), *c)).collect();
        assert_eq!(got, want);
        assert_eq!(res[1]["aggregations"]["kc"]["value"], json!(counts.len()));
        // stats over all values
        let all_l: Vec<i64> = docs.iter().flat_map(|d| d.l.iter().copied()).collect();
        let st = &res[1]["aggregations"]["l"];
        assert_eq!(st["count"], json!(all_l.len()));
        assert_eq!(st["sum"].as_f64().unwrap(), all_l.iter().sum::<i64>() as f64);
        assert_eq!(st["min"].as_f64().unwrap(), *all_l.iter().min().unwrap() as f64);
        assert_eq!(st["max"].as_f64().unwrap(), *all_l.iter().max().unwrap() as f64);
        let all_d: Vec<f64> = docs.iter().flat_map(|d| d.d.iter().copied()).collect();
        assert_eq!(res[1]["aggregations"]["d"]["count"], json!(all_d.len()));
        assert_eq!(
            res[1]["aggregations"]["d"]["sum"].as_f64().unwrap(),
            all_d.iter().sum::<f64>()
        );
        // sorts by the largest / smallest value of a row (rows without one last)
        let order = |key: &dyn Fn(&Doc) -> Option<i64>, desc: bool| -> Vec<u64> {
            let mut v: Vec<&&Doc> = docs.iter().collect();
            v.sort_by(|a, b| {
                let (x, y) = (key(a), key(b));
                let o = match (x, y) {
                    (Some(x), Some(y)) if desc => y.cmp(&x),
                    (Some(x), Some(y)) => x.cmp(&y),
                    (Some(_), None) => std::cmp::Ordering::Less,
                    (None, Some(_)) => std::cmp::Ordering::Greater,
                    (None, None) => std::cmp::Ordering::Equal,
                };
                o.then(a.id.cmp(&b.id))
            });
            v.iter().map(|d| d.id as u64).collect()
        };
        assert_eq!(ids(&res[2]), order(&|d| d.l.iter().max().copied(), true));
        assert_eq!(ids(&res[3]), order(&|d| d.l.iter().min().copied(), false));
        assert_eq!(ids(&res[4]), order(&|d| d.big.iter().max().copied(), true));
        // a term on any value of a row
        let base = requests().len() - 6;
        for (i, k) in ["k00", "k07", "k13", "k29"].iter().enumerate() {
            let want: Vec<u64> = docs
                .iter()
                .filter(|d| d.k.iter().any(|x| x == k))
                .map(|d| d.id as u64)
                .collect();
            assert_eq!(ids(&res[base + i]), want, "term k {k}");
        }
        for (i, ip) in ["10.0.1.3", "10.0.2.0"].iter().enumerate() {
            let want: Vec<u64> = docs
                .iter()
                .filter(|d| d.ip.iter().any(|x| x == ip))
                .map(|d| d.id as u64)
                .collect();
            assert_eq!(ids(&res[base + 4 + i]), want, "term ip {ip}");
        }
        let want: Vec<u64> = docs
            .iter()
            .filter(|d| d.d.iter().any(|x| *x > 10.0 && *x <= 40.5))
            .map(|d| d.id as u64)
            .collect();
        assert_eq!(ids(&res[10]), want, "range d");
        let want: Vec<u64> = docs
            .iter()
            .filter(|d| d.n.iter().any(|t| t.iter().any(|x| x == "t3")))
            .map(|d| d.id as u64)
            .collect();
        assert_eq!(ids(&res[9]), want, "nested t3");
    }

    /// Multi-valued fields of several types over two segments, a forced merge, and segments whose meta file
    /// has the multi-value data inline (the form before `.mv` files): the same results everywhere, and the
    /// results the documents imply.
    #[test]
    fn multi_values_survive_merge_and_old_segments() {
        let storage: Arc<dyn Storage> = Arc::new(MemStorage::new());
        let s = server(storage.clone());
        ok(
            &s,
            "PUT",
            "/mv",
            &json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": {
                "id": {"type": "integer"}, "l": {"type": "long"}, "big": {"type": "long"},
                "d": {"type": "double"}, "k": {"type": "keyword"}, "ip": {"type": "ip"},
                "g": {"type": "geo_point"}, "date": {"type": "date"},
                "n": {"type": "nested", "properties": {"t": {"type": "keyword"}}}
            }}}),
        );
        let docs = gen_docs();
        for (i, d) in docs.iter().enumerate() {
            ok(&s, "PUT", &format!("/mv/_doc/{}", d.id), &d.source());
            if i == docs.len() / 2 {
                ok(&s, "POST", "/mv/_refresh", &J::Null);
            }
        }
        ok(&s, "DELETE", "/mv/_doc/5", &J::Null);
        ok(&s, "POST", "/mv/_refresh", &J::Null);
        let live: Vec<&Doc> = docs.iter().filter(|d| d.id != 5).collect();
        let index = s.cat().write_index("mv").unwrap().unwrap();
        let segs = index.shard_segments(0);
        assert_eq!(segs.len(), 2);
        // every multi-valued column of the new segments is in a file of its own, listed with the segment
        let mut mv_files = BTreeSet::new();
        for (seg, _) in &segs {
            assert!(!seg.multi.is_empty());
            let suffixes = seg.file_suffixes().unwrap();
            for (c, m) in &seg.multi {
                assert!(m.in_file());
                assert!(suffixes.contains(&format!("mv{c}")), "{suffixes:?}");
                assert!(storage.exists(&format!("{}.mv{c}", seg.base)).unwrap());
                mv_files.insert(format!("{}.mv{c}", seg.base));
            }
            let nested: Vec<&String> = suffixes
                .iter()
                .filter(|x| x.starts_with('n') && x.contains("mv"))
                .collect();
            assert!(
                !nested.is_empty(),
                "nested tables have multi-valued rows too: {suffixes:?}"
            );
        }
        drop(segs);
        let before = run(&s);
        check_expected(&before, &live);
        ok(&s, "POST", "/mv/_forcemerge?max_num_segments=1", &J::Null);
        let segs = index.shard_segments(0);
        assert_eq!(segs.len(), 1);
        assert!(segs[0].0.multi.values().all(|m| m.in_file()));
        let after = run(&s);
        for (i, (a, b)) in before.iter().zip(&after).enumerate() {
            assert_eq!(a, b, "request {i} differs after the merge: {}", requests()[i]);
        }
        check_expected(&after, &live);
        drop(segs);
        // the merged-away segments took their `.mv` files with them
        for f in &mv_files {
            assert!(!storage.exists(f).unwrap(), "{f} left behind");
        }

        // the merged segment as an old segment: data inline in the meta file, no `.mv` files
        let (seg, _) = index.shard_segments(0).remove(0);
        crate::index::make_meta_legacy(&seg).unwrap();
        for c in seg.multi.keys() {
            assert!(!storage.exists(&format!("{}.mv{c}", seg.base)).unwrap());
        }
        s.save_catalog().unwrap();
        let old = server(storage.clone());
        old.load_catalog().unwrap();
        let reopened = old.cat().write_index("mv").unwrap().unwrap().shard_segments(0);
        assert_eq!(reopened.len(), 1);
        let r = &reopened[0].0;
        assert!(!r.multi.is_empty() && r.multi.values().all(|m| !m.in_file()));
        assert!(
            !r.file_suffixes().unwrap().iter().any(|x| x.contains("mv")),
            "{:?}",
            r.file_suffixes().unwrap()
        );
        let legacy = run(&old);
        for (i, (a, b)) in before.iter().zip(&legacy).enumerate() {
            assert_eq!(a, b, "request {i} differs on the old segment format: {}", requests()[i]);
        }
        // merged again from the old format: back to `.mv` files, same results
        ok(&old, "PUT", "/mv/_doc/1000", &json!({"id": 1000, "l": [1, 2]}));
        ok(&old, "POST", "/mv/_refresh", &J::Null);
        ok(&old, "POST", "/mv/_forcemerge?max_num_segments=1", &J::Null);
        let segs = old.cat().write_index("mv").unwrap().unwrap().shard_segments(0);
        assert_eq!(segs.len(), 1);
        assert!(segs[0].0.multi.values().all(|m| m.in_file()));
        ok(&old, "DELETE", "/mv/_doc/1000", &J::Null);
        ok(&old, "POST", "/mv/_refresh", &J::Null);
        let again = run(&old);
        for (i, (a, b)) in before.iter().zip(&again).enumerate() {
            assert_eq!(
                a,
                b,
                "request {i} differs after merging an old segment: {}",
                requests()[i]
            );
        }
        drop(reopened);
        drop(old);
        drop(seg);
    }
}
