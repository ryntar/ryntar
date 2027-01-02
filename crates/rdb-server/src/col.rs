//! Column reader without `Dv`: block-wise decoding and point access to one column of a segment, built
//! directly on the core's encoded blocks (`SegmentReader::block` → `EncodedBlock`).
//!
//! Nothing here allocates in proportion to the segment's rows: a block decode fills buffers the caller owns
//! and reuses, a cursor keeps one block (the block cache's `Arc`) at a time. Values have exactly the meaning
//! of the whole-column `Dv` (`Seg::decode_col`): `f64` also reads integer columns, `i64` reads only integer
//! columns, `code` only keyword columns, and an absent column is all null.

use crate::error::{EsError, EsResult};
use crate::index::Seg;
use rdb_codec::block::EncodedBlock;
use rdb_common::sync::Arc;
use rdb_format::segment::{BlockMeta, ColumnMeta};
use rdb_format::{ColType, SegmentReader};

/// One column of one segment.
pub struct Col {
    reader: Arc<SegmentReader>,
    meta: Arc<ColumnMeta>,
    ty: ColType,
    rows: u32,
    block_rows: usize,
}

fn err(msg: String) -> EsError {
    EsError::new(500, "exception", msg)
}

impl Col {
    /// The column `col` of the segment; `None` — the segment has no such column (every row is null).
    pub fn open(seg: &Seg, col: u32) -> EsResult<Option<Col>> {
        seg.reads(col, crate::usage::DOC_VALUES);
        Self::from_reader(&seg.reader, col, seg.rows)
    }

    /// The column `col` of the segment file `reader` of `rows` rows (a segment being written, before its
    /// `Seg` exists).
    pub fn from_reader(reader: &Arc<SegmentReader>, col: u32, rows: u32) -> EsResult<Option<Col>> {
        let Some(meta) = reader.column(col)? else {
            return Ok(None);
        };
        Ok(Some(Col {
            reader: reader.clone(),
            ty: meta.ty,
            meta,
            rows,
            block_rows: reader.block_rows(),
        }))
    }

    pub fn ty(&self) -> ColType {
        self.ty
    }
    pub fn id(&self) -> u32 {
        self.meta.id
    }
    pub fn rows(&self) -> u32 {
        self.rows
    }
    pub fn blocks(&self) -> usize {
        self.meta.blocks.len()
    }
    /// Rows per block (the last block may hold fewer, see `rows_in_block`).
    pub fn block_rows(&self) -> usize {
        self.block_rows
    }
    pub fn rows_in_block(&self, b: usize) -> usize {
        self.reader.rows_in_block(b)
    }
    /// Statistics of block `b`: null count, min/max (i64 or f64 bits by column type; dictionary codes for a
    /// keyword column), sum. Panics when `b >= blocks()`.
    pub fn block_meta(&self, b: usize) -> &BlockMeta {
        &self.meta.blocks[b]
    }

    /// The encoded block `b` (from the block cache).
    pub fn block(&self, b: usize) -> EsResult<Arc<EncodedBlock>> {
        if b >= self.blocks() {
            return Err(err(format!("column {}: block {b} out of range", self.meta.id)));
        }
        Ok(self.reader.block(&self.meta, b)?)
    }

    pub fn cursor(&self) -> ColCursor<'_> {
        ColCursor {
            col: self,
            b: usize::MAX,
            blk: None,
        }
    }

    /// Block `b` of an integer column: `out` gets one value per row of the block (a null slot holds an
    /// arbitrary value), `valid` the validity bitmap words (bit `i` of word `i / 64`; bits past the block's
    /// rows are zero).
    pub fn decode_i64(&self, b: usize, out: &mut Vec<i64>, valid: &mut Vec<u64>) -> EsResult<()> {
        if self.ty != ColType::I64 {
            return Err(self.wrong("decode_i64"));
        }
        let blk = self.block(b)?;
        blk.decode_i64(out)?;
        fill_valid(&blk, valid);
        Ok(())
    }

    /// Block `b` of a double or integer column (integers converted, as `Dv::f64` does).
    pub fn decode_f64(&self, b: usize, out: &mut Vec<f64>, valid: &mut Vec<u64>) -> EsResult<()> {
        if self.ty == ColType::Keyword {
            return Err(self.wrong("decode_f64"));
        }
        let blk = self.block(b)?;
        blk.decode_f64(out)?;
        fill_valid(&blk, valid);
        Ok(())
    }

    /// Block `b` of a keyword column as dictionary codes.
    pub fn decode_codes(&self, b: usize, out: &mut Vec<u32>, valid: &mut Vec<u64>) -> EsResult<()> {
        if self.ty != ColType::Keyword {
            return Err(self.wrong("decode_codes"));
        }
        let blk = self.block(b)?;
        blk.decode_u32(out)?;
        fill_valid(&blk, valid);
        Ok(())
    }

    /// The values of the rows `rows` (ascending offsets in the block) of block `b` of an integer column, each in
    /// the slot of its row, and their bits in `valid`, as [`Col::decode_i64`] gives them for these rows; the
    /// slots and bits of other rows hold anything. The buffers only grow.
    pub fn gather_i64(&self, b: usize, rows: &[u32], out: &mut Vec<i64>, valid: &mut Vec<u64>) -> EsResult<()> {
        if self.ty != ColType::I64 {
            return Err(self.wrong("gather_i64"));
        }
        self.slots(b, out, valid);
        Ok(self.block(b)?.gather_int(rows, out, valid, |v| v)?)
    }

    /// [`Col::gather_i64`] of a double or integer column, as [`Col::decode_f64`].
    pub fn gather_f64(&self, b: usize, rows: &[u32], out: &mut Vec<f64>, valid: &mut Vec<u64>) -> EsResult<()> {
        if self.ty == ColType::Keyword {
            return Err(self.wrong("gather_f64"));
        }
        self.slots(b, out, valid);
        Ok(self.block(b)?.gather_f64(rows, out, valid)?)
    }

    /// [`Col::gather_i64`] of a keyword column, as [`Col::decode_codes`].
    pub fn gather_codes(&self, b: usize, rows: &[u32], out: &mut Vec<u32>, valid: &mut Vec<u64>) -> EsResult<()> {
        if self.ty != ColType::Keyword {
            return Err(self.wrong("gather_codes"));
        }
        self.slots(b, out, valid);
        Ok(self.block(b)?.gather_int(rows, out, valid, |v| v as u32)?)
    }

    /// A slot and a bit for every row of block `b`.
    fn slots<T: Copy + Default>(&self, b: usize, out: &mut Vec<T>, valid: &mut Vec<u64>) {
        let n = self.rows_in_block(b);
        if out.len() < n {
            out.resize(n, T::default());
        }
        if valid.len() < n.div_ceil(64) {
            valid.resize(n.div_ceil(64), 0);
        }
    }

    /// The validity words of block `b` (as the decode functions give them), without decoding its values.
    pub fn validity(&self, b: usize, valid: &mut Vec<u64>) -> EsResult<()> {
        let blk = self.block(b)?;
        fill_valid(&blk, valid);
        Ok(())
    }

    /// Dictionary of a keyword column (empty for other columns: every call but `len` is an error there).
    pub fn dict(&self) -> KwDict<'_> {
        KwDict { col: self }
    }

    fn wrong(&self, what: &str) -> EsError {
        err(format!("{what} on column {} of type {:?}", self.meta.id, self.ty))
    }
}

/// Validity words of a block (bits past the block's rows zero; all ones without nulls), no allocation
/// beyond growing `valid`.
fn fill_valid(blk: &EncodedBlock, valid: &mut Vec<u64>) {
    blk.validity_into(valid);
}

/// Point reads of one column. Holds the current block: reads in ascending row order look a block up once
/// per block; reads in any other order are correct too (a block change is one cache lookup).
pub struct ColCursor<'a> {
    col: &'a Col,
    /// index of the block in `blk` (`usize::MAX`: none yet)
    b: usize,
    /// `None` with a valid `b`: the block is all null (known from its metadata, not loaded)
    blk: Option<Arc<EncodedBlock>>,
}

impl<'a> ColCursor<'a> {
    /// The column read.
    pub fn col(&self) -> &'a Col {
        self.col
    }

    /// The block holding `row` and the row's index in it; `None` — the block is all null.
    #[inline]
    fn seek(&mut self, row: u32) -> EsResult<Option<(&EncodedBlock, usize)>> {
        if row >= self.col.rows {
            return Err(err(format!(
                "column {}: row {row} out of range ({} rows)",
                self.col.meta.id, self.col.rows
            )));
        }
        let br = self.col.block_rows;
        let (b, i) = (row as usize / br, row as usize % br);
        if b != self.b {
            let m = self.col.block_meta(b);
            self.blk = if m.null_count as usize >= self.col.rows_in_block(b) {
                None
            } else {
                Some(self.col.block(b)?)
            };
            self.b = b;
        }
        Ok(self.blk.as_deref().map(|blk| (blk, i)))
    }

    /// Value of an integer column (`None` for other columns, like `Dv::i64`).
    pub fn i64(&mut self, row: u32) -> EsResult<Option<i64>> {
        if self.col.ty != ColType::I64 {
            self.check(row)?;
            return Ok(None);
        }
        match self.seek(row)? {
            Some((blk, i)) => Ok(blk.get_i64(i)?),
            None => Ok(None),
        }
    }

    /// Value of a double or integer column (`None` for a keyword column, like `Dv::f64`).
    pub fn f64(&mut self, row: u32) -> EsResult<Option<f64>> {
        if self.col.ty == ColType::Keyword {
            self.check(row)?;
            return Ok(None);
        }
        match self.seek(row)? {
            Some((blk, i)) => Ok(blk.get_f64(i)?),
            None => Ok(None),
        }
    }

    /// Dictionary code of a keyword column (`None` for other columns, like `Dv::code`).
    pub fn code(&mut self, row: u32) -> EsResult<Option<u32>> {
        if self.col.ty != ColType::Keyword {
            self.check(row)?;
            return Ok(None);
        }
        match self.seek(row)? {
            Some((blk, i)) => Ok(blk.get_i64(i)?.map(|v| v as u32)),
            None => Ok(None),
        }
    }

    /// Whether the row has a value (`Dv::has`).
    pub fn is_valid(&mut self, row: u32) -> EsResult<bool> {
        Ok(self.seek(row)?.is_some_and(|(blk, i)| blk.is_valid(i)))
    }

    fn check(&self, row: u32) -> EsResult<()> {
        if row >= self.col.rows {
            return Err(err(format!(
                "column {}: row {row} out of range ({} rows)",
                self.col.meta.id, self.col.rows
            )));
        }
        Ok(())
    }
}

/// The sorted dictionary of a keyword column of one segment (code = rank of the value by bytes).
pub struct KwDict<'a> {
    col: &'a Col,
}

impl KwDict<'_> {
    /// Number of values (0 for a column that is not a keyword column).
    pub fn len(&self) -> u32 {
        self.col.meta.kw.as_ref().map_or(0, |k| k.dict_count)
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Bytes of the value with this code (a copy; `entry` and `with` borrow instead).
    pub fn get(&self, code: u32) -> EsResult<Vec<u8>> {
        Ok(self.col.reader.dict_get(&self.col.meta, code)?)
    }
    /// `f` applied to the bytes of the value with this code, without copying them.
    pub fn with<R>(&self, code: u32, f: impl FnOnce(&[u8]) -> R) -> EsResult<R> {
        Ok(self.col.reader.dict_with(&self.col.meta, code, f)?)
    }
    /// The value as a string (invalid UTF-8 replaced, as `Dv::K` does).
    pub fn get_str(&self, code: u32) -> EsResult<String> {
        self.with(code, |b| String::from_utf8_lossy(b).into_owned())
    }
    /// Number of chunks the dictionary is stored in (values in code order, see [`KwDict::chunk`]).
    pub fn chunks(&self) -> EsResult<usize> {
        if self.is_empty() {
            return Ok(0);
        }
        Ok(self.col.reader.dict_chunks(&self.col.meta)?)
    }
    /// The values of chunk `c`, in code order (one cache lookup for the chunk: whole-dictionary walks use it).
    pub fn chunk(&self, c: usize) -> EsResult<Arc<rdb_format::StrVec>> {
        Ok(self.col.reader.dict_chunk_at(&self.col.meta, c)?)
    }
    /// Number of values `< key` (`inclusive = false`) or `<= key` (`true`).
    pub fn rank(&self, key: &[u8], inclusive: bool) -> EsResult<u32> {
        Ok(self.col.reader.dict_rank(&self.col.meta, key, inclusive)?)
    }
    /// Code of the value, if the dictionary has it.
    pub fn lookup(&self, key: &[u8]) -> EsResult<Option<u32>> {
        Ok(self.col.reader.dict_lookup(&self.col.meta, key)?)
    }
    /// Codes of many keys given sorted and distinct, in their order; absent keys are left out.
    pub fn lookup_sorted(&self, keys: &[&[u8]]) -> EsResult<Vec<u32>> {
        Ok(self.col.reader.dict_lookup_sorted(&self.col.meta, keys)?)
    }
    /// [`KwDict::lookup_sorted`] of keys packed once for many segments.
    pub fn lookup_keys(&self, keys: &rdb_format::SortedKeys) -> EsResult<Vec<u32>> {
        Ok(self.col.reader.dict_lookup_keys(&self.col.meta, keys)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::Server;
    use crate::index::Dv;
    use crate::oracle::{http, server};
    use serde_json::{json, Map, Value as J};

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
        /// true with probability `p` percent
        fn pct(&mut self, p: u64) -> bool {
            self.below(100) < p
        }
    }

    /// (field, mapping type, expected core column type)
    const FIELDS: &[(&str, &str, ColType)] = &[
        ("lng", "long", ColType::I64),
        ("seq", "long", ColType::I64),
        ("cst", "long", ColType::I64),
        ("rare", "long", ColType::I64),
        ("none", "long", ColType::I64),
        ("int", "integer", ColType::I64),
        ("dbl", "double", ColType::F64),
        ("cstd", "double", ColType::F64),
        ("flt", "float", ColType::F64),
        ("date", "date", ColType::I64),
        ("bool", "boolean", ColType::I64),
        ("kw", "keyword", ColType::Keyword),
        ("kwc", "keyword", ColType::Keyword),
        ("late", "keyword", ColType::Keyword),
        ("ip", "ip", ColType::Keyword),
    ];

    /// One document: random, sorted, constant and sparse data; nulls written as absent or as `null`.
    fn doc(rng: &mut Rng, i: u64) -> J {
        fn put(m: &mut Map<String, J>, k: &str, v: Option<J>, rng: &mut Rng) {
            match v {
                Some(v) => {
                    m.insert(k.into(), v);
                }
                None if rng.pct(50) => {
                    m.insert(k.into(), J::Null);
                }
                None => {}
            }
        }
        let mut m = Map::new();
        // random over the full range, no nulls
        let lng = (rng.next() as i64) >> rng.below(60);
        put(&mut m, "lng", Some(json!(lng)), rng);
        // sorted
        put(&mut m, "seq", Some(json!(i as i64 * 3 - 1000)), rng);
        // constant
        put(&mut m, "cst", Some(json!(42)), rng);
        // ~2% present: sparse presence
        let v = rng.pct(2).then(|| json!(rng.below(1000) as i64 - 500));
        put(&mut m, "rare", v, rng);
        // dense nulls (~50%)
        let v = rng.pct(50).then(|| json!(rng.below(100_000) as i64 - 50_000));
        put(&mut m, "int", v, rng);
        // sparse nulls (~1%)
        let v = (!rng.pct(1)).then(|| json!((rng.below(2_000_000) as f64 - 1e6) / 100.0));
        put(&mut m, "dbl", v, rng);
        put(&mut m, "cstd", Some(json!(1.5)), rng);
        let v = json!((rng.below(1 << 20) as f32 / 7.0) as f64);
        put(&mut m, "flt", Some(v), rng);
        let v = (!rng.pct(1)).then(|| json!(1_600_000_000_000i64 + i as i64 * 1000 + rng.below(10) as i64));
        put(&mut m, "date", v, rng);
        let v = rng.pct(50).then(|| json!(rng.pct(30)));
        put(&mut m, "bool", v, rng);
        let v = rng.pct(50).then(|| json!(format!("w{:05}", rng.below(3000))));
        put(&mut m, "kw", v, rng);
        put(&mut m, "kwc", Some(json!("same")), rng);
        let v = (i >= 9000).then(|| json!(format!("l{}", rng.below(40))));
        put(&mut m, "late", v, rng);
        let v = (!rng.pct(1)).then(|| {
            json!(format!(
                "{}.{}.{}.{}",
                rng.below(256),
                rng.below(256),
                rng.below(256),
                rng.below(256)
            ))
        });
        put(&mut m, "ip", v, rng);
        J::Object(m)
    }

    fn bulk(s: &Server, rng: &mut Rng, from: u64, to: u64) {
        let mut body = String::new();
        for i in from..to {
            body.push_str(&format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n{}\n", doc(rng, i)));
            if (i + 1) % 5000 == 0 || i + 1 == to {
                let (st, r) = http(s, "POST", "/t/_bulk", body.as_bytes());
                assert_eq!(st, 200, "{r}");
                assert_ne!(r["errors"], json!(true), "{r}");
                body.clear();
            }
        }
        let (st, r) = http(s, "POST", "/t/_refresh", b"");
        assert_eq!(st, 200, "{r}");
    }

    fn word(w: &[u64]) -> impl Fn(usize) -> bool + '_ {
        move |i| w[i / 64] >> (i % 64) & 1 == 1
    }

    fn shuffled(n: u32, rng: &mut Rng) -> Vec<u32> {
        let mut v: Vec<u32> = (0..n).collect();
        for i in (1..v.len()).rev() {
            v.swap(i, rng.below(i as u64 + 1) as usize);
        }
        v
    }

    /// Every row through the cursor (in `order`) against the whole-column `Dv`.
    fn check_cursor(col: &Col, dv: &Dv, order: &[u32], what: &str) {
        let mut cur = col.cursor();
        let dict = col.dict();
        for &row in order {
            let r = row as usize;
            assert_eq!(cur.is_valid(row).unwrap(), dv.has(r), "{what} has row {row}");
            assert_eq!(cur.i64(row).unwrap(), dv.i64(r), "{what} i64 row {row}");
            assert_eq!(
                cur.f64(row).unwrap().map(f64::to_bits),
                dv.f64(r).map(f64::to_bits),
                "{what} f64 row {row}"
            );
            let code = cur.code(row).unwrap();
            assert_eq!(code, dv.code(r), "{what} code row {row}");
            if let Some(c) = code {
                assert_eq!(
                    Some(dict.get_str(c).unwrap().as_str()),
                    dv.str(r),
                    "{what} str row {row}"
                );
            }
        }
        assert!(cur.i64(col.rows()).is_err() && cur.is_valid(col.rows()).is_err());
    }

    /// Block decodes and block statistics against the `Dv`.
    fn check_blocks(col: &Col, dv: &Dv, what: &str) {
        let (mut vi, mut vf, mut vc, mut valid) = (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let br = col.block_rows();
        let mut total = 0;
        assert_eq!(col.blocks(), (col.rows() as usize).div_ceil(br));
        for b in 0..col.blocks() {
            let n = col.rows_in_block(b);
            let start = b * br;
            total += n;
            let (mut nulls, mut mn, mut mx, mut sum) = (0u32, i64::MAX, i64::MIN, 0i128);
            let (mut fmn, mut fmx, mut fsum) = (f64::INFINITY, f64::NEG_INFINITY, 0f64);
            let check_valid = |valid: &Vec<u64>| {
                assert_eq!(valid.len(), n.div_ceil(64), "{what} block {b}");
                for i in 0..valid.len() * 64 {
                    let want = i < n && dv.has(start + i);
                    assert_eq!(word(valid)(i), want, "{what} block {b} valid {i}");
                }
            };
            match dv {
                Dv::I { vals, .. } => {
                    col.decode_i64(b, &mut vi, &mut valid).unwrap();
                    check_valid(&valid);
                    assert_eq!(vi.len(), n);
                    col.decode_f64(b, &mut vf, &mut valid).unwrap();
                    check_valid(&valid);
                    assert!(col.decode_codes(b, &mut vc, &mut valid).is_err());
                    for i in 0..n {
                        if dv.has(start + i) {
                            let v = vals[start + i];
                            assert_eq!(vi[i], v, "{what} block {b} row {i}");
                            assert_eq!(vf[i].to_bits(), (v as f64).to_bits());
                            (mn, mx, sum) = (mn.min(v), mx.max(v), sum + v as i128);
                        } else {
                            nulls += 1;
                        }
                    }
                }
                Dv::F { vals, .. } => {
                    col.decode_f64(b, &mut vf, &mut valid).unwrap();
                    check_valid(&valid);
                    assert_eq!(vf.len(), n);
                    assert!(col.decode_i64(b, &mut vi, &mut valid).is_err());
                    assert!(col.decode_codes(b, &mut vc, &mut valid).is_err());
                    for i in 0..n {
                        if dv.has(start + i) {
                            let v = vals[start + i];
                            assert_eq!(vf[i].to_bits(), v.to_bits(), "{what} block {b} row {i}");
                            (fmn, fmx, fsum) = (fmn.min(v), fmx.max(v), fsum + v);
                        } else {
                            nulls += 1;
                        }
                    }
                }
                Dv::K { codes, .. } => {
                    col.decode_codes(b, &mut vc, &mut valid).unwrap();
                    check_valid(&valid);
                    assert_eq!(vc.len(), n);
                    assert!(col.decode_i64(b, &mut vi, &mut valid).is_err());
                    assert!(col.decode_f64(b, &mut vf, &mut valid).is_err());
                    for i in 0..n {
                        if dv.has(start + i) {
                            let v = codes[start + i];
                            assert_eq!(vc[i], v, "{what} block {b} row {i}");
                            (mn, mx) = (mn.min(v as i64), mx.max(v as i64));
                        } else {
                            nulls += 1;
                        }
                    }
                }
                Dv::Part { .. } | Dv::Missing => unreachable!(),
            }
            let m = col.block_meta(b);
            assert_eq!(m.null_count, nulls, "{what} block {b} null_count");
            if m.has_minmax {
                assert!((nulls as usize) < n, "{what} block {b}: min/max of an all-null block");
                match col.ty() {
                    ColType::F64 => {
                        assert_eq!((f64::from_bits(m.min), f64::from_bits(m.max)), (fmn, fmx), "{what} {b}");
                        let s = f64::from_bits(m.sum[0]);
                        assert!((s - fsum).abs() <= 1e-9 * fsum.abs().max(1.0), "{what} block {b} sum");
                    }
                    ColType::I64 => {
                        assert_eq!((m.min as i64, m.max as i64), (mn, mx), "{what} block {b} min/max");
                        let s = (m.sum[0] as u128 | (m.sum[1] as u128) << 64) as i128;
                        assert_eq!(s, sum, "{what} block {b} sum");
                    }
                    ColType::Keyword => {
                        assert_eq!((m.min as i64, m.max as i64), (mn, mx), "{what} block {b} min/max")
                    }
                }
            } else {
                assert_eq!(nulls as usize, n, "{what} block {b}: no min/max but has values");
            }
        }
        assert_eq!(total, col.rows() as usize);
        assert!(col.decode_i64(col.blocks(), &mut vi, &mut valid).is_err());
    }

    /// The dictionary against the `Dv::K` dictionary: get, lookup, rank, lookup_sorted.
    fn check_dict(col: &Col, dict: &[Arc<str>], rng: &mut Rng, what: &str) {
        let d = col.dict();
        assert_eq!(d.len() as usize, dict.len(), "{what}");
        for (c, s) in dict.iter().enumerate() {
            assert_eq!(d.get(c as u32).unwrap(), s.as_bytes(), "{what} code {c}");
            assert!(d.with(c as u32, |b| b == s.as_bytes()).unwrap(), "{what} with {c}");
            assert_eq!(d.get_str(c as u32).unwrap(), &**s, "{what} get_str {c}");
            assert_eq!(d.lookup(s.as_bytes()).unwrap(), Some(c as u32), "{what} lookup {s}");
        }
        assert!(d.get(dict.len() as u32).is_err());
        assert!(d.with(dict.len() as u32, |_| ()).is_err());
        let mut probes: Vec<Vec<u8>> = vec![b"".to_vec(), b"\0".to_vec(), b"\xff\xff".to_vec(), b"w".to_vec()];
        for s in dict.iter() {
            probes.push(s.as_bytes().to_vec());
            let mut x = s.as_bytes().to_vec();
            x.push(0);
            probes.push(x);
            let x = s.as_bytes()[..s.len() - 1].to_vec();
            probes.push(x);
        }
        for _ in 0..200 {
            probes.push(format!("w{:05}", rng.below(4000)).into_bytes());
            probes.push(format!("{}.{}", rng.below(300), rng.below(300)).into_bytes());
        }
        for p in &probes {
            let lt = dict.partition_point(|s| s.as_bytes() < p.as_slice()) as u32;
            let le = dict.partition_point(|s| s.as_bytes() <= p.as_slice()) as u32;
            assert_eq!(d.rank(p, false).unwrap(), lt, "{what} rank < {p:?}");
            assert_eq!(d.rank(p, true).unwrap(), le, "{what} rank <= {p:?}");
            let want = (le > lt).then_some(lt);
            assert_eq!(d.lookup(p).unwrap(), want, "{what} lookup {p:?}");
        }
        probes.sort();
        probes.dedup();
        let keys: Vec<&[u8]> = probes.iter().map(|p| p.as_slice()).collect();
        let want: Vec<u32> = keys
            .iter()
            .filter_map(|k| dict.binary_search_by(|s| s.as_bytes().cmp(k)).ok().map(|c| c as u32))
            .collect();
        assert_eq!(d.lookup_sorted(&keys).unwrap(), want, "{what} lookup_sorted");
    }

    /// The data really has the shapes the test claims to cover (presence kinds and constant blocks).
    fn check_coverage(col: &Col, f: &str, what: &str) {
        for b in 0..col.blocks() {
            let (n, nulls) = (col.rows_in_block(b) as f64, col.block_meta(b).null_count as f64);
            let late_empty = f == "late" && (b + 1) * col.block_rows() <= 9000 && col.rows() >= 9000;
            let frac = nulls / n;
            let ok = match f {
                "rare" => frac > 0.95,
                "int" | "bool" | "kw" => (0.4..0.6).contains(&frac),
                "dbl" | "date" | "ip" => frac > 0.0 && frac < 0.03,
                "late" if late_empty => frac == 1.0,
                "late" => frac < 1.0,
                _ => frac == 0.0,
            };
            assert!(ok, "{what} block {b}: null fraction {frac}");
            let blk = col.block(b).unwrap();
            assert_eq!(blk.all_null(), frac == 1.0);
            if f == "cst" {
                assert_eq!(blk.const_i64(), Some(42), "{what}");
            }
        }
    }

    /// Every field of every segment of the index.
    fn check_index(s: &Server, rng: &mut Rng, stage: &str) -> usize {
        let idx = s.catalog.read().unwrap().indices.get("t").cloned().unwrap();
        let cols: Vec<(&str, ColType, u32)> = {
            let m = idx.mapping();
            FIELDS.iter().map(|(f, _, t)| (*f, *t, m.get(f).unwrap().col)).collect()
        };
        let snap = idx.shards[0].snapshot();
        let mut multi_block = 0;
        for st in &snap.segs {
            let seg = &*st.seg;
            if seg.rows as usize > seg.reader.block_rows() {
                multi_block += 1;
            }
            for &(f, ty, c) in &cols {
                let what = format!("{stage} seg {} field {f}", seg.id);
                let dv = seg.dv(c).unwrap();
                let col = Col::open(seg, c).unwrap();
                let col = match (&*dv, col) {
                    (Dv::Missing, None) => {
                        assert!(matches!(f, "none" | "late"), "{what}: absent");
                        continue;
                    }
                    (Dv::Missing, Some(_)) | (_, None) => panic!("{what}: presence differs"),
                    (_, Some(col)) => col,
                };
                assert_eq!(col.ty(), ty, "{what}");
                assert_eq!((col.rows(), col.id()), (seg.rows, c));
                match (&*dv, ty) {
                    (Dv::I { .. }, ColType::I64) | (Dv::F { .. }, ColType::F64) => {
                        assert!(col.dict().is_empty())
                    }
                    (Dv::K { dict, .. }, ColType::Keyword) => check_dict(&col, dict, rng, &what),
                    _ => panic!("{what}: Dv kind differs from the column type"),
                }
                check_blocks(&col, &dv, &what);
                check_coverage(&col, f, &what);
                let asc: Vec<u32> = (0..seg.rows).collect();
                check_cursor(&col, &dv, &asc, &format!("{what} asc"));
                check_cursor(&col, &dv, &shuffled(seg.rows, rng), &format!("{what} random"));
            }
        }
        multi_block
    }

    #[test]
    fn col_matches_dv_on_every_type_presence_and_segment() {
        let s = server();
        let props: Map<String, J> = FIELDS
            .iter()
            .map(|(f, t, _)| (f.to_string(), json!({ "type": t })))
            .collect();
        let body = json!({"settings": {"number_of_shards": 1}, "mappings": {"properties": props}});
        let (st, r) = http(&s, "PUT", "/t", body.to_string().as_bytes());
        assert_eq!(st, 200, "{r}");
        let mut rng = Rng(0x9e37_79b9_7f4a_7c15);
        // a segment of 20 000 rows (3 blocks, the first all null for `late`) and one of 5 000 (1 block)
        bulk(&s, &mut rng, 0, 20_000);
        bulk(&s, &mut rng, 20_000, 25_000);
        let idx = s.catalog.read().unwrap().indices.get("t").cloned().unwrap();
        assert!(idx.shards[0].snapshot().segs.len() >= 2);
        assert!(check_index(&s, &mut rng, "flushed") >= 1);
        // the merged segment is written by the merge path
        let (st, r) = http(&s, "POST", "/t/_forcemerge?max_num_segments=1", b"");
        assert_eq!(st, 200, "{r}");
        let snap = idx.shards[0].snapshot();
        assert_eq!(snap.segs.len(), 1);
        assert_eq!(snap.segs[0].seg.rows, 25_000);
        assert_eq!(check_index(&s, &mut rng, "merged"), 1);
    }
}
