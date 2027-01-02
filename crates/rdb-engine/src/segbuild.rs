//! Building a segment from a batch: sorting by the sort key and writing columns.
use crate::batch::{Array, Batch};
use crate::schema::TableSchema;
use rdb_codec::Bitmap;
use rdb_common::{Error, Result};
use rdb_format::segment::{KeywordOpts, SegmentSummary, SegmentWriter, WriteOpts};
use rdb_format::storage::Storage;
use rdb_format::{ColType, StrVec};
use std::collections::HashMap;

/// Totally ordered key for f64 (−inf < … < −0 < +0 < … < +inf < NaN).
#[inline]
pub fn f64_key(v: f64) -> u64 {
    // all NaNs (any sign and payload) are the same greatest value: otherwise a "negative" NaN,
    // which is easily produced by arithmetic, would sort below −inf, and a "positive" one above +inf
    let b = if v.is_nan() { 0x7ff8_0000_0000_0000 } else { v.to_bits() };
    if b >> 63 == 0 {
        b ^ (1 << 63)
    } else {
        !b
    }
}
#[inline]
pub fn key_f64(k: u64) -> f64 {
    f64::from_bits(if k >> 63 == 1 { k ^ (1 << 63) } else { !k })
}
#[inline]
pub fn i64_key(v: i64) -> u64 {
    (v as u64) ^ (1 << 63)
}

/// Ranks of column values for sorting: (set, key); nulls come first.
fn rank_keys(a: &Array) -> Vec<(bool, u64)> {
    let n = a.len();
    match a {
        Array::F64 { values, .. } => (0..n)
            .map(|i| (a.is_valid(i), if a.is_valid(i) { f64_key(values[i]) } else { 0 }))
            .collect(),
        Array::I64 { values, .. } => (0..n)
            .map(|i| (a.is_valid(i), if a.is_valid(i) { i64_key(values[i]) } else { 0 }))
            .collect(),
        Array::Str { values, .. } => {
            let mut uniq: HashMap<&[u8], u64> = HashMap::new();
            for i in (0..n).filter(|i| a.is_valid(*i)) {
                uniq.entry(values.get(i)).or_insert(0);
            }
            let mut sorted: Vec<&[u8]> = uniq.keys().copied().collect();
            sorted.sort_unstable();
            for (r, k) in sorted.iter().enumerate() {
                if let Some(v) = uniq.get_mut(k) {
                    *v = r as u64;
                }
            }
            (0..n)
                .map(|i| {
                    if a.is_valid(i) {
                        (true, uniq.get(values.get(i)).copied().unwrap_or(0))
                    } else {
                        (false, 0)
                    }
                })
                .collect()
        }
        Array::Dict { codes, dict, .. } => {
            let mut order: Vec<u32> = (0..dict.len() as u32).collect();
            order.sort_unstable_by(|x, y| dict.get(*x as usize).cmp(dict.get(*y as usize)));
            let mut rank = vec![0u64; dict.len()];
            for (r, c) in order.iter().enumerate() {
                let same = r > 0 && dict.get(order[r - 1] as usize) == dict.get(*c as usize);
                rank[*c as usize] = if same { rank[order[r - 1] as usize] } else { r as u64 };
            }
            (0..n)
                .map(|i| {
                    if a.is_valid(i) {
                        (true, rank.get(codes[i] as usize).copied().unwrap_or(0))
                    } else {
                        (false, 0)
                    }
                })
                .collect()
        }
    }
}

/// Row permutation by the schema sort key (stable); `None` if the order does not need to change.
pub fn sort_permutation(schema: &TableSchema, batch: &Batch) -> Option<Vec<u32>> {
    let keys: Vec<Vec<(bool, u64)>> = schema
        .sort_key
        .iter()
        .filter_map(|id| batch.column(*id))
        .map(rank_keys)
        .collect();
    if keys.is_empty() || batch.rows < 2 {
        return None;
    }
    let cmp = |a: &u32, b: &u32| {
        for k in &keys {
            let o = k[*a as usize].cmp(&k[*b as usize]);
            if o != std::cmp::Ordering::Equal {
                return o;
            }
        }
        std::cmp::Ordering::Equal
    };
    let mut perm: Vec<u32> = (0..batch.rows as u32).collect();
    if perm
        .windows(2)
        .all(|w| cmp(&w[0], &w[1]) != std::cmp::Ordering::Greater)
    {
        return None;
    }
    perm.sort_by(cmp);
    Some(perm)
}

fn gather_validity(v: Option<&Bitmap>, perm: &[u32]) -> Option<Bitmap> {
    v.map(|v| Bitmap::from_fn(perm.len(), |i| v.get(perm[i] as usize)))
}

/// Write a batch as a segment. Schema columns that are absent from the batch are considered empty.
pub fn write_segment(
    storage: &dyn Storage,
    path: &str,
    schema: &TableSchema,
    batch: &Batch,
    opts: WriteOpts,
) -> Result<SegmentSummary> {
    for (id, a) in &batch.columns {
        if a.len() != batch.rows {
            return Err(Error::invalid(format!(
                "column {id} has {} rows, batch has {}",
                a.len(),
                batch.rows
            )));
        }
        if schema.col(*id).is_none() {
            return Err(Error::invalid(format!("batch column {id} is not in the schema")));
        }
        a.used_entries()?;
    }
    if batch.columns.is_empty() && batch.rows > 0 {
        return Err(Error::invalid("batch has rows but no columns"));
    }
    let perm = sort_permutation(schema, batch);
    write_segment_with(
        storage,
        path,
        schema,
        perm.as_deref(),
        opts,
        &mut |def| Ok(batch.column(def.id).map(std::borrow::Cow::Borrowed)),
        &mut |_| Ok(()),
    )
}

/// Streaming segment write: columns are requested one at a time (one column in memory at once),
/// `perm` — row order, `progress(bytes written)` is called after each column (for rate limiting); an error ends the
/// write.
pub fn write_segment_with<'a>(
    storage: &dyn Storage,
    path: &str,
    schema: &TableSchema,
    perm: Option<&[u32]>,
    opts: WriteOpts,
    get: &mut dyn FnMut(&crate::schema::ColumnDef) -> Result<Option<std::borrow::Cow<'a, Array>>>,
    progress: &mut dyn FnMut(u64) -> Result<()>,
) -> Result<SegmentSummary> {
    let mut w = SegmentWriter::create(storage, path, opts)?;
    for def in &schema.columns {
        let Some(a) = get(def)? else { continue };
        let a: &Array = &a;
        let n = a.len();
        let validity = match perm {
            Some(p) => gather_validity(a.validity(), p),
            None => a.validity().cloned(),
        };
        let validity = validity.as_ref();
        let kopts = KeywordOpts {
            inverted: def.inverted,
            bloom: def.bloom || def.id == schema.doc_key,
        };
        match (def.ty, a) {
            (ColType::F64, Array::F64 { values, .. }) => match perm {
                Some(p) => w.write_f64(
                    def.id,
                    &p.iter().map(|i| values[*i as usize]).collect::<Vec<_>>(),
                    validity,
                )?,
                None => w.write_f64(def.id, values, validity)?,
            },
            (ColType::F64, Array::I64 { values, .. }) => {
                let v: Vec<f64> = match perm {
                    Some(p) => p.iter().map(|i| values[*i as usize] as f64).collect(),
                    None => values.iter().map(|x| *x as f64).collect(),
                };
                w.write_f64(def.id, &v, validity)?
            }
            (ColType::I64, Array::I64 { values, .. }) => match perm {
                Some(p) => w.write_i64(
                    def.id,
                    &p.iter().map(|i| values[*i as usize]).collect::<Vec<_>>(),
                    validity,
                )?,
                None => w.write_i64(def.id, values, validity)?,
            },
            (ColType::Keyword, Array::Str { values, .. }) => match perm {
                Some(p) => {
                    let mut s = StrVec::with_capacity(p.len(), values.data_len());
                    for i in p {
                        s.push(values.get(*i as usize));
                    }
                    w.write_keyword(def.id, &s, validity, kopts)?
                }
                None => w.write_keyword(def.id, values, validity, kopts)?,
            },
            (ColType::Keyword, Array::Dict { codes, dict, .. }) => {
                let mut s = StrVec::with_capacity(n, 0);
                for i in 0..n {
                    let src = perm.map_or(i, |p| p[i] as usize);
                    // (the code of a null may be any)
                    let set = a.is_valid(src);
                    s.try_push(if set { dict.get(codes[src] as usize) } else { b"" })?;
                }
                w.write_keyword(def.id, &s, validity, kopts)?
            }
            (ty, _) => {
                return Err(Error::invalid(format!(
                    "column '{}' is {ty:?}, batch array has a different type",
                    def.name
                )))
            }
        }
        progress(w.position())?;
    }
    w.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn key_order() {
        let v = [
            f64::NEG_INFINITY,
            -1e300,
            -1.0,
            -0.0,
            0.0,
            5e-324,
            1.0,
            1e300,
            f64::INFINITY,
            f64::NAN,
        ];
        for w in v.windows(2) {
            assert!(f64_key(w[0]) < f64_key(w[1]), "{} < {}", w[0], w[1]);
        }
        for x in v {
            assert_eq!(key_f64(f64_key(x)).to_bits(), x.to_bits());
        }
        assert!(i64_key(i64::MIN) < i64_key(-1) && i64_key(-1) < i64_key(0) && i64_key(0) < i64_key(i64::MAX));
    }
}
