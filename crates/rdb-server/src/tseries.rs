//! The `time_series` aggregation: a bucket per time series, that is per combination of values of the dimension fields
//! (`time_series_dimension: true`) of an index of the mode `time_series`.
//!
//! The series of a document is a column of its own, built per segment and kept in the structure cache. Its text is
//! `ORDER|ID|KEY`: the bytes the buckets of a response are ordered by (the encoding of `_tsid` before it became a hash),
//! `_tsid`, both in hex, and the key of the bucket as JSON. Elasticsearch orders by the first and, when there are more
//! series than `size`, keeps the first ones by the second.
use crate::error::{EsError, EsResult};
use crate::index::{Dv, SegState, STRUCTS};
use crate::mapping::{FType, FieldDef, Mapping, Settings};
use crate::query::ShardCtx;
use crate::util::{murmur3_x64_128, murmur3_x86_32};
use rdb_common::sync::Arc;
use serde_json::{Map, Value as J};
use std::collections::HashMap;

pub const DEFAULT_SIZE: usize = 10_000;

/// The mode of an index, in small letters, if its settings name one.
pub fn mode(settings: &Settings) -> Option<String> {
    let mut flat = Default::default();
    crate::mapping::flatten_settings("", &settings.raw, &mut flat);
    let mode = flat.get("index.mode").or_else(|| flat.get("mode"))?;
    Some(mode.as_str()?.to_ascii_lowercase())
}

/// The dimension fields of an index, in the order of their names; none unless its mode is `time_series`.
pub fn dimensions(settings: &Settings, mapping: &Mapping) -> Vec<FieldDef> {
    if mode(settings).as_deref() != Some("time_series") {
        return vec![];
    }
    let mut dims: Vec<FieldDef> = mapping
        .fields
        .values()
        .filter(|f| {
            f.alias_of.is_none()
                && f.extra
                    .get("time_series_dimension")
                    .is_some_and(|x| x.as_bool() == Some(true) || x.as_str() == Some("true"))
        })
        .cloned()
        .collect();
    dims.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));
    dims
}

fn vint(out: &mut Vec<u8>, mut n: usize) {
    while n > 127 {
        out.push((n & 127) as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

fn hash128(out: &mut Vec<u8>, data: &[u8]) {
    let (a, b) = murmur3_x64_128(data, 0);
    out.extend_from_slice(&a.to_le_bytes());
    out.extend_from_slice(&b.to_le_bytes());
}

/// The text of a series with these dimensions (name, encoded value, printed value).
fn series_text(dims: &[(&str, Vec<u8>, J)]) -> String {
    let mut order = Vec::new();
    vint(&mut order, dims.len());
    // `_tsid`: a hash of the names, one of each value and one of all values. The names and the values go into the
    // hashes with the unused rest of the arrays Elasticsearch holds them in.
    let (mut names, mut values) = (Vec::new(), Vec::new());
    for (name, value, _) in dims {
        vint(&mut order, name.len());
        order.extend_from_slice(name.as_bytes());
        order.extend_from_slice(value);
        names.extend_from_slice(name.as_bytes());
        names.resize(names.len() + 3 * name.encode_utf16().count() - name.len(), 0);
        let held = match value.len() {
            0..=8 => 8,
            n => (n + (n >> 3).max(3)).next_multiple_of(8),
        };
        values.extend_from_slice(value);
        values.resize(values.len() + held - value.len(), 0);
    }
    let mut id = Vec::new();
    vint(&mut id, 32 + 4 * dims.len());
    hash128(&mut id, &names);
    for (_, value, _) in dims {
        id.extend_from_slice(&murmur3_x86_32(value, 0).to_le_bytes());
    }
    hash128(&mut id, &values);
    let key: Map<String, J> = dims.iter().map(|(n, _, v)| (n.to_string(), v.clone())).collect();
    format!("{}|{}|{}", hex(&order), hex(&id), J::Object(key))
}

/// A value of a dimension: as `_tsid` encodes it, and as the key prints it.
fn dimension_value(f: &FieldDef, dv: &Dv, row: usize) -> Option<(Vec<u8>, J)> {
    if let Some(s) = dv.str_arc(row) {
        let text = match f.ty {
            FType::Ip => crate::ip::key_text(&s),
            _ => s.to_string(),
        };
        let mut b = vec![b's'];
        vint(&mut b, text.len());
        b.extend_from_slice(text.as_bytes());
        return Some((b, J::String(text)));
    }
    let n = dv.i64(row)?;
    let b = if matches!(f.ty, FType::Boolean) {
        vec![b'b', if n != 0 { b't' } else { b'f' }]
    } else {
        let mut b = vec![b'l'];
        b.extend_from_slice(&n.to_be_bytes());
        b
    };
    Some((b, J::from(n)))
}

/// The series of the rows of a segment, as a keyword column.
pub fn column(ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<Arc<Dv>> {
    let dims = {
        let settings = ctx
            .index
            .settings
            .read()
            .map_err(|_| EsError::new(500, "exception", "poisoned lock"))?;
        dimensions(&settings, ctx.mapping)
    };
    if dims.is_empty() {
        return Ok(Arc::new(Dv::Missing));
    }
    STRUCTS.get_or_build((st.seg.reader.file_id(), 20, 0), || {
        let cols = dims.iter().map(|f| st.seg.dv(f.col)).collect::<EsResult<Vec<_>>>()?;
        let rows = st.seg.rows as usize;
        crate::memgov::check_room(rows * 4, "<fielddata>")?;
        let mut codes = Vec::with_capacity(rows);
        // the numbers of the values of a row (0: none) tell its series
        let mut seen: HashMap<Box<[(bool, u64)]>, u32> = HashMap::new();
        let mut first: Vec<usize> = Vec::new();
        let mut combo = vec![(false, 0u64); cols.len()];
        for row in 0..rows {
            crate::util::paced(1);
            for (c, dv) in combo.iter_mut().zip(&cols) {
                *c = match &**dv {
                    dv if !dv.has(row) => (false, 0),
                    Dv::K { codes, .. } => (true, codes[row] as u64),
                    Dv::I { vals, .. } => (true, vals[row] as u64),
                    Dv::F { vals, .. } => (true, vals[row].to_bits()),
                    Dv::Part { .. } | Dv::Missing => (false, 0),
                };
            }
            let code = match seen.get(&combo[..]) {
                Some(&c) => c,
                None => {
                    let c = first.len() as u32;
                    if c.is_multiple_of(1024) {
                        crate::memgov::check_search("<fielddata>")?;
                    }
                    first.push(row);
                    seen.insert(combo.clone().into_boxed_slice(), c);
                    c
                }
            };
            codes.push(code);
        }
        let texts: EsResult<Vec<(Arc<str>, u32)>> = first
            .iter()
            .enumerate()
            .map(|(code, &row)| {
                if code % 1024 == 0 {
                    crate::memgov::check_search("<fielddata>")?;
                }
                let values: Vec<(&str, Vec<u8>, J)> = dims
                    .iter()
                    .zip(&cols)
                    .filter_map(|(f, dv)| dimension_value(f, dv, row).map(|(b, j)| (f.path.as_str(), b, j)))
                    .collect();
                Ok((Arc::from(series_text(&values)), code as u32))
            })
            .collect();
        let mut texts = texts?;
        texts.sort_unstable();
        let mut place = vec![0u32; texts.len()];
        for (i, (_, code)) in texts.iter().enumerate() {
            place[*code as usize] = i as u32;
        }
        codes.iter_mut().for_each(|c| *c = place[*c as usize]);
        let dict: Vec<Arc<str>> = texts.into_iter().map(|t| t.0).collect();
        let weight = rows * 4 + dict.iter().map(|t| t.len() + 32).sum::<usize>();
        Ok((
            Dv::K {
                codes,
                valid: None,
                dict: Arc::new(dict),
            },
            weight,
        ))
    })
}

/// `_tsid` of a series text, for the choice of the series a shard sends.
pub fn id_part(text: &str) -> &str {
    text.split('|').nth(1).unwrap_or("")
}

/// The key of the bucket of a series.
pub fn key_part(text: &str) -> J {
    text.splitn(3, '|')
        .nth(2)
        .and_then(|k| crate::jsonin::from_str(k).ok())
        .unwrap_or(J::Null)
}

/// A key of several values as text (`{b=1, h=x}`), as Java prints a map.
pub fn key_text(key: &Map<String, J>) -> String {
    let list: Vec<String> = key
        .iter()
        .map(|(k, v)| match v {
            J::String(s) => format!("{k}={s}"),
            other => format!("{k}={other}"),
        })
        .collect();
    format!("{{{}}}", list.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(v: &str) -> Vec<u8> {
        let mut b = vec![b's', v.len() as u8];
        b.extend_from_slice(v.as_bytes());
        b
    }

    /// `_tsid` of documents of Elasticsearch 9.5.7.
    #[test]
    fn series_ids_are_those_of_elasticsearch() {
        let two = series_text(&[("h", text("h0"), J::from("h0")), ("p", text("p0"), J::from("p0"))]);
        assert_eq!(
            id_part(&two),
            "284292c89224db7c566a37f805d618c210c8aa58282177935e7f554f0ad5cc3e60047054caa89c03a0"
        );
        assert_eq!(key_part(&two), serde_json::json!({"h": "h0", "p": "p0"}));
        let three = series_text(&[
            ("h", text("h1"), J::from("h1")),
            ("ip", text("10.0.0.1"), J::from("10.0.0.1")),
            ("p", text("p1"), J::from("p1")),
        ]);
        assert_eq!(
            id_part(&three),
            "2ccc45df2048fa3bd03160972146a4c8cd3e2939904629ce5140e95ea0ab35482e0134a84bf1ccf0cda42b0cdf"
        );
        // (a series of fewer dimensions comes first, whatever its hash)
        assert!(two < three);
        assert_eq!(key_text(key_part(&two).as_object().unwrap()), "{h=h0, p=p0}");
    }
}
