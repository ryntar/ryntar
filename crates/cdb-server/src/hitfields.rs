//! What a search hit carries besides `_source`: `fields`, `docvalue_fields`, `script_fields`, `_explanation`.
//! Also the view of a segment row that scripts read (`doc['field'].value`).
use crate::error::{EsError, EsResult};
use crate::index::{Dv, MultiCol, SegState};
use crate::mapping::{FType, FieldDef, Mapping};
use crate::query::{ShardCtx, Q};
use crate::script::{DocView, Val};
use cdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};

/// Columns of one segment bound to the fields a script reads: resolved once per segment, read per row.
pub struct SegBinding {
    cols: Vec<(String, Col)>,
}

enum Col {
    Unmapped,
    /// text has no doc values
    Text,
    Num(Arc<Dv>, Option<Arc<MultiCol>>),
    Bool(Arc<Dv>, Option<Arc<MultiCol>>),
    Str(Arc<Dv>, Option<Arc<MultiCol>>),
    /// `ip` keys, read as the addresses they stand for
    Ip(Arc<Dv>, Option<Arc<MultiCol>>),
    /// the lower bounds of a range field: a script can ask whether a document has a value, not read it
    Range(Arc<Dv>, String),
    /// the vectors of a `dense_vector` field, read by the vector functions
    Vector(crate::vectors::ScriptVec),
    /// latitudes and longitudes of a `geo_point` field
    Geo(Arc<Dv>, Arc<Dv>, Option<Arc<MultiCol>>),
}

impl SegBinding {
    pub fn new(fields: &[String], ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<SegBinding> {
        let mut cols = Vec::with_capacity(fields.len());
        for name in fields {
            let col = match ctx.mapping.get(name) {
                None => Col::Unmapped,
                Some(f) if f.ty.is_text() => Col::Text,
                Some(f) if matches!(f.ty, FType::DenseVector(_)) => match &f.ty {
                    FType::DenseVector(spec) => Col::Vector(crate::vectors::ScriptVec::new(f, spec, st)?),
                    _ => Col::Unmapped,
                },
                Some(f) if matches!(f.ty, FType::GeoPoint) => Col::Geo(
                    st.seg.dv(f.col)?,
                    st.seg.dv(f.col + 1)?,
                    st.seg.multi.get(&f.col).cloned(),
                ),
                Some(f) => {
                    let dv = st.seg.dv(f.col)?;
                    let mv = st.seg.multi.get(&f.col).cloned();
                    match &f.ty {
                        FType::Keyword { .. } => Col::Str(dv, mv),
                        FType::Ip => {
                            crate::ip::check_doc_values(f)?;
                            Col::Ip(dv, mv)
                        }
                        FType::Range(_) => Col::Range(dv, f.path.clone()),
                        FType::Version => {
                            return Err(EsError::illegal(
                                "not supported by this server: [version] fields in scripts",
                            ))
                        }
                        FType::Boolean => Col::Bool(dv, mv),
                        _ => Col::Num(dv, mv),
                    }
                }
            };
            cols.push((name.clone(), col));
        }
        Ok(SegBinding { cols })
    }

    pub fn row(&self, row: u32, score: f32) -> RowDoc<'_> {
        RowDoc { b: self, row, score }
    }

    /// The column of a field as a compiled script reads it (see [`crate::script::Program::fast`]).
    pub fn fast_col(&self, field: &str) -> Option<crate::script::FastCol> {
        match self.cols.iter().find(|(n, _)| n == field)?.1 {
            Col::Num(ref dv, _) => Some(crate::script::FastCol::Num(dv.clone())),
            Col::Geo(ref la, ref lo, _) => Some(crate::script::FastCol::Geo(la.clone(), lo.clone())),
            Col::Vector(ref v) => v.fast_col().map(crate::script::FastCol::Vector),
            _ => None,
        }
    }

    fn col(&self, field: &str) -> EsResult<&Col> {
        match self.cols.iter().find(|(n, _)| n == field) {
            Some((_, Col::Unmapped)) | None => Err(EsError::new(
                400,
                "script_exception",
                format!("runtime error: No field found for [{field}] in mapping"),
            )),
            Some((_, Col::Text)) => Err(EsError::illegal(format!(
                "Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on [{field}] in order to load field data by uninverting the inverted index. Note that this can use significant memory."
            ))),
            Some((_, c)) => Ok(c),
        }
    }
}

/// One row of a segment as a script sees it.
pub struct RowDoc<'a> {
    b: &'a SegBinding,
    row: u32,
    score: f32,
}

impl DocView for RowDoc<'_> {
    fn value(&self, field: &str) -> EsResult<Val> {
        let r = self.row as usize;
        Ok(match self.b.col(field)? {
            Col::Num(dv, _) => dv.f64(r).map_or(Val::Null, Val::Num),
            Col::Bool(dv, _) => dv.i64(r).map_or(Val::Null, |x| Val::Bool(x != 0)),
            Col::Str(dv, _) => dv.str(r).map_or(Val::Null, |s| Val::Str(s.to_string())),
            Col::Ip(dv, _) => dv.str(r).map_or(Val::Null, |s| Val::Str(crate::ip::key_text(s))),
            Col::Range(_, path) => return Err(crate::ranges::no_script_values(path)),
            Col::Vector(_) => {
                return Err(EsError::new(
                    400,
                    "script_exception",
                    format!("runtime error: [{field}] is a vector field: read it with the vector functions"),
                ))
            }
            Col::Geo(..) => {
                return Err(EsError::new(
                    400,
                    "script_exception",
                    format!("runtime error: [{field}] is a geo_point field: read its .lat and .lon"),
                ))
            }
            Col::Unmapped | Col::Text => Val::Null,
        })
    }

    fn geo(&self, field: &str) -> EsResult<Option<(f64, f64)>> {
        let r = self.row as usize;
        match self.b.col(field)? {
            Col::Geo(lat, lon, _) => Ok(lat.f64(r).zip(lon.f64(r))),
            _ => Err(EsError::new(
                400,
                "script_exception",
                format!("runtime error: field [{field}] is not a [geo_point] field"),
            )),
        }
    }

    fn count(&self, field: &str) -> EsResult<usize> {
        Ok(match self.b.col(field)? {
            Col::Num(dv, mv) | Col::Bool(dv, mv) | Col::Str(dv, mv) | Col::Ip(dv, mv) => {
                if dv.has(self.row as usize) {
                    1 + mv.as_ref().map_or(0, |m| m.range(self.row).len())
                } else {
                    0
                }
            }
            // (the ranges of a document are one value)
            Col::Range(dv, _) => dv.has(self.row as usize) as usize,
            Col::Vector(v) => v.has(self.row) as usize,
            Col::Geo(lat, _, mv) => {
                if lat.has(self.row as usize) {
                    1 + mv.as_ref().map_or(0, |m| m.range(self.row).len())
                } else {
                    0
                }
            }
            Col::Unmapped | Col::Text => 0,
        })
    }

    fn vector(&self, field: &str) -> EsResult<(&crate::vectors::ScriptVec, u32)> {
        match self.b.col(field)? {
            Col::Vector(v) => Ok((v, self.row)),
            _ => Err(EsError::new(
                400,
                "script_exception",
                format!("runtime error: field [{field}] is not a [dense_vector] field"),
            )),
        }
    }

    fn has(&self, field: &str) -> bool {
        self.b
            .cols
            .iter()
            .any(|(n, c)| n == field && !matches!(c, Col::Unmapped))
    }

    fn score(&self) -> f64 {
        self.score as f64
    }
}

/// One entry of `fields` / `docvalue_fields`: a field name or pattern and an optional output format.
#[derive(Clone, Debug)]
pub struct FieldReq {
    pub pattern: String,
    pub format: Option<String>,
}

/// `["a", {"field": "b*", "format": "epoch_millis"}]`
pub fn parse_field_list(name: &str, v: &J) -> EsResult<Vec<FieldReq>> {
    let one = |x: &J| -> EsResult<FieldReq> {
        match x {
            J::String(s) => Ok(FieldReq {
                pattern: s.clone(),
                format: None,
            }),
            J::Object(o) => Ok(FieldReq {
                pattern: o
                    .get("field")
                    .and_then(|f| f.as_str())
                    .ok_or_else(|| EsError::parsing(format!("[{name}] requires [field]")))?
                    .to_string(),
                format: o.get("format").and_then(|f| f.as_str()).map(String::from),
            }),
            _ => Err(EsError::parsing(format!("[{name}] malformed"))),
        }
    };
    match v {
        J::Array(a) => a.iter().map(one).collect(),
        x => Ok(vec![one(x)?]),
    }
}

/// Leaf values of `_source` at a dotted path: descends objects and arrays; a key may itself contain dots.
pub fn source_values<'a>(v: &'a J, path: &str, out: &mut Vec<&'a J>) {
    match v {
        J::Array(a) => a.iter().for_each(|x| source_values(x, path, out)),
        J::Object(o) => {
            if let Some(x) = o.get(path) {
                leaves(x, out);
            }
            for (i, _) in path.match_indices('.') {
                if let Some(x) = o.get(&path[..i]) {
                    source_values(x, &path[i + 1..], out);
                }
            }
        }
        _ => {}
    }
}

/// As [`source_values`], with every explicit `null` standing for `null` (the `null_value` of the field).
pub(crate) fn source_values_or<'a>(v: &'a J, path: &str, null: &'a J, out: &mut Vec<&'a J>) {
    fn leaves_or<'a>(v: &'a J, null: &'a J, out: &mut Vec<&'a J>) {
        match v {
            J::Array(a) => a.iter().for_each(|x| leaves_or(x, null, out)),
            J::Null => out.push(null),
            x => out.push(x),
        }
    }
    match v {
        J::Array(a) => a.iter().for_each(|x| source_values_or(x, path, null, out)),
        J::Object(o) => {
            if let Some(x) = o.get(path) {
                leaves_or(x, null, out);
            }
            for (i, _) in path.match_indices('.') {
                if let Some(x) = o.get(&path[..i]) {
                    source_values_or(x, &path[i + 1..], null, out);
                }
            }
        }
        _ => {}
    }
}

/// An empty string in a numeric field is a null (see the indexing of values): it stands for the `null_value`.
pub(crate) fn empty_strings_as_null<'a>(f: &'a FieldDef, raw: &mut [&'a J]) {
    let Some(null) = &f.null_value else { return };
    if (f.ty.is_float() || f.ty.is_integer()) && !matches!(f.ty, FType::Date { .. } | FType::Boolean) {
        for v in raw.iter_mut() {
            if matches!(v, J::String(s) if s.is_empty()) {
                *v = null;
            }
        }
    }
}

fn leaves<'a>(v: &'a J, out: &mut Vec<&'a J>) {
    match v {
        J::Array(a) => a.iter().for_each(|x| leaves(x, out)),
        J::Null => {}
        x => out.push(x),
    }
}

fn num_of(v: &J) -> Option<f64> {
    match v {
        J::Number(n) => n.as_f64(),
        J::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn f64_json(x: f64) -> J {
    serde_json::Number::from_f64(x).map(J::Number).unwrap_or(J::Null)
}

/// A source value as the field type presents it (`fields` semantics); `None` — the value does not parse
/// (ignored, as a malformed value is).
fn typed_value(f: &FieldDef, v: &J, format: Option<&str>) -> Option<J> {
    Some(match &f.ty {
        FType::Keyword { ignore_above } => {
            let s = match v {
                J::String(s) => s.clone(),
                J::Bool(b) => b.to_string(),
                J::Number(n) => n.to_string(),
                _ => return None,
            };
            if ignore_above.is_some_and(|n| s.chars().count() > n) {
                return None;
            }
            J::String(s)
        }
        FType::Text { .. } | FType::SearchAsYouType { .. } => match v {
            J::String(s) => J::String(s.clone()),
            J::Bool(_) | J::Number(_) => J::String(v.to_string()),
            _ => return None,
        },
        FType::Long | FType::Integer | FType::Short | FType::Byte => match v {
            J::Number(n) if n.is_i64() || n.is_u64() => v.clone(),
            // a whole number written as a string keeps all its digits (a double would round past 2^53)
            J::String(t) if t.trim().parse::<i64>().is_ok() => J::from(t.trim().parse::<i64>().ok()?),
            other => J::from(num_of(other)?.trunc() as i64),
        },
        FType::Double => f64_json(num_of(v)?),
        FType::Float | FType::HalfFloat => {
            // the value the field stores: single precision, printed the way a float prints
            let x = match matches!(f.ty, FType::HalfFloat) {
                true => crate::query::half(num_of(v)?) as f32,
                false => num_of(v)? as f32,
            };
            x.to_string().parse::<f64>().ok().map(f64_json)?
        }
        FType::Date { format: mapped } => {
            let ms = crate::index::parse_date(v)?;
            match format {
                Some("epoch_millis") => J::String(ms.to_string()),
                Some(fm) => J::String(crate::datemath::format_date(Some(fm), ms, &crate::tz::Zone::UTC)),
                None => {
                    let fm = mapped
                        .split("||")
                        .next()
                        .filter(|m| !m.is_empty() && *m != "epoch_millis");
                    J::String(crate::datemath::format_date(
                        fm.filter(|m| *m != "strict_date_optional_time"),
                        ms,
                        &crate::tz::Zone::UTC,
                    ))
                }
            }
        }
        FType::Boolean => match v {
            J::Bool(_) => v.clone(),
            J::String(s) if s == "true" => J::Bool(true),
            J::String(s) if s == "false" || s.is_empty() => J::Bool(false),
            _ => return None,
        },
        FType::GeoPoint => {
            let (lat, lon) = crate::geo::parse_point(v)?;
            // (in the order of the `HashMap` Elasticsearch prints)
            json!({"coordinates": [lon, lat], "type": "Point"})
        }
        FType::GeoShape => v.clone(),
        FType::Ip => J::String(crate::ip::format(&crate::ip::parse(v.as_str()?)?)),
        FType::Version => J::String(v.as_str()?.to_string()),
        FType::Range(kind) => crate::ranges::fetch_value(f, kind, v, format)?,
        // (a vector is fetched as a whole, see `source_fields`)
        FType::DenseVector(_) => return None,
    })
}

/// Field of the mapping whose values come from `_source` at this path.
fn source_path(f: &FieldDef) -> &str {
    if f.source_path.is_empty() {
        &f.path
    } else {
        &f.source_path
    }
}

/// `fields`: values of the requested fields read from `_source` and presented by their mapped type. Every value
/// is an array. `sorted` gives `docvalue_fields` semantics: values in doc-values order, text fields refused.
/// Values that cannot be presented (a range with a `null` bound) go to `ignored`, as they are in `_source`.
#[cfg(test)]
pub fn source_fields(
    mapping: &Mapping,
    src: &J,
    reqs: &[FieldReq],
    doc_values: bool,
    out: &mut Map<String, J>,
    ignored: &mut Map<String, J>,
) -> EsResult<()> {
    source_fields_at(mapping, src, reqs, doc_values, None, out, ignored)
}

/// [`source_fields`] for a hit at a level: `scope` — the nested path of a hit that is a nested object, whose
/// `src` is the object put back at its path. Doc values exist at the level a field is stored at only; the
/// `fields` of nested fields are grouped by nested object (see `nested::group_fields`).
pub fn source_fields_at(
    mapping: &Mapping,
    src: &J,
    reqs: &[FieldReq],
    doc_values: bool,
    scope: Option<&str>,
    out: &mut Map<String, J>,
    ignored: &mut Map<String, J>,
) -> EsResult<()> {
    let has_nested = !mapping.nested.is_empty();
    let mut grouped: Vec<(&FieldDef, Option<&str>)> = Vec::new();
    for r in reqs {
        for f in mapping.matching(&r.pattern) {
            // internal subfields of search_as_you_type are not fields of the document
            if f.shingle != 0 {
                continue;
            }
            if has_nested {
                if doc_values && !f.ty.is_text() && !f.in_scope(scope) {
                    continue;
                }
                if !doc_values && f.nested.is_some() {
                    if matches!(f.ty, FType::Range(_) | FType::GeoPoint | FType::GeoShape) {
                        return Err(EsError::illegal(format!(
                            "not supported by this server: [fields] of field [{}] of type [{}] inside a nested object",
                            f.path,
                            f.type_name()
                        )));
                    }
                    if matches!(f.ty, FType::Ip) && r.format.is_some() {
                        return Err(EsError::illegal(format!(
                            "error fetching [{0}]: Field [{0}] of type [ip] doesn't support formats.",
                            f.path
                        )));
                    }
                    grouped.push((f, r.format.as_deref()));
                    continue;
                }
            }
            if doc_values && f.ty.is_text() {
                if r.pattern.contains('*') {
                    continue;
                }
                return Err(EsError::illegal(format!(
                    "Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on [{}] in order to load field data by uninverting the inverted index. Note that this can use significant memory.",
                    f.path
                )));
            }
            if matches!(f.ty, FType::Ip) {
                if r.format.is_some() {
                    return Err(EsError::illegal(if doc_values {
                        format!("Field [{}] of type [ip] does not support custom formats", f.path)
                    } else {
                        format!(
                            "error fetching [{0}]: Field [{0}] of type [ip] doesn't support formats.",
                            f.path
                        )
                    }));
                }
                if doc_values {
                    crate::ip::check_doc_values(f)?;
                }
            }
            match &f.ty {
                FType::Range(kind) => {
                    crate::ranges::fetch(f, kind, src, r.format.as_deref(), doc_values, out, ignored)?;
                    continue;
                }
                FType::DenseVector(spec) => {
                    let stored = mapping.vectors_in_source;
                    crate::vectors::fetch(f, spec, src, r.format.as_deref(), doc_values, stored, out)?;
                    continue;
                }
                _ => {}
            }
            if crate::sparse::is_sparse(f) {
                if doc_values {
                    return Err(crate::search::rank_feature_no_values(crate::sparse::TYPE));
                }
                if let Some(v) = crate::sparse::read_all(src, source_path(f)) {
                    out.insert(f.path.clone(), json!([v]));
                }
                continue;
            }
            let mut raw = Vec::new();
            if matches!(f.ty, FType::GeoPoint | FType::GeoShape) {
                // a point or a shape is one value even when it is written as an array or an object
                let mut holders = Vec::new();
                source_holders(src, source_path(f), &mut holders);
                raw = holders;
            } else if let Some(null) = &f.null_value {
                source_values_or(src, source_path(f), null, &mut raw);
            } else {
                source_values(src, source_path(f), &mut raw);
            }
            empty_strings_as_null(f, &mut raw);
            let mut vals: Vec<J> = raw
                .into_iter()
                .filter_map(|v| typed_value(f, v, r.format.as_deref()))
                .collect();
            if vals.is_empty() {
                continue;
            }
            if doc_values {
                sort_doc_values(&f.ty, &mut vals);
            }
            out.insert(f.path.clone(), J::Array(vals));
        }
    }
    if !grouped.is_empty() {
        let present =
            |f: &FieldDef, v: &J, format: Option<&str>| -> Vec<J> { typed_value(f, v, format).into_iter().collect() };
        crate::nested::group_fields(mapping, src, &grouped, &present, out);
    }
    Ok(())
}

/// The `fields` of a hit and its `ignored_field_values`, in the order of Elasticsearch's map of them: the
/// values of `docvalue_fields` and of the collapsed field, then of scripts, then of `fields`, which were
/// gathered in a map of their own and replace a doc value of the same name.
#[derive(Default)]
pub struct HitFields {
    direct: Map<String, J>,
    fetched: Map<String, J>,
    ignored: Map<String, J>,
}

impl HitFields {
    /// Reads `docvalue_fields` and `fields` of a hit ([`source_fields_at`]).
    pub fn read(
        &mut self,
        mapping: &Mapping,
        src: &J,
        doc_values: &[FieldReq],
        fields: &[FieldReq],
        scope: Option<&str>,
    ) -> EsResult<()> {
        let HitFields {
            direct,
            fetched,
            ignored,
        } = self;
        source_fields_at(mapping, src, doc_values, true, scope, direct, ignored)?;
        source_fields_at(mapping, src, fields, false, scope, fetched, ignored)
    }

    /// The value of the collapsed field or of a script, unless the name is taken.
    pub fn direct(&mut self, name: &str, v: J) {
        if !self.direct.contains_key(name) {
            self.direct.insert(name.to_string(), v);
        }
    }

    /// The values of the requested fields that the document had ignored (`ignore_above`, `ignore_malformed`),
    /// as they are in `_source`; `names`: its fields with such values.
    pub fn read_ignored(&mut self, mapping: &Mapping, src: &J, names: &[Arc<str>], fields: &[FieldReq]) {
        for name in names {
            if !fields
                .iter()
                .any(|r| r.pattern == **name || crate::util::wildcard(&r.pattern, name))
            {
                continue;
            }
            let field = mapping.get(name);
            let mut found = Vec::new();
            source_values(src, field.map_or(&**name, source_path), &mut found);
            // (the other values of the field are among its `fields`)
            found.retain(|v| field.is_none_or(|f| typed_value(f, v, None).is_none()));
            if !found.is_empty() {
                let found = found.into_iter().cloned().collect();
                self.ignored.insert(name.to_string(), J::Array(found));
            }
        }
    }

    /// `fields` and `ignored_field_values`.
    pub fn finish(self) -> (Map<String, J>, Map<String, J>) {
        let HitFields {
            mut direct,
            fetched,
            ignored,
        } = self;
        if direct.len() + fetched.len() + ignored.len() < 2 {
            direct.extend(fetched);
            return (direct, ignored);
        }
        let order = || {
            let mut all: crate::jmap::JavaMap = direct.keys().collect();
            let mut names: Vec<&String> = fetched.keys().collect();
            names.extend(ignored.keys().filter(|k| !fetched.contains_key(*k)));
            names.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            all.put_all(names.into_iter().collect());
            all
        };
        let (of_fields, of_ignored) = (order(), order());
        direct.extend(fetched);
        (
            crate::jmap::arrange(direct, of_fields),
            crate::jmap::arrange(ignored, of_ignored),
        )
    }
}

/// Values at a path without descending into the value itself (geo values are objects or arrays).
fn source_holders<'a>(v: &'a J, path: &str, out: &mut Vec<&'a J>) {
    match v {
        J::Array(a) => a.iter().for_each(|x| source_holders(x, path, out)),
        J::Object(o) => {
            if let Some(x) = o.get(path) {
                if !x.is_null() {
                    out.push(x);
                }
            }
            for (i, _) in path.match_indices('.') {
                if let Some(x) = o.get(&path[..i]) {
                    source_holders(x, &path[i + 1..], out);
                }
            }
        }
        _ => {}
    }
}

/// Doc values order: numbers ascending (duplicates kept), keywords ascending and distinct.
fn sort_doc_values(ty: &FType, vals: &mut Vec<J>) {
    match ty {
        FType::Keyword { .. } => {
            vals.sort_by(|a, b| {
                a.as_str()
                    .unwrap_or("")
                    .as_bytes()
                    .cmp(b.as_str().unwrap_or("").as_bytes())
            });
            vals.dedup();
        }
        FType::Version => {
            vals.sort_by_cached_key(|v| crate::version::key(v.as_str().unwrap_or("")));
            vals.dedup();
        }
        FType::Ip => {
            // address order, which is not the order of the printed form
            vals.sort_by_cached_key(|v| v.as_str().and_then(crate::ip::parse));
            vals.dedup();
        }
        FType::Boolean => vals.sort_by_key(|v| v.as_bool().unwrap_or(false)),
        t if t.is_numeric() && !matches!(t, FType::Date { .. }) => vals.sort_by(|a, b| {
            a.as_f64()
                .unwrap_or(0.0)
                .partial_cmp(&b.as_f64().unwrap_or(0.0))
                .unwrap_or(std::cmp::Ordering::Equal)
        }),
        FType::Date { .. } => vals.sort_by_key(|v| v.as_str().and_then(crate::index::parse_date_str).unwrap_or(0)),
        _ => {}
    }
}

// ---------------------------------------------------------------------------------------------------------
// explain

/// Evaluations of sub-queries on a segment, kept while the hits of one page are explained.
pub struct Explainer<'c, 'a> {
    ctx: &'c ShardCtx<'a>,
    cache: std::collections::HashMap<(usize, usize), Arc<crate::query::Res>>,
}

fn node(value: f32, description: impl Into<String>, details: Vec<J>) -> J {
    json!({"value": crate::search::score_json(value), "description": description.into(), "details": details})
}

impl<'c, 'a> Explainer<'c, 'a> {
    pub fn new(ctx: &'c ShardCtx<'a>) -> Self {
        Explainer {
            ctx,
            cache: std::collections::HashMap::new(),
        }
    }

    fn eval(&mut self, q: &Q, seg_idx: usize, st: &SegState) -> EsResult<Arc<crate::query::Res>> {
        let key = (q as *const Q as usize, seg_idx);
        if let Some(r) = self.cache.get(&key) {
            return Ok(r.clone());
        }
        crate::memgov::check_room(st.seg.rows as usize * 5, "<explain>")?;
        let r = Arc::new(self.ctx.eval(q, st, true)?);
        self.cache.insert(key, r.clone());
        Ok(r)
    }

    /// Score of `row` under `q`, or `None` when the row does not match.
    fn score(&mut self, q: &Q, seg_idx: usize, st: &SegState, row: u32) -> EsResult<Option<f32>> {
        let r = self.eval(q, seg_idx, st)?;
        if !r.docs.contains(row) {
            return Ok(None);
        }
        Ok(Some(r.scores.as_ref().map_or(0.0, |s| s[row as usize])))
    }

    /// The explanation tree of a matching row; a non-matching one explains as `no matching clause`.
    pub fn explain(&mut self, q: &Q, seg_idx: usize, st: &SegState, row: u32) -> EsResult<J> {
        if let Q::Named { query, .. } | Q::Tolerant { query, .. } = q {
            return self.explain(query, seg_idx, st, row);
        }
        let Some(score) = self.score(q, seg_idx, st, row)? else {
            return Ok(node(
                0.0,
                format!("no match on required clause ({})", describe(q)),
                vec![],
            ));
        };
        Ok(match q {
            Q::MatchAll(_) => node(score, "*:*", vec![]),
            Q::Bool {
                must, filter, should, ..
            } => {
                let mut details = Vec::new();
                for c in must.iter().chain(should) {
                    if self.score(c, seg_idx, st, row)?.is_some() {
                        details.push(self.explain(c, seg_idx, st, row)?);
                    }
                }
                for c in filter {
                    details.push(node(
                        0.0,
                        "match on required clause, product of:",
                        vec![node(0.0, "# clause", vec![]), node(1.0, describe(c), vec![])],
                    ));
                }
                if details.len() == 1 && filter.is_empty() {
                    return Ok(details.remove(0));
                }
                node(score, "sum of:", details)
            }
            Q::DisMax { queries, tie, .. } => {
                let mut details = Vec::new();
                for c in queries {
                    if self.score(c, seg_idx, st, row)?.is_some() {
                        details.push(self.explain(c, seg_idx, st, row)?);
                    }
                }
                let how = if *tie == 0.0 {
                    "max of:".to_string()
                } else {
                    format!("max plus {tie} times others of:")
                };
                node(score, how, details)
            }
            Q::ConstantScore { filter, .. } => node(score, format!("ConstantScore({})", describe(filter)), vec![]),
            Q::Match { .. } if self.ctx.graph_query(q)?.is_some() => match self.ctx.graph_query(q)? {
                Some(g) => return self.explain(&g, seg_idx, st, row),
                None => node(score, describe(q), vec![]),
            },
            Q::Match {
                field, boost, analyzer, ..
            } => match self.ctx.mapping.get(field).filter(|f| f.ty.is_text()) {
                Some(f) => {
                    let an = self.ctx.search_analyzer(f, analyzer.as_deref())?;
                    let graph = self.ctx.query_graph(
                        &an,
                        match q {
                            Q::Match { query, .. } => query,
                            _ => "",
                        },
                    );
                    let simple = graph.iter().all(|alts| alts.len() == 1 && alts[0].len() == 1);
                    if !simple {
                        return Ok(node(score, describe(q), vec![]));
                    }
                    let mut details = Vec::new();
                    for alts in &graph {
                        if let Some(d) = self.term_node(f, &alts[0][0], *boost, st, row)? {
                            details.push(d);
                        }
                    }
                    if details.len() == 1 {
                        details.remove(0)
                    } else {
                        node(score, "sum of:", details)
                    }
                }
                None => node(score, describe(q), vec![]),
            },
            Q::Term { field, value, boost } => match self.ctx.mapping.get(field).filter(|f| f.ty.is_text()) {
                Some(f) => {
                    let term = match value {
                        J::String(s) => s.clone(),
                        other => other.to_string(),
                    };
                    self.term_node(f, &term, *boost, st, row)?
                        .unwrap_or_else(|| node(score, describe(q), vec![]))
                }
                None => node(score, describe(q), vec![]),
            },
            Q::Nested(n) => crate::nested::explain(self.ctx, n, st, row, score)?,
            other => node(score, describe(other), vec![]),
        })
    }

    /// BM25 explanation of one term of a text field, in Lucene's wording.
    fn term_node(&mut self, f: &FieldDef, term: &str, boost: f32, st: &SegState, row: u32) -> EsResult<Option<J>> {
        let tf = st.seg.text_field(f, &self.ctx.index.analyzers)?;
        let Some(p) = tf.term(term) else {
            return Ok(None);
        };
        let Ok(i) = p.docs.binary_search(&row) else {
            return Ok(None);
        };
        let freq = p.freqs[i] as f32;
        let (dc, ttf) = self.ctx.field_stats(f)?;
        let df = self.ctx.doc_freq(f, term)?;
        let idf = crate::text::idf(df, dc);
        let dl = crate::text::byte4_to_int(tf.norms[row as usize]) as f32;
        let avgdl = if dc == 0 { 1.0 } else { (ttf as f64 / dc as f64) as f32 };
        let (k1, b) = (crate::text::K1, crate::text::B);
        let tf_part = freq / (freq + k1 * (1.0 - b + b * dl / avgdl));
        let weight = boost * (k1 + 1.0);
        let value = self.ctx.term_sim(f, term, boost)?.score(freq, tf.norms[row as usize]);
        Ok(Some(node(
            value,
            format!("weight({}:{term} in {row}) [PerFieldSimilarity], result of:", f.path),
            vec![node(
                value,
                format!("score(freq={freq:.1}), computed as boost * idf * tf from:"),
                vec![
                    node(weight, "boost", vec![]),
                    node(
                        idf,
                        "idf, computed as log(1 + (N - n + 0.5) / (n + 0.5)) from:",
                        vec![
                            json!({"value": df, "description": "n, number of documents containing term", "details": []}),
                            json!({"value": dc, "description": "N, total number of documents with field", "details": []}),
                        ],
                    ),
                    node(
                        tf_part,
                        "tf, computed as freq / (freq + k1 * (1 - b + b * dl / avgdl)) from:",
                        vec![
                            node(freq, "freq, occurrences of term within document", vec![]),
                            node(k1, "k1, term saturation parameter", vec![]),
                            node(b, "b, length normalization parameter", vec![]),
                            node(dl, "dl, length of field", vec![]),
                            node(avgdl, "avgdl, average length of field", vec![]),
                        ],
                    ),
                ],
            )],
        )))
    }
}

/// A query in Lucene's `toString` spirit (`field:value`), for explanation descriptions.
pub fn describe(q: &Q) -> String {
    let text = |v: &J| match v {
        J::String(s) => s.clone(),
        other => other.to_string(),
    };
    let bound = |v: &Option<J>| v.as_ref().map_or("*".to_string(), &text);
    match q {
        Q::MatchAll(_) | Q::IndexName { .. } => "*:*".into(),
        Q::Runtime { field, .. } => format!("{}:runtime", field.name),
        Q::RankFeature { field, .. } => format!("FeatureQuery(field=_feature, feature={field})"),
        Q::Sparse(s) => format!("{}:{}", s.field, crate::sparse::TYPE),
        Q::MatchNone => "MatchNoDocsQuery(\"\")".into(),
        Q::Term { field, value, .. } => format!("{field}:{}", text(value)),
        Q::Terms { field, values, .. } => {
            format!("{field}:({})", values.iter().map(&text).collect::<Vec<_>>().join(" "))
        }
        Q::Range {
            field,
            gt,
            gte,
            lt,
            lte,
            ..
        } => format!(
            "{field}:{}{} TO {}{}",
            if gte.is_some() || gt.is_none() { '[' } else { '{' },
            bound(if gte.is_some() { gte } else { gt }),
            bound(if lte.is_some() { lte } else { lt }),
            if lte.is_some() || lt.is_none() { ']' } else { '}' },
        ),
        Q::Exists { field, .. } => format!("FieldExistsQuery [field={field}]"),
        Q::Ids(ids, _) => format!("_id:({})", ids.join(" ")),
        Q::Prefix { field, value, .. } => format!("{field}:{value}*"),
        Q::Bool {
            must,
            filter,
            should,
            must_not,
            ..
        } => {
            let mut parts = Vec::new();
            parts.extend(must.iter().map(|c| format!("+{}", describe(c))));
            parts.extend(filter.iter().map(|c| format!("#{}", describe(c))));
            parts.extend(should.iter().map(describe));
            parts.extend(must_not.iter().map(|c| format!("-{}", describe(c))));
            parts.join(" ")
        }
        Q::ConstantScore { filter, .. } => format!("ConstantScore({})", describe(filter)),
        Q::DisMax { queries, .. } => {
            format!("({})", queries.iter().map(describe).collect::<Vec<_>>().join(" | "))
        }
        Q::Match { field, query, .. } | Q::BoolPrefix { field, query, .. } => format!("{field}:{query}"),
        Q::MatchPhrase { field, query, .. } => format!("{field}:\"{query}\""),
        Q::Synonyms { field, terms, .. } => {
            let terms: Vec<String> = terms.iter().map(|t| format!("{field}:{t}")).collect();
            format!("Synonym({})", terms.join(" "))
        }
        Q::MultiPhrase { field, positions, .. } => {
            let row: Vec<String> = positions
                .iter()
                .map(|(terms, _)| match terms.as_slice() {
                    [t] => t.clone(),
                    _ => format!("({})", terms.join(" ")),
                })
                .collect();
            format!("{field}:\"{}\"", row.join(" "))
        }
        Q::MatchPhrasePrefix { field, query, .. } => format!("{field}:\"{query}*\""),
        Q::MultiTerm { field, name, .. } => format!("{field}:{name}"),
        Q::Fuzzy { field, value, .. } => format!("{field}:{value}~"),
        Q::MultiMatch { fields, query, .. } => {
            // (the text of the query once for every field)
            const MOST: usize = 64 << 10;
            let mut out = String::from("(");
            for (i, (f, _)) in fields.iter().enumerate() {
                if i > 0 {
                    out.push_str(" | ");
                }
                if i > 0 && out.len() + f.len() + query.len() > MOST {
                    out.push_str("...");
                    break;
                }
                out.push_str(&format!("{f}:{query}"));
            }
            out + ")"
        }
        Q::QueryString { .. } => "query_string".into(),
        Q::GeoBox { field, .. } => format!("{field}:geo_bounding_box"),
        Q::GeoShape { field, .. } | Q::GeoCircle { field, .. } => format!("{field}:geo_shape"),
        Q::GeoGrid { field, .. } => format!("{field}:geo_grid"),
        Q::GeoDistance {
            field,
            lat,
            lon,
            meters,
            ..
        } => format!("{field}:{lat},{lon} +/- {meters} meters"),
        Q::Named { query, .. } | Q::Tolerant { query, .. } => describe(query),
        Q::Boosting { positive, negative, .. } => format!(
            "boosting(positive={}, negative={})",
            describe(positive),
            describe(negative)
        ),
        Q::TermsSet { field, terms, .. } => {
            format!(
                "CoveringQuery({field}:({}))",
                terms.iter().map(&text).collect::<Vec<_>>().join(" ")
            )
        }
        Q::FunctionScore(fs) => format!("function score ({})", describe(&fs.query)),
        Q::ScriptScore { query, .. } => format!("ScriptScoreQuery ({})", describe(query)),
        Q::Script { .. } => "ScriptQuery".into(),
        Q::DistanceFeature { field, .. } => format!("DistanceFeatureQuery(field={field})"),
        Q::Pinned { ids, organic } => format!(
            "pinned(ids=[{}], organic={})",
            ids.iter().map(|i| i.0.as_str()).collect::<Vec<_>>().join(", "),
            describe(organic)
        ),
        Q::MoreLikeThis(_) => "more_like_this".into(),
        Q::Positional(p, _) => format!("{}:positional", p.field),
        Q::Knn(knn) => format!("KnnVectorQuery:{}", knn.field),
        Q::KnnDocs(_) => "within top k documents".into(),
        Q::Nested(n) => format!("ToParentBlockJoinQuery ({})", describe(&n.query)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::Mapping;

    #[test]
    fn a_long_written_as_a_string_keeps_all_its_digits() {
        let mapping = Mapping::from_json(&json!({"properties": {"n": {"type": "long"}}})).unwrap();
        let src = json!({"n": ["9110818468285196899", "-2461439046089301801", " 12 ", "7.9"]});
        let reqs = [FieldReq {
            pattern: "n".into(),
            format: None,
        }];
        let mut out = Map::new();
        source_fields(&mapping, &src, &reqs, false, &mut out, &mut Map::new()).unwrap();
        assert_eq!(
            J::Object(out),
            json!({"n": [9_110_818_468_285_196_899i64, -2_461_439_046_089_301_801i64, 12, 7]})
        );
    }

    #[test]
    fn fields_are_read_from_source_by_mapped_type() {
        let mapping = Mapping::from_json(&json!({"properties": {
            "k": {"type": "keyword", "ignore_above": 4},
            "t": {"type": "text", "fields": {"raw": {"type": "keyword"}}},
            "n": {"type": "long"},
            "f": {"type": "float"},
            "d": {"type": "date"},
            "b": {"type": "boolean"},
            "p": {"type": "geo_point"},
            "o": {"properties": {"x": {"type": "integer"}}}
        }}))
        .unwrap();
        let src = json!({
            "k": ["b", "a", "toolong", "a"], "t": "Hello", "n": ["7", 3.9, 5], "f": 0.1,
            "d": ["2026-01-02", 86400000], "b": "true", "p": {"lat": 1.5, "lon": 2},
            "o": [{"x": 2}, {"x": "1"}], "extra": 1
        });
        let all = [FieldReq {
            pattern: "*".into(),
            format: None,
        }];
        let mut out = Map::new();
        source_fields(&mapping, &src, &all, false, &mut out, &mut Map::new()).unwrap();
        assert_eq!(
            J::Object(out),
            json!({
                "k": ["b", "a", "a"], "t": ["Hello"], "t.raw": ["Hello"], "n": [7, 3, 5], "f": [0.1],
                "d": ["2026-01-02T00:00:00.000Z", "1970-01-02T00:00:00.000Z"], "b": [true],
                "p": [{"type": "Point", "coordinates": [2.0, 1.5]}], "o.x": [2, 1]
            })
        );
        // doc values order, a requested date format, and text refused by name but skipped by pattern
        let reqs = [
            FieldReq {
                pattern: "k".into(),
                format: None,
            },
            FieldReq {
                pattern: "n".into(),
                format: None,
            },
            FieldReq {
                pattern: "d".into(),
                format: Some("epoch_millis".into()),
            },
            FieldReq {
                pattern: "t*".into(),
                format: None,
            },
        ];
        let mut out = Map::new();
        source_fields(&mapping, &src, &reqs, true, &mut out, &mut Map::new()).unwrap();
        assert_eq!(
            J::Object(out),
            json!({"k": ["a", "b"], "n": [3, 5, 7], "d": ["86400000", "1767312000000"], "t.raw": ["Hello"]})
        );
        let text = [FieldReq {
            pattern: "t".into(),
            format: None,
        }];
        assert!(source_fields(&mapping, &src, &text, true, &mut Map::new(), &mut Map::new()).is_err());
    }

    #[test]
    fn source_paths_cross_arrays_and_dotted_keys() {
        let src = json!({"a": [{"b": {"c": 1}}, {"b.c": [2, null, 3]}], "a.b.c": 4});
        let mut out = Vec::new();
        source_values(&src, "a.b.c", &mut out);
        let mut got: Vec<i64> = out.iter().filter_map(|v| v.as_i64()).collect();
        got.sort();
        assert_eq!(got, vec![1, 2, 3, 4]);
    }
}
