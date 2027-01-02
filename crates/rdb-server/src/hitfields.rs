//! What a search hit carries besides `_source`: `fields`, `docvalue_fields`, `script_fields`, `_explanation`.
//! Also the view of a segment row that scripts read (`doc['field'].value`).
use crate::error::{EsError, EsResult};
use crate::index::{Dv, MultiCol, SegState};
use crate::mapping::{FType, FieldDef, Mapping};
use crate::present::Reader;
use crate::query::{ShardCtx, Q};
use crate::script::{DocView, Val};
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};

/// Columns of one segment bound to the fields a script reads: resolved once per segment, read per row.
pub struct SegBinding {
    /// the script, for the types the fields have here
    pub prog: crate::script::Program,
    cols: Vec<(String, Col)>,
}

enum Col {
    Unmapped,
    /// text has no doc values
    Text,
    Num(Arc<Dv>, Option<Arc<MultiCol>>),
    Date(Arc<Dv>, Option<Arc<MultiCol>>),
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
    pub fn new(prog: &crate::script::Program, ctx: &ShardCtx<'_>, st: &SegState) -> EsResult<SegBinding> {
        let (prog, fields) = (prog.over(ctx.mapping).into_owned(), prog.fields());
        let mut cols = Vec::with_capacity(fields.len());
        for name in &fields {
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
                    crate::fielddata::check_doc_values(ctx.mapping, f)?;
                    let dv = st.seg.dv(f.col)?;
                    let mv = st.seg.multi.get(&f.col).cloned();
                    match &f.ty {
                        FType::Keyword { .. } => Col::Str(dv, mv),
                        FType::Ip => Col::Ip(dv, mv),
                        FType::Range(_) => Col::Range(dv, f.path.clone()),
                        FType::Version => {
                            return Err(EsError::illegal(
                                "not supported by this server: [version] fields in scripts",
                            ))
                        }
                        FType::Boolean => Col::Bool(dv, mv),
                        FType::Date { .. } => Col::Date(dv, mv),
                        _ => Col::Num(dv, mv),
                    }
                }
            };
            cols.push((name.clone(), col));
        }
        Ok(SegBinding { prog, cols })
    }

    pub fn row(&self, row: u32, score: f32) -> RowDoc<'_> {
        RowDoc { b: self, row, score }
    }

    /// The column of a field as a compiled script reads it (see [`crate::script::Program::fast`]).
    pub fn fast_col(&self, field: &str) -> Option<crate::script::FastCol> {
        match self.cols.iter().find(|(n, _)| n == field)?.1 {
            Col::Num(ref dv, _) => Some(crate::script::FastCol::Num(dv.clone())),
            Col::Date(ref dv, _) => Some(crate::script::FastCol::Date(dv.clone())),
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
            Col::Num(dv, _) | Col::Date(dv, _) => match &**dv {
                crate::index::Dv::I { .. } => dv.i64(r).map_or(Val::Null, Val::long),
                _ => dv.f64(r).map_or(Val::Null, Val::Num),
            },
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
            Col::Num(dv, mv) | Col::Date(dv, mv) | Col::Bool(dv, mv) | Col::Str(dv, mv) | Col::Ip(dv, mv) => {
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
    /// also what the source has at such paths without a field for it (`include_unmapped`)
    pub unmapped: bool,
}

/// The `format` of such an entry.
pub fn format_of(v: Option<&J>) -> EsResult<Option<String>> {
    match v {
        None | Some(J::Null) => Ok(None),
        Some(J::String(f)) => Ok(Some(f.clone())),
        Some(v) => {
            let token = crate::vectors::token_name(v);
            let why = format!("[{{pos}}] [fetch_field_and_format] format doesn't support values of type: {token}");
            Err(EsError::x_content(why).at_value("format"))
        }
    }
}

/// `["a", {"field": "b*", "format": "epoch_millis"}]`
pub fn parse_field_list(name: &str, v: &J) -> EsResult<Vec<FieldReq>> {
    let one = |x: &J| -> EsResult<FieldReq> {
        match x {
            J::String(s) => Ok(FieldReq {
                pattern: s.clone(),
                format: None,
                unmapped: false,
            }),
            J::Object(o) => {
                if let Some(k) = o
                    .keys()
                    .find(|k| !matches!(k.as_str(), "field" | "format" | "include_unmapped"))
                {
                    return Err(EsError::x_content(format!("[{name}] unknown field [{k}]")).at_key(k));
                }
                let format = format_of(o.get("format"))?;
                Ok(FieldReq {
                    pattern: o
                        .get("field")
                        .and_then(|f| f.as_str())
                        .ok_or_else(|| EsError::parsing(format!("[{name}] requires [field]")))?
                        .to_string(),
                    format,
                    unmapped: crate::snapshot::body_bool(x, "include_unmapped", false)?,
                })
            }
            _ => Err(EsError::parsing(format!("[{name}] malformed"))),
        }
    };
    match v {
        J::Array(a) => {
            let mut out: Vec<FieldReq> = Vec::with_capacity(a.len());
            // (the last format of each name: one that repeats it changes nothing. A pattern may name any of them)
            let mut last: std::collections::HashMap<String, (Option<String>, bool)> = Default::default();
            for x in a {
                let r = one(x)?;
                let how = (r.format.clone(), r.unmapped);
                if last.get(&r.pattern) == Some(&how) {
                    continue;
                }
                if r.pattern.contains('*') {
                    last.clear();
                }
                last.insert(r.pattern.clone(), how);
                out.push(r);
            }
            Ok(out)
        }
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
            for i in crate::util::dots(path, o) {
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
            for i in crate::util::dots(path, o) {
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
    if (f.ty.is_float() || f.ty.is_integer()) && !f.strict && !matches!(f.ty, FType::Date { .. } | FType::Boolean) {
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

/// The values of `v`, which is at `at`, whose paths fit the pattern and are those of no field, nor in a nested object.
fn unmapped(mapping: &Mapping, v: &J, pattern: &str, at: &mut String, out: &mut Map<String, J>) {
    crate::util::in_time();
    match v {
        J::Object(o) => {
            for (k, v) in o {
                let up = at.len();
                if up > 0 {
                    at.push('.');
                }
                at.push_str(k);
                let known =
                    mapping.get(at).is_some() || mapping.is_binary(at) || mapping.nested.contains_key(at.as_str());
                if !known {
                    unmapped(mapping, v, pattern, at, out);
                }
                at.truncate(up);
            }
        }
        J::Array(a) => a.iter().for_each(|v| unmapped(mapping, v, pattern, at, out)),
        J::Null => {}
        v => {
            if crate::util::named(pattern, at) {
                if let J::Array(all) = out.entry(at.clone()).or_insert_with(|| J::Array(Vec::new())) {
                    all.push(v.clone());
                }
            }
        }
    }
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
    let analyzers = crate::analysis::Registry::default();
    let reader = Reader {
        mapping,
        analyzers: &analyzers,
        index: "i",
        whole: None,
    };
    source_fields_at(&reader, src, reqs, doc_values, None, out, ignored)
}

/// [`source_fields`] for a hit at a level: `scope` — the nested path of a hit that is a nested object, whose
/// `src` is the object put back at its path. Doc values exist at the level a field is stored at only; the
/// `fields` of nested fields are grouped by nested object (see `nested::group_fields`).
pub fn source_fields_at(
    reader: &Reader<'_>,
    src: &J,
    reqs: &[FieldReq],
    doc_values: bool,
    scope: Option<&str>,
    out: &mut Map<String, J>,
    ignored: &mut Map<String, J>,
) -> EsResult<()> {
    let mapping = reader.mapping;
    let has_nested = !mapping.nested.is_empty();
    // (a `binary` field has no definition among the others)
    let binaries = match has_nested && !doc_values {
        true => crate::present::nested_binaries(mapping, reqs),
        false => Vec::new(),
    };
    let mut grouped: Vec<(&FieldDef, Option<&str>)> = Vec::new();
    for r in reqs {
        crate::util::in_time();
        for f in binaries.iter().filter(|f| crate::util::named(&r.pattern, &f.path)) {
            grouped.push((f, None));
        }
        for f in mapping.matching(&r.pattern) {
            // internal subfields of search_as_you_type are not fields of the document
            // (nor has a nested object what a script makes of the document)
            if f.shingle != 0 || scope.is_some() && crate::fieldscript::of(f).is_some() {
                continue;
            }
            // (see `present::kept`)
            if scope.is_none() && f.alias_of.is_none() && crate::present::flattened_root(mapping, f).is_some() {
                if doc_values {
                    crate::present::check(reader, f, r.format.as_deref(), true, r.pattern.contains('*'))?;
                } else if f.nested.is_some() {
                    grouped.push((f, None));
                }
                continue;
            }
            if has_nested {
                if doc_values && !f.ty.is_text() && !f.in_scope(scope) {
                    continue;
                }
                if !doc_values && f.nested.is_some() {
                    crate::present::check(reader, f, r.format.as_deref(), false, false)?;
                    grouped.push((f, r.format.as_deref()));
                    continue;
                }
            }
            if let Some(parent) = crate::join::link_of(mapping, f, src).filter(|_| doc_values) {
                out.insert(f.path.clone(), json!([parent]));
                continue;
            }
            let by_pattern = r.pattern.contains('*');
            if !crate::present::check(reader, f, r.format.as_deref(), doc_values, by_pattern)? {
                continue;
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
            if doc_values && crate::semantic::is_semantic(f) {
                return Err(crate::search::rank_feature_no_values(crate::semantic::TYPE));
            }
            if doc_values && f.path == crate::doccount::FIELD {
                return Err(crate::doccount::no_values());
            }
            if crate::aggmetric::is(f) {
                if doc_values {
                    return Err(crate::aggmetric::no_doc_values());
                }
                let all = crate::aggmetric::shown(f, src);
                if !all.is_empty() {
                    out.insert(f.path.clone(), J::Array(all));
                }
                continue;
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
            let vals = crate::present::values(reader, f, src, r.format.as_deref(), doc_values);
            if !vals.is_empty() {
                out.insert(f.path.clone(), J::Array(vals));
            }
        }
        if scope.is_none() {
            crate::present::kept(mapping, src, &r.pattern, r.format.is_some(), doc_values, out)?;
            if r.unmapped && !doc_values {
                unmapped(mapping, src, &r.pattern, &mut String::new(), out);
            }
        }
    }
    if !grouped.is_empty() {
        let present = |f: &FieldDef, raw: Vec<&J>, format: Option<&str>| -> Vec<J> {
            match crate::present::flattened_root(mapping, f) {
                Some(root) => crate::present::flattened_values(root, f, raw),
                None => crate::present::of_raw(reader, f, raw, format, false),
            }
        };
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
    /// Reads `docvalue_fields` and `fields` of a hit ([`source_fields_at`]). `whole`: its source as it was written, which doc
    /// values are read from, where that is not `src`.
    #[allow(clippy::too_many_arguments)]
    pub fn read(
        &mut self,
        reader: &Reader<'_>,
        src: &J,
        whole: Option<&J>,
        doc_values: &[FieldReq],
        fields: &[FieldReq],
        scope: Option<&str>,
    ) -> EsResult<()> {
        let HitFields {
            direct,
            fetched,
            ignored,
        } = self;
        source_fields_at(reader, whole.unwrap_or(src), doc_values, true, scope, direct, ignored)?;
        let reader = Reader {
            mapping: reader.mapping,
            analyzers: reader.analyzers,
            index: reader.index,
            whole,
        };
        source_fields_at(&reader, src, fields, false, scope, fetched, ignored)
    }

    /// The value of the collapsed field or of a script, unless the name is taken.
    /// The values a script gives; `quiet`: none where it fails.
    pub fn scripted<S>(
        &mut self,
        name: &str,
        script: &S,
        quiet: bool,
        run: impl FnOnce(&S) -> EsResult<Vec<J>>,
    ) -> EsResult<()> {
        match run(script) {
            Ok(l) if l.is_empty() => {}
            Ok(l) => self.direct(name, J::Array(l)),
            Err(e) if quiet && e.status != 429 => {}
            Err(e) => return Err(e),
        }
        Ok(())
    }

    /// `stored_fields`: the values of the fields that a mapping has with `store: true`; `whole`: the source as it was written.
    pub fn read_stored(&mut self, reader: &Reader<'_>, whole: &J, names: &[String]) {
        for f in names
            .iter()
            .flat_map(|n| reader.mapping.matching(n))
            .filter(|f| f.is_stored())
        {
            crate::util::in_time();
            if self.direct.contains_key(&f.path) {
                continue;
            }
            let vals = crate::present::stored(reader, f, whole);
            if !vals.is_empty() {
                self.direct(&f.path, J::Array(vals));
            }
        }
    }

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
                .any(|r| r.pattern == **name || crate::util::stars(&r.pattern, name))
            {
                continue;
            }
            let field = mapping.get(name);
            // (a shape the index did not take is named only)
            if field.is_some_and(|f| matches!(f.ty, FType::GeoShape)) {
                continue;
            }
            let mut found = Vec::new();
            source_values(src, field.map_or(&**name, source_path), &mut found);
            // (the other values of the field are among its `fields`)
            found.retain(|v| {
                field.is_none_or(|f| {
                    crate::present::passed_over(f, v) || crate::present::value(f, v, None, false).is_none()
                })
            });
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
pub(crate) fn source_holders<'a>(v: &'a J, path: &str, out: &mut Vec<&'a J>) {
    source_holders_or(v, path, &J::Null, out);
}

/// [`source_holders`] with `null` in the place of a null.
pub(crate) fn source_holders_or<'a>(v: &'a J, path: &str, null: &'a J, out: &mut Vec<&'a J>) {
    match v {
        J::Array(a) => a.iter().for_each(|x| source_holders_or(x, path, null, out)),
        J::Object(o) => {
            if let Some(x) = o.get(path) {
                let x = if x.is_null() { null } else { x };
                if !x.is_null() {
                    out.push(x);
                }
            }
            for i in crate::util::dots(path, o) {
                if let Some(x) = o.get(&path[..i]) {
                    source_holders_or(x, &path[i + 1..], null, out);
                }
            }
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------------------------------------
// explain

/// What a segment gave for the parts of a query (by their places), kept while its hits are explained: each part is
/// evaluated over the segment once, not for each hit.
#[derive(Default)]
pub struct Evaluated {
    parts: std::collections::HashMap<usize, Arc<crate::query::Res>>,
    /// what a `match` with synonyms stands for (kept, for its parts have places, too)
    graphs: std::collections::HashMap<usize, Option<Arc<Q>>>,
    /// what the parts are described by
    texts: std::collections::HashMap<usize, String>,
    /// the same of the nested objects of the segment, by the nested query
    pub nested: std::collections::HashMap<usize, Evaluated>,
}

impl Evaluated {
    pub fn eval(&mut self, ctx: &ShardCtx<'_>, q: &Q, st: &SegState) -> EsResult<Arc<crate::query::Res>> {
        let key = q as *const Q as usize;
        if let Some(r) = self.parts.get(&key) {
            return Ok(r.clone());
        }
        crate::util::in_time();
        crate::memgov::check_room(st.seg.rows as usize * 5, "<explain>")?;
        let r = Arc::new(ctx.eval(q, st, true)?);
        self.parts.insert(key, r.clone());
        Ok(r)
    }
}

/// Explains the hits of one segment.
pub struct Explainer<'c, 'a> {
    ctx: &'c ShardCtx<'a>,
    done: &'c mut Evaluated,
}

fn node(value: f32, description: impl Into<String>, details: Vec<J>) -> J {
    json!({"value": crate::search::score_json(value), "description": description.into(), "details": details})
}

impl<'c, 'a> Explainer<'c, 'a> {
    pub fn new(ctx: &'c ShardCtx<'a>, done: &'c mut Evaluated) -> Self {
        Explainer { ctx, done }
    }

    fn graph(&mut self, q: &Q) -> EsResult<Option<Arc<Q>>> {
        let key = q as *const Q as usize;
        if let Some(g) = self.done.graphs.get(&key) {
            return Ok(g.clone());
        }
        let g = self.ctx.graph_query(q)?.map(Arc::new);
        self.done.graphs.insert(key, g.clone());
        Ok(g)
    }

    /// Score of `row` under `q`, or `None` when the row does not match.
    fn score(&mut self, q: &Q, st: &SegState, row: u32) -> EsResult<Option<f32>> {
        let r = self.done.eval(self.ctx, q, st)?;
        if !r.docs.contains(row) {
            return Ok(None);
        }
        Ok(Some(r.scores.as_ref().map_or(0.0, |s| s[row as usize])))
    }

    /// [`describe`], made once for a segment: every hit has it. Of a long one (the values of a `terms`) the start.
    fn text(&mut self, q: &Q) -> String {
        const MOST: usize = 64 << 10;
        let key = q as *const Q as usize;
        let text = self.done.texts.entry(key).or_insert_with(|| {
            let mut text = describe(q);
            if text.len() > MOST {
                text.truncate(text.floor_char_boundary(MOST));
                text.push_str("...");
                text.shrink_to_fit();
            }
            text
        });
        crate::util::paced(1 + text.len() / 64);
        crate::memgov::made(text.len(), "<explain>");
        text.clone()
    }

    /// The explanation tree of a matching row; a non-matching one explains as `no matching clause`.
    pub fn explain(&mut self, q: &Q, st: &SegState, row: u32) -> EsResult<J> {
        if let Q::Named { query, .. } | Q::Tolerant { query, .. } = q {
            return self.explain(query, st, row);
        }
        let Some(score) = self.score(q, st, row)? else {
            return Ok(node(
                0.0,
                format!("no match on required clause ({})", self.text(q)),
                vec![],
            ));
        };
        Ok(match q {
            Q::MatchAll(_) => node(score, "*:*", vec![]),
            Q::Bool {
                must,
                filter,
                should,
                boost,
                ..
            } => {
                let mut details = Vec::new();
                for c in must.iter().chain(should) {
                    if self.score(c, st, row)?.is_some() {
                        details.push(self.explain(c, st, row)?);
                    }
                }
                for c in filter {
                    details.push(node(
                        0.0,
                        "match on required clause, product of:",
                        vec![node(0.0, "# clause", vec![]), node(1.0, self.text(c), vec![])],
                    ));
                }
                if details.len() == 1 && filter.is_empty() && *boost == 1.0 {
                    return Ok(details.remove(0));
                }
                node(score, "sum of:", details)
            }
            Q::DisMax { queries, tie, .. } => {
                let mut details = Vec::new();
                for c in queries {
                    if self.score(c, st, row)?.is_some() {
                        details.push(self.explain(c, st, row)?);
                    }
                }
                let how = if *tie == 0.0 {
                    "max of:".to_string()
                } else {
                    format!("max plus {tie} times others of:")
                };
                node(score, how, details)
            }
            Q::ConstantScore { filter, .. } => node(score, format!("ConstantScore({})", self.text(filter)), vec![]),
            Q::Match { .. } | Q::Semantic(_) | Q::Knn(_) if self.graph(q)?.is_some() => match self.graph(q)? {
                Some(g) => return self.explain(&g, st, row),
                None => node(score, self.text(q), vec![]),
            },
            Q::Match { fuzz, .. } if !matches!(fuzz, crate::query::Fuzz::None | crate::query::Fuzz::Fixed(0)) => {
                node(score, self.text(q), vec![])
            }
            Q::Match {
                field, boost, analyzer, ..
            } => match self.ctx.mapping.get(field).filter(|f| f.ty.is_text()) {
                Some(f) => {
                    let an = self.ctx.search_analyzer(f, analyzer.as_deref())?;
                    let graph = self.ctx.query_graph(
                        f.shingle,
                        &an,
                        match q {
                            Q::Match { query, .. } => query,
                            _ => "",
                        },
                    );
                    let simple = graph.iter().all(|alts| alts.len() == 1 && alts[0].len() == 1);
                    if !simple {
                        return Ok(node(score, self.text(q), vec![]));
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
                None => node(score, self.text(q), vec![]),
            },
            Q::Term { field, value, boost } => match self.ctx.mapping.get(field).filter(|f| f.ty.is_text()) {
                Some(f) => {
                    let term = match value {
                        J::String(s) => s.clone(),
                        other => other.to_string(),
                    };
                    self.term_node(f, &term, *boost, st, row)?
                        .unwrap_or_else(|| node(score, self.text(q), vec![]))
                }
                None => node(score, self.text(q), vec![]),
            },
            Q::Nested(n) => crate::nested::explain(self.ctx, self.done, n, st, row, score)?,
            other => node(score, self.text(other), vec![]),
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
        let rule = crate::text::Rule::of(f);
        let freq = if rule.freqs { p.freqs[i] as f32 } else { 1.0 };
        let named = format!("weight({}:{term} in {row}) [PerFieldSimilarity], result of:", f.path);
        if rule.constant {
            return Ok(Some(node(boost, format!("ConstantScore({}:{term})", f.path), vec![])));
        }
        if rule.flat {
            let boosted = vec![node(boost, "boost, query boost", vec![])];
            let of = node(boost, "score(BooleanWeight), computed from:", boosted);
            return Ok(Some(node(boost, named, vec![of])));
        }
        let (dc, ttf) = self.ctx.field_stats(f)?;
        let df = self.ctx.doc_freq(f, term)?;
        let idf = crate::text::idf(df, dc);
        tf.reads(crate::usage::NORMS);
        let dl = match rule.norms {
            true => crate::text::byte4_to_int(tf.norms[row as usize]) as f32,
            false => 1.0,
        };
        let avgdl = if dc == 0 { 1.0 } else { (ttf as f64 / dc as f64) as f32 };
        let (k1, b) = (crate::text::K1, crate::text::B);
        let tf_part = freq / (freq + k1 * (1.0 - b + b * dl / avgdl));
        let weight = boost * (k1 + 1.0);
        let value = self.ctx.term_sim(f, term, boost)?.score(freq, tf.norms[row as usize]);
        Ok(Some(node(
            value,
            named,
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

/// Takes the numbers out of the explanations of a search that count documents the filter of an alias hides: how many
/// have a term or the field, and how long they are on average.
pub(crate) fn hide_counts(v: &mut J) {
    match v {
        J::Array(a) => a.iter_mut().for_each(hide_counts),
        J::Object(o) => {
            for (k, v) in o.iter_mut() {
                match k.as_str() {
                    // (whatever a document has in it is no explanation)
                    "_source" | "fields" => {}
                    "details" => {
                        if let J::Array(a) = v {
                            let counts = |d: &J| {
                                let what = d["description"].as_str().unwrap_or("");
                                ["n, number of", "N, total number of", "avgdl, "]
                                    .iter()
                                    .any(|p| what.starts_with(p))
                            };
                            a.retain(|d| !counts(d));
                            a.iter_mut().for_each(hide_counts);
                        }
                    }
                    _ => hide_counts(v),
                }
            }
        }
        _ => {}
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
        Q::Script { .. } | Q::Eql(_) => "ScriptQuery".into(),
        Q::DistanceFeature { field, .. } => format!("DistanceFeatureQuery(field={field})"),
        Q::Pinned { ids, organic, .. } => format!(
            "pinned(ids=[{}], organic={})",
            ids.iter().map(|i| i.0.as_str()).collect::<Vec<_>>().join(", "),
            describe(organic)
        ),
        Q::MoreLikeThis(_) => "more_like_this".into(),
        Q::Positional(p, _) => format!("{}:positional", p.field),
        Q::Knn(knn) => format!("KnnVectorQuery:{}", knn.field),
        Q::Listed(l) => format!("{}:(...)", l.field.as_deref().unwrap_or("_id")),
        Q::Semantic(_) => "semantic".into(),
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
            unmapped: false,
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
            unmapped: false,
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
                unmapped: false,
            },
            FieldReq {
                pattern: "n".into(),
                format: None,
                unmapped: false,
            },
            FieldReq {
                pattern: "d".into(),
                format: Some("epoch_millis".into()),
                unmapped: false,
            },
            FieldReq {
                pattern: "t*".into(),
                format: None,
                unmapped: false,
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
            unmapped: false,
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
