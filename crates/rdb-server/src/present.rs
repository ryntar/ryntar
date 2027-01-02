//! The values of a field as `fields` and `docvalue_fields` print them: read from `_source`, presented by the type
//! of the field.

use crate::error::{EsError, EsResult};
use crate::mapping::{FType, FieldDef, Given, Mapping};
use serde_json::{json, Map, Value as J};

/// What the values of a document are read with.
pub struct Reader<'a> {
    pub mapping: &'a Mapping,
    pub analyzers: &'a crate::analysis::Registry,
    /// the name of the index, for errors
    pub index: &'a str,
    /// the document as it was written, where the mapping lets less of it be seen
    pub whole: Option<&'a J>,
}

fn number(v: &J) -> Option<f64> {
    match v {
        J::Number(n) => n.as_f64(),
        J::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn f64_json(x: f64) -> J {
    serde_json::Number::from_f64(x).map(J::Number).unwrap_or(J::Null)
}

/// A field whose values are texts: those have no doc values.
fn is_text(f: &FieldDef) -> bool {
    f.ty.is_text() && f.constant.is_none()
}

/// The places in `_source` the values of a field come from: its own and those of the fields copied into it.
pub fn paths<'a>(mapping: &'a Mapping, f: &'a FieldDef) -> Vec<&'a str> {
    let own = match f.source_path.as_str() {
        "" => f.path.as_str(),
        parent => parent,
    };
    let from = match mapping.get(own) {
        Some(parent) if f.copy_from.is_empty() => &parent.copy_from,
        _ => &f.copy_from,
    };
    if from.is_empty() {
        return vec![own];
    }
    // (in the order of the `HashSet` Elasticsearch keeps them in)
    let mut all = crate::jmap::JavaMap::default();
    all.put(own);
    from.iter().for_each(|p| all.put(p));
    let by_name: std::collections::HashMap<&str, &str> = from.iter().map(|x| (x.as_str(), x.as_str())).collect();
    let find = |p: String| match p == own {
        true => Some(own),
        false => by_name.get(p.as_str()).copied(),
    };
    all.keys().filter_map(find).collect()
}

/// Refuses a format the type of the field does not print by.
fn check_format(f: &FieldDef, format: &str, doc_values: bool) -> EsResult<()> {
    let (path, typ) = (&f.path, f.type_name());
    let because = |e: String, why: &str| {
        let mut e = EsError::illegal(e);
        let cause = json!({"type": "illegal_argument_exception", "reason": why});
        e.extra.push(("caused_by".into(), cause));
        e
    };
    let fetching = |why: String| because(format!("error fetching [{path}]: {why}"), &why);
    match &f.ty {
        FType::Date { .. } => crate::datemath::check_format(format).map_err(|e| {
            let why = e.find("Unknown pattern").map_or(e.as_str(), |i| &e[i..]).to_string();
            match doc_values {
                true => because(e, &why),
                false => because(format!("error fetching [{path}]: {e}"), &why),
            }
        }),
        FType::GeoPoint | FType::GeoShape if !doc_values => match format {
            "geojson" | "wkt" | "wkb" => Ok(()),
            _ => Err(fetching(format!("Unrecognized geometry format [{format}]."))),
        },
        // (these know their formats themselves)
        FType::Range(_) | FType::DenseVector(_) => Ok(()),
        t if t.is_numeric() && !matches!(t, FType::Boolean) && (doc_values || f.token_count.is_some()) => {
            crate::decfmt::DecFmt::parse(format)
                .map(|_| ())
                .map_err(EsError::illegal)
        }
        _ if doc_values => Err(EsError::illegal(format!(
            "Field [{path}] of type [{typ}] does not support custom formats"
        ))),
        FType::Text { .. } | FType::SearchAsYouType { .. } | FType::Version => {
            Err(fetching(format!("Field [{path}] doesn't support formats.")))
        }
        _ => Err(fetching(format!(
            "Field [{path}] of type [{typ}] doesn't support formats."
        ))),
    }
}

/// Whether a request may read the field: `false` for one a pattern leaves out.
pub fn check(r: &Reader<'_>, f: &FieldDef, format: Option<&str>, doc_values: bool, by_pattern: bool) -> EsResult<bool> {
    if doc_values && is_text(f) && by_pattern {
        return Ok(false);
    }
    if let Some(format) = format {
        check_format(f, format, doc_values)?;
    }
    if !doc_values {
        return Ok(true);
    }
    if is_text(f) {
        return Err(EsError::illegal(if f.type_name() == "match_only_text" {
            "match_only_text fields do not support sorting and aggregations".to_string()
        } else {
            format!(
                "Fielddata is disabled on [{0}] in [{1}]. Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on [{0}] in order to load field data by uninverting the inverted index. Note that this can use significant memory.",
                f.path, r.index
            )
        }));
    }
    match f.ty {
        FType::GeoShape if by_pattern => return Ok(false),
        FType::GeoShape => {
            crate::fielddata::check_doc_values(r.mapping, f)?;
            return Err(EsError::new(
                500,
                "unsupported_operation_exception",
                "scripts and term aggs are not supported by geo_shape or shape doc values",
            ));
        }
        _ if by_pattern && crate::ip::disabled(f, "doc_values") => return Ok(false),
        _ => crate::fielddata::check_doc_values(r.mapping, f)?,
    }
    Ok(true)
}

/// The values of a field in a document (`src`), as they are printed; see [`check`].
pub fn values(r: &Reader<'_>, f: &FieldDef, src: &J, format: Option<&str>, doc_values: bool) -> Vec<J> {
    if let Some(constant) = &f.constant {
        return vec![json!(constant)];
    }
    if let Some(def) = crate::fieldscript::of(f) {
        return crate::fieldscript::shown(r, f, def, src, format, doc_values);
    }
    of_raw(r, f, raw_values(r, f, src, doc_values), format, doc_values)
}

/// `stored_fields` of a field: the values in the form the index of Elasticsearch stores them in.
#[cold]
#[inline(never)]
pub(crate) fn stored(r: &Reader<'_>, f: &FieldDef, src: &J) -> Vec<J> {
    if crate::fieldscript::of(f).is_none() {
        let coerce = !f.strict;
        match &f.ty {
            FType::GeoPoint => {
                let of = crate::util_fmt::java_double_string;
                let points = raw_values(r, f, src, true).into_iter().flat_map(|v| points_of(f, v));
                return points
                    .map(|(lat, lon)| J::String(format!("{}, {}", of(lat), of(lon))))
                    .collect();
            }
            FType::GeoShape => return values(r, f, src, Some("wkb"), false),
            FType::Range(kind) => {
                let raw = raw_values(r, f, src, true).into_iter();
                return raw
                    .filter_map(|v| crate::ranges::stored(kind, coerce, v))
                    .map(J::String)
                    .collect();
            }
            // (as it was given: the doc values have the half of it)
            FType::HalfFloat => {
                let raw = raw_values(r, f, src, true).into_iter();
                let single = |v: &J| value(f, v, None, false).and_then(|_| number(v)).map(|x| x as f32);
                return raw
                    .filter_map(|v| Some(f64_json(crate::util_fmt::float_digits(single(v)?))))
                    .collect();
            }
            _ if f.type_name() == "unsigned_long" => {
                let all = values(r, f, src, None, false).into_iter();
                return all.map(|v| J::String(crate::mapping::json_word(&v))).collect();
            }
            _ => {}
        }
    }
    values(r, f, src, None, false)
}

/// What `_source` has at the paths of a field. `indexed`: as the index has it (`fields` do not show the point a null
/// stands for).
fn raw_values<'v>(r: &Reader<'_>, f: &'v FieldDef, src: &'v J, indexed: bool) -> Vec<&'v J> {
    let whole = matches!(f.ty, FType::GeoPoint | FType::GeoShape);
    let mut raw = Vec::new();
    for path in paths(r.mapping, f) {
        match &f.null_value {
            // (a point or a shape is one value even when it is written as an array or an object)
            Some(null) if whole && indexed => crate::hitfields::source_holders_or(src, path, null, &mut raw),
            _ if whole => crate::hitfields::source_holders(src, path, &mut raw),
            Some(null) => crate::hitfields::source_values_or(src, path, null, &mut raw),
            None => crate::hitfields::source_values(src, path, &mut raw),
        }
    }
    raw
}

/// How many tokens a value of a `token_count` field has.
pub fn tokens_of(f: &FieldDef, analyzer: &crate::analysis::Analyzer, v: &J) -> Option<i64> {
    let holes = !crate::ip::disabled(f, "enable_position_increments");
    match v {
        v if f.null_value.as_ref().is_some_and(|n| std::ptr::eq(n, v)) => v.as_i64(),
        J::Null | J::Object(_) | J::Array(_) => None,
        v => {
            let t = crate::mapping::json_word(v);
            Some(analyzer.positions(&t, &analyzer.analyze(&t), holes) as i64)
        }
    }
}

/// [`values`] of what `_source` has.
pub fn of_raw<'v>(
    r: &Reader<'_>,
    f: &'v FieldDef,
    mut raw: Vec<&'v J>,
    format: Option<&str>,
    doc_values: bool,
) -> Vec<J> {
    if f.token_count.is_none() {
        crate::hitfields::empty_strings_as_null(f, &mut raw);
    }
    // (what was passed over when the document came)
    if f.ignore_malformed {
        raw.retain(|v| !passed_over(f, v));
    }
    if let FType::Date { format: mapped } = &f.ty {
        // (an instant has its place among the others; its text in any format has not)
        let mut at: Vec<i64> = raw
            .into_iter()
            .filter_map(|v| crate::index::parse_date_as(v, mapped))
            .collect();
        if doc_values {
            at.sort_unstable();
        }
        let format = format.or(Some(mapped.as_str()).filter(|m| !m.is_empty()));
        let text = |ms: i64| J::String(crate::datemath::format_date(format, ms, &crate::tz::Zone::UTC));
        return at.into_iter().map(text).collect();
    }
    if let Some(analyzer) = &f.token_count {
        let Ok(analyzer) = r.analyzers.get(analyzer) else {
            return vec![];
        };
        let mut counts: Vec<i64> = raw.into_iter().filter_map(|v| tokens_of(f, &analyzer, v)).collect();
        // (they are read from the doc values in both cases)
        counts.sort_unstable();
        return numbers(counts.into_iter().map(J::from).collect(), format);
    }
    if matches!(f.ty, FType::GeoPoint) && doc_values {
        let points = raw.into_iter().flat_map(|v| points_of(f, v));
        let mut at: Vec<(i64, (f64, f64))> = points
            .map(|(lat, lon)| (crate::geo::doc_value(lat, lon), crate::geo::quantize(lat, lon)))
            .collect();
        at.sort_unstable_by_key(|p| p.0);
        let text = |(_, (lat, lon)): (i64, (f64, f64))| {
            let of = crate::util_fmt::java_double_string;
            J::String(format!("{}, {}", of(lat), of(lon)))
        };
        return at.into_iter().map(text).collect();
    }
    if matches!(f.ty, FType::GeoPoint) {
        // (the point a null stands for is in the index only)
        let given = raw.into_iter().flat_map(|v| match v {
            J::Array(a) if a.iter().any(J::is_null) => a.iter().filter(|x| !x.is_null()).collect(),
            v => vec![v],
        });
        let points = given.flat_map(|v| points_of(f, v));
        let shape = |(lat, lon): (f64, f64)| json!({"coordinates": [lon, lat], "type": "Point"});
        return points.filter_map(|p| printed(&shape(p), format)).collect();
    }
    if matches!(f.ty, FType::GeoShape) {
        // (a list of shapes is as many values)
        fn each<'v>(v: &'v J, out: &mut Vec<&'v J>) {
            match v {
                J::Array(a) => a.iter().for_each(|v| each(v, out)),
                v => out.push(v),
            }
        }
        let mut all = vec![];
        raw.into_iter().for_each(|v| each(v, &mut all));
        raw = all;
    }
    let mut vals: Vec<J> = raw
        .into_iter()
        .filter_map(|v| value(f, v, format, doc_values))
        .collect();
    if doc_values {
        sort(&f.ty, &mut vals);
        if f.ty.is_numeric() && f.type_name() != "unsigned_long" {
            return numbers(vals, format);
        }
    }
    vals
}

/// Whether a value that could be read is none for the parameters of the field.
pub(crate) fn passed_over(f: &FieldDef, v: &J) -> bool {
    match v {
        J::String(_) if f.strict => true,
        J::String(s) if matches!(f.ty, FType::Long) => s.trim() != s,
        J::String(s) if matches!(f.ty, FType::GeoPoint) => s.trim() != s && !s.contains([',', '(']),
        v if f.type_name() == "unsigned_long" => crate::mapping::json_word(v)
            .parse::<f64>()
            .is_ok_and(|x| x.fract() != 0.0),
        J::Number(n) if f.strict && f.ty.is_integer() => n.as_f64().is_some_and(|x| x.fract() != 0.0),
        v if matches!(f.ty, FType::GeoPoint | FType::GeoShape)
            && crate::ip::disabled(f, "ignore_z_value")
            && crate::geo::altitude(v).is_some() =>
        {
            true
        }
        // (a shape the index took for none)
        v if matches!(f.ty, FType::GeoShape) && f.ignore_malformed => !crate::index::is_shape(f, v),
        _ => false,
    }
}

/// The points a value of a `geo_point` stands for: an array holds several, unless it is one of two numbers.
pub(crate) fn points_of(f: &FieldDef, v: &J) -> Vec<(f64, f64)> {
    let one = |v: &J| {
        let v = if v.is_null() { f.null_value.as_ref()? } else { v };
        let (lat, lon) = crate::geo::parse_point(v)?;
        // (as the index has it)
        Some(match f.ignore_malformed {
            true => crate::geo::normalize_point(lat, lon, true),
            false => (lat, lon),
        })
    };
    match v {
        J::Array(a) if a.first().is_none_or(|x| !x.is_number()) => a.iter().filter_map(one).collect(),
        v => one(v).into_iter().collect(),
    }
}

/// Numbers as a `DecimalFormat` prints them.
fn numbers(vals: Vec<J>, format: Option<&str>) -> Vec<J> {
    let Some(format) = format.and_then(|f| crate::decfmt::DecFmt::parse(f).ok()) else {
        return vals;
    };
    let text = |v: J| match v.as_i64() {
        Some(i) => J::String(format.i64(i)),
        None => J::String(format.f64(v.as_f64().unwrap_or(0.0))),
    };
    vals.into_iter().map(text).collect()
}

/// A value of `_source` as the type of the field presents it; none for one that does not parse (it was ignored, as a
/// malformed value is).
pub fn value(f: &FieldDef, v: &J, format: Option<&str>, doc_values: bool) -> Option<J> {
    if v.is_object() && f.given != Given::Value && (f.ty.is_text() || matches!(f.ty, FType::Keyword { .. })) {
        // (the field above takes objects; what this one has of it is shown as Java prints it)
        return value(f, &J::String(crate::mapcheck::java(v)), format, doc_values);
    }
    Some(match &f.ty {
        FType::Keyword { .. } => {
            let s = match v {
                J::String(s) => s.clone(),
                J::Bool(b) => b.to_string(),
                J::Number(n) => n.to_string(),
                _ => return None,
            };
            if too_long(f, &s) {
                return None;
            }
            J::String(f.normalize(&s).into_owned())
        }
        FType::Text { .. } | FType::SearchAsYouType { .. } => match v {
            J::String(s) => J::String(s.clone()),
            J::Bool(_) | J::Number(_) => J::String(v.to_string()),
            _ => return None,
        },
        FType::Long | FType::Integer | FType::Short | FType::Byte => match v {
            _ if !holds(&f.ty, v) => return None,
            J::Number(n) if n.is_i64() || n.is_u64() => v.clone(),
            // a whole number written as a string keeps all its digits (a double would round past 2^53)
            J::String(t) => J::from(crate::util_fmt::long_part(t.trim())?),
            other => J::from(number(other)?.trunc() as i64),
        },
        t if t.is_float() && !holds(t, v) => return None,
        FType::Double => f64_json(match f.scaling {
            // (doc values are multiplied by the reciprocal of the factor, as Elasticsearch does)
            // (within the range of a long, as it is stored)
            Some(k) if doc_values => java_round(number(v)? * k) as i64 as f64 * (1.0 / k),
            Some(k) => java_round(number(v)? * k) as i64 as f64 / k,
            None => number(v)?,
        }),
        FType::Float | FType::HalfFloat => {
            // the value the field stores: single precision
            let x = match matches!(f.ty, FType::HalfFloat) {
                true => crate::query::half(number(v)?) as f32,
                false => number(v)? as f32,
            };
            // (its doc value is a double; from the source it is printed the way a float prints)
            f64_json(if doc_values {
                x as f64
            } else {
                crate::util_fmt::float_digits(x)
            })
        }
        FType::Date { format: mapped } => {
            let ms = crate::index::parse_date_as(v, mapped)?;
            J::String(crate::datemath::format_date(format, ms, &crate::tz::Zone::UTC))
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
        FType::GeoShape => printed(&geometry(v, 0)?, format)?,
        FType::Ip => J::String(crate::ip::format(&crate::ip::parse(v.as_str()?)?)),
        FType::Version if v.is_object() || v.is_array() => return None,
        FType::Version => J::String(crate::mapping::json_word(v)),
        FType::Range(kind) => crate::ranges::fetch_value(f, kind, v, format)?,
        // (a vector is fetched as a whole, see `source_fields_at`)
        FType::DenseVector(_) => return None,
    })
}

/// Whether a number is within what the type holds.
fn holds(ty: &FType, v: &J) -> bool {
    let Some(x) = number(v) else { return false };
    let within = |lo: f64, hi: f64| x.trunc() >= lo && x.trunc() <= hi;
    match ty {
        FType::Integer => within(i32::MIN as f64, i32::MAX as f64),
        FType::Short => within(i16::MIN as f64, i16::MAX as f64),
        FType::Byte => within(i8::MIN as f64, i8::MAX as f64),
        // (2^63 itself is the first number that is too much, and what is near it is told by the digits)
        FType::Long => {
            v.is_i64()
                || crate::util_fmt::long_part(crate::mapping::json_word(v).trim()).is_some()
                || within(-9.223372036854776e18, 9.223372036854774e18)
        }
        FType::HalfFloat => crate::query::half(x).is_finite(),
        FType::Float => (x as f32).is_finite(),
        _ => x.is_finite(),
    }
}

/// `Math.round`: halves go up.
pub(crate) fn java_round(x: f64) -> f64 {
    let down = x.floor();
    if x - down >= 0.5 {
        down + 1.0
    } else {
        down
    }
}

/// The order of doc values: numbers ascending (duplicates stay), the others ascending and each once.
fn sort(ty: &FType, vals: &mut Vec<J>) {
    match ty {
        FType::Keyword { .. } => {
            vals.sort_by(|a, b| a.as_str().unwrap_or("").cmp(b.as_str().unwrap_or("")));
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
        t if t.is_numeric() => vals.sort_by(|a, b| match (a.as_i64(), b.as_i64()) {
            (Some(a), Some(b)) => a.cmp(&b),
            _ => a.as_f64().partial_cmp(&b.as_f64()).unwrap_or(std::cmp::Ordering::Equal),
        }),
        _ => {}
    }
}

// ---------------------------------------------------------------------------------------------------- geometries

/// Shapes inside shapes deeper than this are not read.
const MAX_LEVELS: usize = 100;

const TYPES: [&str; 8] = [
    "Point",
    "LineString",
    "Polygon",
    "MultiPoint",
    "MultiLineString",
    "MultiPolygon",
    "GeometryCollection",
    "Envelope",
];

/// A shape, GeoJSON or WKT, as the GeoJSON Elasticsearch prints: the known members only, coordinates as doubles.
fn geometry(v: &J, level: usize) -> Option<J> {
    if level > MAX_LEVELS {
        return None;
    }
    let made = |typ: &str, coordinates: J| Some(json!({"coordinates": coordinates, "type": typ}));
    match v {
        J::String(s) => {
            let mut p = Wkt {
                text: s.as_bytes(),
                at: 0,
            };
            p.geometry(level)
        }
        J::Object(o) => {
            let typ = o.get("type")?.as_str()?;
            let typ = TYPES.iter().find(|t| t.eq_ignore_ascii_case(typ))?;
            if *typ == "GeometryCollection" {
                let parts = o.get("geometries")?.as_array()?;
                let parts = parts
                    .iter()
                    .map(|g| geometry(g, level + 1))
                    .collect::<Option<Vec<J>>>()?;
                return Some(json!({"geometries": parts, "type": typ}));
            }
            made(typ, doubles(o.get("coordinates")?, 0)?)
        }
        _ => None,
    }
}

fn doubles(v: &J, level: usize) -> Option<J> {
    match v {
        J::Array(a) if level < 5 => a
            .iter()
            .map(|x| doubles(x, level + 1))
            .collect::<Option<Vec<J>>>()
            .map(J::Array),
        J::Array(_) => None,
        v => number(v).map(f64_json),
    }
}

/// A reader of WKT.
struct Wkt<'a> {
    text: &'a [u8],
    at: usize,
}

impl Wkt<'_> {
    fn space(&mut self) {
        while self.text.get(self.at).is_some_and(u8::is_ascii_whitespace) {
            self.at += 1;
        }
    }
    fn eat(&mut self, c: u8) -> bool {
        self.space();
        let is = self.text.get(self.at) == Some(&c);
        self.at += usize::from(is);
        is
    }
    fn word(&mut self, of: impl Fn(u8) -> bool) -> &str {
        self.space();
        let start = self.at;
        while self.text.get(self.at).is_some_and(|c| of(*c)) {
            self.at += 1;
        }
        std::str::from_utf8(&self.text[start..self.at]).unwrap_or("")
    }
    /// The items between parentheses.
    fn list<T>(&mut self, mut item: impl FnMut(&mut Self) -> Option<T>) -> Option<Vec<T>> {
        if !self.eat(b'(') {
            return None;
        }
        let mut out = vec![item(self)?];
        while self.eat(b',') {
            out.push(item(self)?);
        }
        self.eat(b')').then_some(out)
    }
    /// Numbers with spaces between them.
    fn point(&mut self) -> Option<J> {
        let mut out = Vec::new();
        loop {
            let n = self.word(|c| c.is_ascii_digit() || matches!(c, b'+' | b'-' | b'.' | b'e' | b'E'));
            if n.is_empty() {
                return (!out.is_empty()).then_some(J::Array(out));
            }
            out.push(f64_json(n.parse().ok()?));
        }
    }
    fn line(&mut self) -> Option<J> {
        self.list(Self::point).map(J::Array)
    }
    fn lines(&mut self) -> Option<J> {
        self.list(Self::line).map(J::Array)
    }
    fn geometry(&mut self, level: usize) -> Option<J> {
        if level > MAX_LEVELS {
            return None;
        }
        let word = self.word(|c| c.is_ascii_alphabetic());
        if word.eq_ignore_ascii_case("BBOX") {
            // (west, east, north, south)
            let n: Vec<J> = self.list(|p| p.point().map(|x| x[0].clone()))?;
            let [w, e, n, s] = n.as_slice() else { return None };
            return Some(json!({"coordinates": [[w, n], [e, s]], "type": "Envelope"}));
        }
        let typ = *TYPES.iter().find(|t| t.eq_ignore_ascii_case(word))?;
        let coordinates = match typ {
            "Point" => self.list(Self::point)?.swap_remove(0),
            "LineString" => self.line()?,
            // (a point of several may have parentheses of its own)
            "MultiPoint" => J::Array(self.list(|p| match p.eat(b'(') {
                true => p.point().filter(|_| p.eat(b')')),
                false => p.point(),
            })?),
            "Polygon" | "MultiLineString" => self.lines()?,
            "MultiPolygon" => J::Array(self.list(Self::lines)?),
            "GeometryCollection" => {
                let parts = self.list(|p| p.geometry(level + 1))?;
                return Some(json!({"geometries": parts, "type": typ}));
            }
            _ => return None,
        };
        Some(json!({"coordinates": coordinates, "type": typ}))
    }
}

/// A shape of [`geometry`] in the format asked for.
fn printed(g: &J, format: Option<&str>) -> Option<J> {
    match format {
        Some("wkt") => {
            let mut out = String::new();
            wkt(g, &mut out)?;
            Some(J::String(out))
        }
        Some("wkb") => {
            let mut out = Vec::new();
            wkb(g, &mut out)?;
            Some(J::String(crate::auth::base64_encode(&out)))
        }
        _ => Some(g.clone()),
    }
}

fn xy(p: &J) -> Option<(f64, f64)> {
    Some((p.get(0)?.as_f64()?, p.get(1)?.as_f64()?))
}

fn wkt(g: &J, out: &mut String) -> Option<()> {
    fn coordinates(c: &J, out: &mut String) -> Option<()> {
        let a = c.as_array()?;
        if a.first()?.is_number() {
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                crate::util_fmt::java_double(x.as_f64()?, out);
            }
            return Some(());
        }
        out.push('(');
        for (i, x) in a.iter().enumerate() {
            if i > 0 {
                out.push_str(", ");
            }
            coordinates(x, out)?;
        }
        out.push(')');
        Some(())
    }
    let typ = g["type"].as_str()?;
    if typ == "Envelope" {
        let ((w, n), (e, s)) = (xy(&g["coordinates"][0])?, xy(&g["coordinates"][1])?);
        let t = [w, e, n, s].map(crate::util_fmt::java_double_string);
        out.push_str(&format!("BBOX ({})", t.join(", ")));
        return Some(());
    }
    out.push_str(&typ.to_ascii_uppercase());
    out.push(' ');
    match typ {
        "GeometryCollection" => {
            for (i, part) in g["geometries"].as_array()?.iter().enumerate() {
                out.push(if i == 0 { '(' } else { ',' });
                wkt(part, out)?;
            }
            out.push(')');
        }
        "Point" => {
            out.push('(');
            coordinates(&g["coordinates"], out)?;
            out.push(')');
        }
        _ => coordinates(&g["coordinates"], out)?,
    }
    Some(())
}

/// Well-known binary, little-endian.
fn wkb(g: &J, out: &mut Vec<u8>) -> Option<()> {
    fn points(line: &J, out: &mut Vec<u8>) -> Option<()> {
        let a = line.as_array()?;
        out.extend((a.len() as u32).to_le_bytes());
        a.iter().try_for_each(|p| one(p, out))
    }
    fn one(p: &J, out: &mut Vec<u8>) -> Option<()> {
        let (x, y) = xy(p)?;
        out.extend(x.to_le_bytes());
        out.extend(y.to_le_bytes());
        if let Some(z) = p.get(2).and_then(J::as_f64) {
            out.extend(z.to_le_bytes());
        }
        Some(())
    }
    // (a geometry whose points have an altitude is of a type of its own)
    let high = u32::from(crate::geo::altitude(g).is_some()) * 1000;
    let head = |code: u32, out: &mut Vec<u8>| {
        out.push(1);
        out.extend((code + high).to_le_bytes());
    };
    let (typ, c) = (g["type"].as_str()?, &g["coordinates"]);
    let parts = |code: u32, of: &str, out: &mut Vec<u8>| -> Option<()> {
        head(code, out);
        let a = c.as_array()?;
        out.extend((a.len() as u32).to_le_bytes());
        a.iter()
            .try_for_each(|x| wkb(&json!({"type": of, "coordinates": x}), out))
    };
    match typ {
        "Point" => {
            head(1, out);
            one(c, out)
        }
        "LineString" => {
            head(2, out);
            points(c, out)
        }
        "Polygon" => {
            head(3, out);
            let rings = c.as_array()?;
            out.extend((rings.len() as u32).to_le_bytes());
            rings.iter().try_for_each(|r| points(r, out))
        }
        "MultiPoint" => parts(4, "Point", out),
        "MultiLineString" => parts(5, "LineString", out),
        "MultiPolygon" => parts(6, "Polygon", out),
        "GeometryCollection" => {
            head(7, out);
            let a = g["geometries"].as_array()?;
            out.extend((a.len() as u32).to_le_bytes());
            a.iter().try_for_each(|x| wkb(x, out))
        }
        _ => {
            head(18, out);
            let ((w, n), (e, s)) = (xy(&c[0])?, xy(&c[1])?);
            [w, e, n, s].iter().for_each(|x| out.extend(x.to_le_bytes()));
            Some(())
        }
    }
}

/// The flattened field that `f` is, or is a key of.
pub(crate) fn flattened_root<'m>(mapping: &'m Mapping, f: &'m FieldDef) -> Option<&'m FieldDef> {
    let root = match f.hidden {
        true => mapping.get(&f.source_path)?,
        false => f,
    };
    (root.declared.as_deref() == Some("flattened")).then_some(root)
}

/// The doc values of a flattened object: all of them, or those of one key. `at`: the key and how deep it is.
fn flattened_leaves(
    f: &FieldDef,
    v: &J,
    (at, depth): (&mut String, usize),
    key: Option<&str>,
    out: &mut crate::btree::BTreeSet<String>,
) {
    let text = match v {
        J::Object(o) => {
            for (k, v) in o {
                let up = at.len();
                if up > 0 {
                    at.push('.');
                }
                at.push_str(k);
                flattened_leaves(f, v, (at, depth + 1), key, out);
                at.truncate(up);
            }
            return;
        }
        J::Array(a) => {
            return a
                .iter()
                .for_each(|v| flattened_leaves(f, v, (&mut *at, depth), key, out))
        }
        // (no text is made of what was not asked for)
        _ if key.is_some_and(|k| k != at) => return,
        J::Null => match f.null_value.as_ref().and_then(J::as_str).filter(|_| depth > 0) {
            Some(n) => n.to_string(),
            None => return,
        },
        J::String(s) => s.clone(),
        v => v.to_string(),
    };
    if key.is_none_or(|k| k == at) && !too_long(f, &text) {
        out.insert(text);
    }
}

/// Whether a text is over the `ignore_above` of the field.
pub(crate) fn too_long(f: &FieldDef, s: &str) -> bool {
    s.len() > f.longest() && s.encode_utf16().count() > f.longest()
}

/// A flattened object as `fields` shows it: without the keys that hold nothing, or only what is too long.
fn flattened_shown(f: &FieldDef, v: &J) -> Option<J> {
    let J::Object(o) = v else {
        return Some(v.clone()).filter(|v| !v.is_null());
    };
    let mut shown = Map::new();
    for (k, v) in o {
        let v = match v {
            J::String(s) if too_long(f, s) => continue,
            J::Array(a) => {
                let mut left: Vec<J> = a
                    .iter()
                    .filter(|v| !v.as_str().is_some_and(|s| too_long(f, s)))
                    .cloned()
                    .collect();
                match left.len() {
                    _ if left.iter().all(J::is_null) => continue,
                    1 if a.len() > 1 => left.remove(0),
                    _ => J::Array(left),
                }
            }
            J::Null => continue,
            v => v.clone(),
        };
        shown.insert(k.clone(), v);
    }
    (!shown.is_empty()).then_some(J::Object(shown))
}

/// The values of a flattened field of a nested object, or of a key of it, whose objects are `raw`.
pub(crate) fn flattened_values(root: &FieldDef, f: &FieldDef, raw: Vec<&J>) -> Vec<J> {
    if !f.hidden {
        return raw.into_iter().filter_map(|v| flattened_shown(root, v)).collect();
    }
    let key = f
        .path
        .strip_prefix(root.path.as_str())
        .and_then(|k| k.strip_prefix('.'));
    let mut found = Vec::new();
    if let Some(key) = key {
        raw.into_iter()
            .for_each(|v| crate::hitfields::source_values(v, key, &mut found));
    }
    found.into_iter().filter(|v| !v.is_null()).cloned().collect()
}

/// The declared fields and objects of a requested name. (For each hit: only a pattern looks at all of them.)
fn named<'m>(mapping: &'m Mapping, pattern: &str) -> Vec<&'m String> {
    if !pattern.contains('*') {
        return mapping
            .declared
            .get_key_value(pattern)
            .map(|x| x.0)
            .into_iter()
            .collect();
    }
    let all = mapping.declared.keys();
    crate::util::paced(1 + mapping.declared.len() / 16);
    all.filter(|p| crate::util::named(pattern, p)).collect()
}

/// The `binary` fields inside nested objects, whose `fields` are grouped with the others there.
pub(crate) fn nested_binaries(mapping: &Mapping, reqs: &[crate::hitfields::FieldReq]) -> Vec<FieldDef> {
    let named = reqs.iter().flat_map(|r| named(mapping, &r.pattern));
    let paths = named
        .filter(|p| mapping.is_binary(p))
        .collect::<crate::btree::BTreeSet<_>>();
    let paths = paths.into_iter();
    let made = paths.filter_map(|p| {
        let nested = mapping.nested_chain(p).last()?.to_string();
        let ty = FType::Keyword { ignore_above: None };
        let mut f = FieldDef::computed(p.clone(), ty, 0);
        f.nested = Some(nested);
        Some(f)
    });
    made.collect()
}

/// The values of the fields that are no fields of the index (`binary`, `flattened`) at a requested name.
/// `format`: one is asked for, which none of them has.
pub fn kept(
    mapping: &Mapping,
    src: &J,
    pattern: &str,
    format: bool,
    doc_values: bool,
    out: &mut Map<String, J>,
) -> EsResult<()> {
    let plain = |path: &str, of: &str| match format && !doc_values {
        true => Err(EsError::illegal(format!("Field [{path}]{of} doesn't support formats."))),
        false => Ok(()),
    };
    fn leaves(v: &J, out: &mut Vec<String>) {
        match v {
            J::Null => {}
            J::Array(a) => a.iter().for_each(|x| leaves(x, out)),
            J::Object(o) => o.values().for_each(|x| leaves(x, out)),
            J::String(s) => out.push(s.clone()),
            v => out.push(v.to_string()),
        }
    }
    // (for each hit, and there may be many patterns)
    crate::util::paced(1 + mapping.flattened.len() / 16);
    let by_pattern = pattern.contains('*');
    let typ = |path: &String| mapping.declared.get(path)?.get("type")?.as_str();
    let grouped = |p: &str| !doc_values && !mapping.nested_chain(p).is_empty();
    let binary = named(mapping, pattern)
        .into_iter()
        .filter(|p| typ(p) == Some("binary") && !grouped(p));
    let flattened = mapping.flattened.iter().filter(|p| {
        let known = mapping.get(p).is_some_and(|f| flattened_root(mapping, f).is_some());
        !known && typ(p).is_none_or(|t| t == "flattened") && !grouped(p)
    });
    for path in mapping.flattened.iter() {
        let Some(f) = mapping.get(path).filter(|f| flattened_root(mapping, f).is_some()) else {
            continue;
        };
        let key = pattern
            .strip_prefix(path.as_str())
            .and_then(|k| k.strip_prefix('.'))
            .filter(|_| !by_pattern);
        if key.is_none() && path != pattern && !(by_pattern && crate::util::named(pattern, path)) {
            continue;
        }
        if grouped(path) {
            continue;
        }
        plain(key.map_or(path.as_str(), |_| pattern), " of type [flattened]")?;
        if doc_values && crate::ip::disabled(f, "doc_values") {
            if by_pattern {
                continue;
            }
            return Err(EsError::illegal(format!(
                "Can't load fielddata on [{path}{}] because fielddata is unsupported on fields of type [flattened]. Use doc values instead.",
                if key.is_some() { "._keyed" } else { "" }
            )));
        }
        let mut raw = Vec::new();
        let vals: Vec<J> = match (doc_values, key) {
            (true, _) => {
                crate::hitfields::source_holders(src, path, &mut raw);
                let mut all = crate::btree::BTreeSet::new();
                let mut at = String::new();
                raw.into_iter()
                    .for_each(|v| flattened_leaves(f, v, (&mut at, 0), key, &mut all));
                all.into_iter().map(J::String).collect()
            }
            (false, Some(_)) => {
                crate::hitfields::source_holders(src, pattern, &mut raw);
                let mut each: Vec<&J> = Vec::new();
                for v in raw {
                    match v {
                        J::Array(a) => each.extend(a),
                        v => each.push(v),
                    }
                }
                each.into_iter().filter(|v| !v.is_null()).cloned().collect()
            }
            (false, None) => {
                crate::hitfields::source_holders(src, path, &mut raw);
                let each = raw.into_iter().flat_map(|v| match v {
                    J::Array(a) => a.iter().collect(),
                    v => vec![v],
                });
                each.filter_map(|v| flattened_shown(f, v)).collect()
            }
        };
        if !vals.is_empty() {
            out.insert(key.map_or(path.as_str(), |_| pattern).to_string(), J::Array(vals));
        }
    }
    for (path, typ) in binary.map(|p| (p, "binary")).chain(flattened.map(|p| (p, "flattened"))) {
        if path != pattern && !(by_pattern && crate::util::named(pattern, path)) {
            continue;
        }
        plain(path, if typ == "binary" { "" } else { " of type [flattened]" })?;
        if doc_values && typ == "binary" {
            if by_pattern {
                continue;
            }
            return Err(EsError::illegal(format!(
                "Can't load fielddata on [{path}] because fielddata is unsupported on fields of type [binary]. Use doc values instead."
            )));
        }
        let mut raw = Vec::new();
        crate::hitfields::source_holders(src, path, &mut raw);
        let vals: Vec<J> = match doc_values {
            true => {
                let mut all = Vec::new();
                raw.into_iter().for_each(|v| leaves(v, &mut all));
                all.sort_unstable();
                all.dedup();
                all.into_iter().map(J::String).collect()
            }
            false => {
                let each = raw.into_iter().flat_map(|v| match v {
                    J::Array(a) if typ == "binary" => a.iter().filter(|x| !x.is_null()).cloned().collect(),
                    v => vec![v.clone()],
                });
                each.collect()
            }
        };
        if !vals.is_empty() {
            out.insert(path.clone(), J::Array(vals));
        }
    }
    Ok(())
}
