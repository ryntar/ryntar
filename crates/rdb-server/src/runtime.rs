//! Runtime fields of a search request (`runtime_mappings`): fields computed when the request runs, by a
//! painless script that calls `emit(value)`, or read from `_source` when the definition has no script.
//!
//! They can be queried (`term`, `terms`, `range`, `exists`, `prefix`, `wildcard`, `match`) and returned in
//! `fields`. The queries are found in the request body before it is parsed and replaced by a `__runtime`
//! query that computes the field for every document of a segment; every other use of a runtime field
//! (other queries, highlighting, ...) is refused rather than answered as if the field were unmapped.
//! Aggregations and sorting read a column computed from `_source` for every segment (`RuntimeField::column`).

use rdb_common::sync::Arc;
use std::cmp::Ordering;
use std::collections::HashSet;

use serde_json::{json, Map, Value as J};

use crate::error::{EsError, EsResult};
use crate::mapping::Mapping;
use crate::painless::{Program, V};

const TYPES: &[&str] = &["keyword", "long", "double", "boolean"];
const LEAVES: &[&str] = &["term", "terms", "range", "exists", "prefix", "wildcard", "match"];

/// The most values a runtime field may have in a document, as in Elasticsearch.
const MAX_VALUES: usize = 100;

#[derive(Debug)]
pub struct RuntimeField {
    pub name: String,
    pub typ: String,
    /// the script definition (compiled where it runs: a compiled script stays on its thread)
    script: Option<J>,
    /// see [`reads`]
    reads: (Option<Vec<String>>, bool),
}

/// A compiled runtime field script and its `params`.
pub type Compiled = Option<(Program, J)>;

impl RuntimeField {
    pub fn parse(name: &str, def: &J) -> EsResult<RuntimeField> {
        let o = def
            .as_object()
            .ok_or_else(|| EsError::parsing(format!("Expected map for runtime field [{name}] definition")))?;
        let typ = o
            .get("type")
            .and_then(|x| x.as_str())
            .ok_or_else(|| EsError::parsing(format!("No type specified for runtime field [{name}]")))?;
        if let Some(k) = o.keys().find(|k| !matches!(k.as_str(), "type" | "script")) {
            if matches!(
                k.as_str(),
                "format" | "on_script_error" | "fields" | "meta" | "null_value"
            ) {
                return Err(EsError::unsupported(format!("runtime field option [{k}]")));
            }
            return Err(EsError::new(
                400,
                "mapper_parsing_exception",
                format!("unknown parameter [{k}] on runtime field [{name}] of type [{typ}]"),
            ));
        }
        if !TYPES.contains(&typ) {
            return Err(EsError::unsupported(format!("runtime fields of type [{typ}]")));
        }
        let script = o.get("script").cloned();
        if let Some(s) = &script {
            crate::painless::parse(s)?;
        }
        Ok(RuntimeField {
            name: name.to_string(),
            typ: typ.to_string(),
            reads: script.as_ref().map(reads).unwrap_or((None, true)),
            script,
        })
    }

    pub fn compile(&self) -> EsResult<Compiled> {
        self.script.as_ref().map(crate::painless::parse).transpose()
    }

    /// The values of the field in a document, converted to its type.
    pub fn values(&self, compiled: &Compiled, source: &J, mapping: &Mapping) -> EsResult<Vec<J>> {
        let raw = match compiled {
            None => {
                let mut out = Vec::new();
                collect(source, &self.name, &mut out);
                out
            }
            Some((prog, params)) => {
                let emitted = V::list(vec![]);
                let params = V::from_json(params);
                if let (V::Map(p), true) = (&params, self.reads.1) {
                    p.borrow_mut().insert("_source", V::from_json(source));
                }
                prog.run(vec![
                    ("doc", doc_values(source, mapping, self.reads.0.as_deref())),
                    ("params", params),
                    (crate::painless::EMITTED, emitted.clone()),
                ])?;
                match emitted.to_json() {
                    J::Array(a) => a,
                    _ => vec![],
                }
            }
        };
        if raw.len() > MAX_VALUES {
            return Err(EsError::illegal(format!(
                "Runtime field [{}] is emitting [{}] values while the maximum number of values allowed is [{MAX_VALUES}]",
                self.name,
                raw.len()
            )));
        }
        let given = raw.iter().filter(|v| !v.is_null());
        let mut out: Vec<J> = match compiled {
            // (what a document has there need not be of the type: such a value is passed over)
            None => given.filter_map(|v| self.read(v)).collect(),
            Some(_) => given.map(|v| self.convert(v)).collect::<EsResult<_>>()?,
        };
        out.sort_by(|a, b| match (a, b) {
            (J::String(a), J::String(b)) => a.cmp(b),
            (J::Bool(a), J::Bool(b)) => a.cmp(b),
            _ => match (a.as_i64(), b.as_i64()) {
                (Some(a), Some(b)) => a.cmp(&b),
                _ => a.as_f64().partial_cmp(&b.as_f64()).unwrap_or(Ordering::Equal),
            },
        });
        Ok(out)
    }

    /// A value of a document as a mapped field of the type takes it.
    fn read(&self, v: &J) -> Option<J> {
        // (a fraction is cut off)
        let whole = |x: f64| (x > -9.3e18 && x < 9.223_372_036_854_775e18).then(|| json!(x as i64));
        match (self.typ.as_str(), v) {
            ("keyword", J::Number(n)) if n.is_f64() => {
                let text = crate::util_fmt::java_double_string(n.as_f64()?);
                Some(J::String(text))
            }
            ("long", J::Number(n)) => n.as_i64().map(J::from).or_else(|| whole(n.as_f64()?)),
            ("long", J::String(s)) => match s.parse::<i64>() {
                Ok(i) => Some(json!(i)),
                Err(_) if s.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b)) => whole(s.parse().ok()?),
                Err(_) => None,
            },
            ("double", J::String(s)) => {
                let s = s.trim_matches(|c| c <= ' ');
                match s.trim_start_matches(['+', '-']) {
                    "NaN" => Some(json!("NaN")),
                    "Infinity" => Some(json!(if s.starts_with('-') { "-Infinity" } else { "Infinity" })),
                    _ => {
                        let s = s.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(s);
                        let plain = s.bytes().all(|b| b.is_ascii_digit() || b"+-.eE".contains(&b));
                        let x = s.parse::<f64>().ok().filter(|x| plain && x.is_finite())?;
                        Some(json!(x))
                    }
                }
            }
            _ => self.convert(v).ok(),
        }
    }

    /// The field over the rows of a segment as a column, for aggregations and sorting: per row the smallest
    /// value, the further ones (ascending) in the multi-value structure.
    pub fn column(
        &self,
        st: &crate::index::SegState,
        mapping: &Mapping,
    ) -> EsResult<(Arc<crate::index::Dv>, Arc<crate::index::MultiCol>)> {
        use crate::index::{Dv, MultiCol, MvData};
        let compiled = self.compile()?;
        let rows = st.seg.rows as usize;
        let mut per: Vec<Vec<J>> = vec![Vec::new(); rows];
        for row in 0..st.seg.rows {
            if row % 64 == 0 {
                crate::memgov::check_search("runtime field")?;
                crate::util::in_time();
            }
            if !st.live(row) {
                continue;
            }
            let src: J = serde_json::from_slice(&st.seg.source(row)?).unwrap_or(J::Null);
            per[row as usize] = self.values(&compiled, &src, mapping)?;
        }
        let has: Vec<bool> = per.iter().map(|v| !v.is_empty()).collect();
        let valid = Some(rdb_codec::Bitmap::from_fn(rows, |i| has[i]));
        let (mut mrows, mut offs): (Vec<u32>, Vec<u32>) = (Vec::new(), Vec::new());
        let data;
        let dv = match self.typ.as_str() {
            "keyword" => {
                let mut dict: Vec<Arc<str>> = per.iter().flatten().filter_map(|v| v.as_str()).map(Arc::from).collect();
                dict.sort();
                dict.dedup();
                let code = |s: &str| dict.binary_search_by(|d| (**d).cmp(s)).unwrap_or(0) as u32;
                let mut codes = vec![0u32; rows];
                let mut vals = Vec::new();
                for (row, v) in per.iter().enumerate() {
                    let mut cs: Vec<u32> = v.iter().filter_map(|x| x.as_str()).map(code).collect();
                    cs.sort_unstable();
                    cs.dedup();
                    if let Some((first, rest)) = cs.split_first() {
                        codes[row] = *first;
                        if !rest.is_empty() {
                            mrows.push(row as u32);
                            offs.push(vals.len() as u32);
                            vals.extend_from_slice(rest);
                        }
                    }
                }
                data = MvData::K(vals);
                Dv::K {
                    codes,
                    valid,
                    dict: Arc::new(dict),
                }
            }
            "long" => {
                let mut out = vec![0i64; rows];
                let mut vals = Vec::new();
                for (row, v) in per.iter().enumerate() {
                    let mut xs: Vec<i64> = v.iter().filter_map(|x| x.as_i64()).collect();
                    xs.sort_unstable();
                    if let Some((first, rest)) = xs.split_first() {
                        out[row] = *first;
                        if !rest.is_empty() {
                            mrows.push(row as u32);
                            offs.push(vals.len() as u32);
                            vals.extend_from_slice(rest);
                        }
                    }
                }
                data = MvData::I(vals);
                Dv::I { vals: out, valid }
            }
            "double" => {
                let mut out = vec![0f64; rows];
                let mut vals = Vec::new();
                for (row, v) in per.iter().enumerate() {
                    let mut xs: Vec<f64> = v.iter().filter_map(|x| x.as_f64()).collect();
                    xs.sort_by(|a, b| a.total_cmp(b));
                    if let Some((first, rest)) = xs.split_first() {
                        out[row] = *first;
                        if !rest.is_empty() {
                            mrows.push(row as u32);
                            offs.push(vals.len() as u32);
                            vals.extend_from_slice(rest);
                        }
                    }
                }
                data = MvData::F(vals);
                Dv::F { vals: out, valid }
            }
            t => {
                return Err(EsError::unsupported(format!(
                    "aggregations and sorting on the runtime field [{}] of type [{t}]",
                    self.name
                )))
            }
        };
        offs.push(data.len() as u32);
        Ok((Arc::new(dv), Arc::new(MultiCol::from_parts(&mrows, &offs, &data))))
    }

    fn convert(&self, v: &J) -> EsResult<J> {
        let bad = || {
            EsError::illegal(format!(
                "value [{v}] of runtime field [{}] is not a [{}]",
                self.name, self.typ
            ))
        };
        Ok(match self.typ.as_str() {
            "keyword" => match v {
                J::String(s) => J::String(s.clone()),
                J::Number(_) | J::Bool(_) => J::String(v.to_string()),
                _ => return Err(bad()),
            },
            "long" => match v {
                J::Number(n) => json!(n.as_i64().unwrap_or_else(|| n.as_f64().unwrap_or(0.0) as i64)),
                J::String(s) => json!(s.parse::<i64>().map_err(|_| bad())?),
                _ => return Err(bad()),
            },
            "double" => match v {
                J::Number(n) => json!(n.as_f64().unwrap_or(0.0)),
                J::String(s) => json!(s.parse::<f64>().map_err(|_| bad())?),
                _ => return Err(bad()),
            },
            _ => match v {
                J::Bool(b) => J::Bool(*b),
                J::String(s) if s == "true" || s == "false" => J::Bool(s == "true"),
                _ => return Err(bad()),
            },
        })
    }

    /// Orders two values of the field's type; `None` when `b` cannot be read as that type.
    fn compare(&self, a: &J, b: &J) -> Option<Ordering> {
        // a long compares with the bound as written: `lt 1.5` keeps 1 and `term 1.5` matches nothing
        if self.typ == "long" {
            // (whole numbers as they are: a float has 53 bits)
            let whole = b
                .as_i64()
                .or_else(|| b.as_str().and_then(|s| s.trim().parse::<i64>().ok()));
            if let (Some(x), Some(y)) = (a.as_i64(), whole) {
                return Some(x.cmp(&y));
            }
            let bound = b
                .as_f64()
                .or_else(|| b.as_str().and_then(|s| s.trim().parse::<f64>().ok()))?;
            return a.as_f64()?.partial_cmp(&bound);
        }
        let b = self.convert(b).ok()?;
        match self.typ.as_str() {
            "long" | "double" => a.as_f64()?.partial_cmp(&b.as_f64()?),
            "boolean" => Some(a.as_bool()?.cmp(&b.as_bool()?)),
            _ => Some(a.as_str()?.cmp(b.as_str()?)),
        }
    }
}

/// Values at a dotted path of a source document, arrays flattened.
fn collect(v: &J, path: &str, out: &mut Vec<J>) {
    match v {
        J::Array(a) => a.iter().for_each(|x| collect(x, path, out)),
        J::Object(o) => {
            if path.is_empty() {
                return;
            }
            if let Some(x) = o.get(path) {
                collect(x, "", out);
            }
            for (k, x) in o {
                if let Some(rest) = path.strip_prefix(k.as_str()).and_then(|r| r.strip_prefix('.')) {
                    collect(x, rest, out);
                }
            }
        }
        other if path.is_empty() => out.push(other.clone()),
        _ => {}
    }
}

/// `doc`: every mapped field (multi-fields too) with its sorted values from the source.
/// `only`: the fields the script reads, when they are known.
fn doc_values(source: &J, mapping: &Mapping, only: Option<&[String]>) -> V {
    let mut doc = Map::new();
    let fields: Vec<_> = match only {
        Some(l) => l.iter().filter_map(|f| mapping.get(f)).collect(),
        None => mapping.fields.values().collect(),
    };
    for f in fields {
        let mut vals = Vec::new();
        collect(source, &f.source_path, &mut vals);
        vals.retain(|v| !v.is_null());
        vals.sort_by(|a, b| match (a.as_f64(), b.as_f64()) {
            (Some(x), Some(y)) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
            _ => a.to_string().cmp(&b.to_string()),
        });
        doc.insert(f.path.clone(), J::Array(vals));
    }
    V::from_json(&J::Object(doc))
}

/// What a query asks of the values of a runtime field.
#[derive(Debug)]
pub enum Pred {
    Any(Wanted),
    /// gt, gte, lt, lte
    Range(Box<[Option<J>; 4]>),
    Exists,
    Pattern(Box<crate::multiterm::TermMatcher>),
}

/// The terms a query looks for, as values of the type of the field: read once, not for every document.
#[derive(Debug)]
pub enum Wanted {
    Text(HashSet<String>),
    Long(HashSet<i64>),
    /// (by the bits, with one zero)
    Double(HashSet<u64>),
    Bool(HashSet<bool>),
}

impl Wanted {
    fn of(rf: &RuntimeField, terms: &[J]) -> EsResult<Wanted> {
        let read = |v: &J| match v {
            J::Array(_) | J::Object(_) => Err(EsError::parsing(format!(
                "[terms] unknown token [END_ARRAY] after [{}]",
                rf.name
            ))),
            v => rf.convert(v).map_err(|_| {
                let text = v.as_str().map_or_else(|| v.to_string(), String::from);
                let why = match rf.typ.as_str() {
                    "boolean" => format!("Failed to parse value [{text}] as only [true] or [false] are allowed."),
                    _ => format!("For input string: \"{text}\""),
                };
                EsError::new(400, "query_shard_exception", format!("failed to create query: {why}"))
            }),
        };
        Ok(match rf.typ.as_str() {
            "long" => {
                let mut set = HashSet::new();
                for v in terms {
                    let text = v.as_str().map(str::trim);
                    let number = v.as_f64().or_else(|| text.and_then(|t| t.parse().ok()));
                    match (v.as_i64().or_else(|| text.and_then(|t| t.parse().ok())), number) {
                        (Some(x), _) => {
                            set.insert(x);
                        }
                        // (2.0 is 2; no whole number is 1.5)
                        (None, Some(x)) => {
                            let whole = x.fract() == 0.0 && x >= i64::MIN as f64 && x < i64::MAX as f64;
                            set.extend(whole.then_some(x as i64));
                        }
                        (None, None) => {
                            read(v)?;
                        }
                    }
                }
                Wanted::Long(set)
            }
            "double" => {
                let bits = |v: &J| Ok((read(v)?.as_f64().unwrap_or(0.0) + 0.0).to_bits());
                Wanted::Double(terms.iter().map(bits).collect::<EsResult<_>>()?)
            }
            "boolean" => {
                let bit = |v: &J| Ok(read(v)? == J::Bool(true));
                Wanted::Bool(terms.iter().map(bit).collect::<EsResult<_>>()?)
            }
            _ => {
                let text = |v: &J| Ok(read(v)?.as_str().unwrap_or("").to_string());
                Wanted::Text(terms.iter().map(text).collect::<EsResult<_>>()?)
            }
        })
    }

    fn has(&self, v: &J) -> bool {
        match self {
            Wanted::Text(s) => v.as_str().is_some_and(|v| s.contains(v)),
            Wanted::Long(s) => v.as_i64().is_some_and(|v| s.contains(&v)),
            Wanted::Double(s) => v.as_f64().is_some_and(|v| s.contains(&(v + 0.0).to_bits())),
            Wanted::Bool(s) => v.as_bool().is_some_and(|v| s.contains(&v)),
        }
    }

    fn len(&self) -> usize {
        match self {
            Wanted::Text(s) => s.len(),
            Wanted::Long(s) => s.len(),
            Wanted::Double(s) => s.len(),
            Wanted::Bool(s) => s.len(),
        }
    }
}

impl Pred {
    /// How many terms the query looks for.
    pub fn terms(&self) -> usize {
        match self {
            Pred::Any(w) => w.len(),
            _ => 0,
        }
    }

    /// Reads a leaf query (`{"term": {"f": ...}}`) on the field.
    pub fn parse(kind: &str, body: &J, rf: &RuntimeField) -> EsResult<(Pred, f32)> {
        let field = rf.name.as_str();
        let p = body.get(field).cloned().unwrap_or(J::Null);
        let boost = crate::query::boost_of;
        let value = |key: &str| match &p {
            J::Object(o) => o.get(key).cloned().unwrap_or(J::Null),
            v => v.clone(),
        };
        let one = |key: &str| match value(key) {
            J::Null => Err(EsError::illegal("field name is null or empty")),
            v => Wanted::of(rf, &[v]).map(Pred::Any),
        };
        let check = |allowed: &[&str]| -> EsResult<()> {
            if let J::Object(o) = &p {
                if let Some(k) = o.keys().find(|k| !allowed.contains(&k.as_str())) {
                    return Err(EsError::parsing(format!("[{kind}] query does not support [{k}]")));
                }
            }
            Ok(())
        };
        Ok(match kind {
            "term" => {
                check(&["value", "boost", "_name"])?;
                (one("value")?, boost(&p)?)
            }
            "match" => {
                check(&["query", "boost", "_name"])?;
                (one("query")?, boost(&p)?)
            }
            "terms" => match &p {
                J::Array(terms) if terms.contains(&J::Null) => {
                    return Err(EsError::parsing("No value specified for terms query"))
                }
                J::Array(terms) => (Pred::Any(Wanted::of(rf, terms)?), boost(body)?),
                _ => return Err(EsError::parsing(format!("[terms] query does not support [{field}]"))),
            },
            "exists" => (Pred::Exists, boost(body)?),
            "range" => {
                check(&["gt", "gte", "lt", "lte", "boost", "_name"])?;
                let get = |k: &str| p.get(k).filter(|v| !v.is_null()).cloned();
                (
                    Pred::Range(Box::new([get("gt"), get("gte"), get("lt"), get("lte")])),
                    boost(&p)?,
                )
            }
            "prefix" => {
                check(&["value", "boost", "_name"])?;
                let v = value("value");
                let m = crate::multiterm::TermMatcher::prefix(
                    &v.as_str().map(String::from).unwrap_or_else(|| v.to_string()),
                    false,
                );
                (Pred::Pattern(Box::new(m)), boost(&p)?)
            }
            _ => {
                check(&["value", "boost", "_name"])?;
                let v = value("value");
                let m = crate::multiterm::TermMatcher::wildcard(
                    &v.as_str().map(String::from).unwrap_or_else(|| v.to_string()),
                    false,
                );
                (Pred::Pattern(Box::new(m)), boost(&p)?)
            }
        })
    }

    pub fn test(&self, rf: &RuntimeField, values: &[J]) -> bool {
        match self {
            Pred::Exists => !values.is_empty(),
            Pred::Any(want) => values.iter().any(|v| want.has(v)),
            Pred::Range(b) => values.iter().any(|v| {
                let [gt, gte, lt, lte] = &**b;
                let ok = |b: &Option<J>, good: &[Ordering]| {
                    b.as_ref()
                        .is_none_or(|b| rf.compare(v, b).is_some_and(|o| good.contains(&o)))
                };
                ok(gt, &[Ordering::Greater])
                    && ok(gte, &[Ordering::Greater, Ordering::Equal])
                    && ok(lt, &[Ordering::Less])
                    && ok(lte, &[Ordering::Less, Ordering::Equal])
            }),
            Pred::Pattern(m) => values.iter().any(|v| match v {
                J::String(s) => m.is_match(s),
                other => m.is_match(&other.to_string()),
            }),
        }
    }
}

/// The runtime fields of a request and the `fields` patterns that ask for them.
#[derive(Default)]
pub struct Requested {
    pub fields: Vec<Arc<RuntimeField>>,
}

/// Takes `runtime_mappings` out of a search body and rewrites the queries on its fields. Returns the
/// fields `fields` asks for, to be filled in the hits from `_source`.
pub fn rewrite(body: &mut J) -> EsResult<Requested> {
    let Some(o) = body.as_object_mut() else {
        return Ok(Requested::default());
    };
    let Some(defs) = o.remove("runtime_mappings") else {
        return Ok(Requested::default());
    };
    let defs = match defs {
        J::Object(m) => m,
        _ => return Err(EsError::parsing("[runtime_mappings] must be an object")),
    };
    let mut parsed = Vec::new();
    for (name, def) in &defs {
        RuntimeField::parse(name, def)?;
        parsed.push(name.clone());
    }
    let known: HashSet<&str> = parsed.iter().map(String::as_str).collect();
    let mut query = |q: &mut J| {
        replace(q, &defs)?;
        match unsupported_in(q, "query", &known) {
            Some(n) => Err(EsError::unsupported(format!(
                "this query on the runtime field [{n}] (supported: {})",
                LEAVES.join(", ")
            ))),
            None => Ok(()),
        }
    };
    for key in ["query", "post_filter"] {
        if let Some(q) = o.get_mut(key) {
            query(q)?;
        }
    }
    for key in ["aggs", "aggregations"] {
        if let Some(a) = o.get_mut(key) {
            queries_of(a, &mut query)?;
        }
    }
    // aggregations and sorting read the fields as columns computed per segment (see `column`)
    let mut cols = Map::new();
    for key in ["aggs", "aggregations", "sort"] {
        if let Some(v) = o.get(key) {
            let mut found: HashSet<&str> = HashSet::new();
            named(v, &known, key == "sort", false, &mut |n| {
                found.insert(n);
            });
            for n in parsed.iter().filter(|n| found.contains(n.as_str())) {
                cols.insert(n.clone(), defs[n].clone());
            }
        }
    }
    if !cols.is_empty() {
        o.insert("__runtime_cols".into(), J::Object(cols));
    }
    for key in ["docvalue_fields", "highlight", "collapse", "script_fields", "rescore"] {
        if let Some(n) = o.get(key).and_then(|v| unsupported_in(v, key, &known)) {
            return Err(EsError::unsupported(format!("[{key}] on the runtime field [{n}]")));
        }
    }
    // `fields`: the runtime ones are computed after the search
    let mut wanted = Vec::new();
    let mut taken = std::collections::HashSet::new();
    if let Some(J::Array(list)) = o.get_mut("fields") {
        list.retain(|f| {
            let pat = f
                .as_str()
                .or_else(|| f.get("field").and_then(|x| x.as_str()))
                .unwrap_or("");
            let hits: Vec<&String> = parsed.iter().filter(|n| crate::util::wildcard(pat, n)).collect();
            for n in &hits {
                if taken.insert((*n).clone()) {
                    wanted.push((*n).clone());
                }
            }
            // a pattern may also name mapped fields; an exact runtime name names only that field
            !(hits.len() == 1 && hits[0] == pat)
        });
    }
    let fields = wanted
        .iter()
        .map(|n| RuntimeField::parse(n, &defs[n]).map(Arc::new))
        .collect::<EsResult<_>>()?;
    Ok(Requested { fields })
}

/// Gives `f` every query inside these aggregations.
fn queries_of(aggs: &mut J, f: &mut dyn FnMut(&mut J) -> EsResult<()>) -> EsResult<()> {
    for def in aggs.as_object_mut().into_iter().flat_map(|a| a.values_mut()) {
        for (kind, body) in def.as_object_mut().into_iter().flatten() {
            match kind.as_str() {
                "aggs" | "aggregations" => queries_of(body, f)?,
                "filter" => f(body)?,
                "filters" | "adjacency_matrix" => match body.get_mut("filters") {
                    Some(J::Object(m)) => m.values_mut().try_for_each(&mut *f)?,
                    Some(J::Array(l)) => l.iter_mut().try_for_each(&mut *f)?,
                    _ => {}
                },
                "t_test" => {
                    for side in ["a", "b"] {
                        if let Some(q) = body.get_mut(side).and_then(|s| s.get_mut("filter")) {
                            f(q)?;
                        }
                    }
                }
                "significant_terms" | "significant_text" => {
                    if let Some(q) = body.get_mut("background_filter") {
                        f(q)?;
                    }
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// Replaces the leaf queries on runtime fields by `__runtime` queries.
fn replace(q: &mut J, defs: &Map<String, J>) -> EsResult<()> {
    match q {
        J::Object(o) => {
            if o.len() == 1 {
                let (kind, body) = o.iter().next().map(|(k, v)| (k.clone(), v.clone())).unwrap_or_default();
                if LEAVES.contains(&kind.as_str()) {
                    let field = if kind == "exists" {
                        body.get("field").and_then(|x| x.as_str()).map(String::from)
                    } else {
                        body.as_object()
                            .and_then(|b| b.keys().find(|k| !matches!(k.as_str(), "boost" | "_name")).cloned())
                    };
                    if let Some(f) = field.filter(|f| defs.contains_key(f)) {
                        // (each clause has the definition, and the parameters of its script)
                        crate::memgov::take(crate::util::json_heap(&defs[&f]), "runtime_mappings");
                        *q = json!({"__runtime": {"field": f, "def": defs[&f], "kind": kind, "query": body}});
                        return Ok(());
                    }
                }
            }
            for v in o.values_mut() {
                replace(v, defs)?;
            }
        }
        J::Array(a) => {
            for v in a {
                replace(v, defs)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Gives `found` the runtime fields used in `v` outside the `__runtime` queries: the names stand as keys, and as texts
/// where the name of a field is asked for (`place`). A text anywhere else is what somebody looks for.
///
/// `queries`: `v` holds queries, whose leaves have the name of a field as their key and a value under it.
fn named<'n>(v: &J, names: &HashSet<&'n str>, place: bool, queries: bool, found: &mut dyn FnMut(&'n str)) {
    const PLACES: &[&str] = &[
        "field",
        "fields",
        "default_field",
        "path",
        "sort",
        "source_fields",
        "docvalue_fields",
        "minimum_should_match_field",
        "use_field",
    ];
    const OF_ONE_FIELD: &[&str] = &[
        "term",
        "terms",
        "terms_set",
        "range",
        "prefix",
        "wildcard",
        "regexp",
        "fuzzy",
        "match",
        "match_phrase",
        "match_phrase_prefix",
        "match_bool_prefix",
        "span_term",
        "intervals",
    ];
    match v {
        J::Object(o) if !o.contains_key("__runtime") => {
            for (k, x) in o {
                if let Some(n) = names.get(k.split(':').next().unwrap_or(k)) {
                    found(n);
                }
                match x {
                    // (what a script is given)
                    _ if k == "params" => {}
                    J::Object(by_field) if queries && OF_ONE_FIELD.contains(&k.as_str()) => {
                        for (f, options) in by_field {
                            if let Some(n) = names.get(f.as_str()) {
                                found(n);
                            }
                            named(options, names, false, false, found);
                        }
                    }
                    _ => named(x, names, PLACES.contains(&k.as_str()), queries, found),
                }
            }
        }
        J::Array(a) => a.iter().for_each(|x| named(x, names, place, queries, found)),
        J::String(s) if place => {
            if let Some(n) = names.get(s.split('^').next().unwrap_or(s)) {
                found(n);
            }
        }
        _ => {}
    }
}

/// A runtime field that queries, or the part of a request called `part`, use without being able to.
fn unsupported_in(v: &J, part: &str, names: &HashSet<&str>) -> Option<String> {
    let mut first = None;
    named(v, names, part == "docvalue_fields", true, &mut |n| {
        first.get_or_insert_with(|| n.to_string());
    });
    first
}

/// Statements the runtime fields of the hits of one request may take together: some seconds of them.
const MAX_STATEMENTS: u64 = 100_000_000;

/// Adds the requested runtime fields to the `fields` of every hit, computed from its `_source`; drops
/// `_source` again when the request did not want it. Looks at the clock ([`crate::util::in_time`]).
pub fn fill_hits(
    out: &mut J,
    req: &Requested,
    mapping_of: &dyn Fn(&str) -> Option<Arc<Mapping>>,
    keep_source: bool,
) -> EsResult<()> {
    if req.fields.is_empty() {
        return Ok(());
    }
    let Some(hits) = out.pointer_mut("/hits/hits").and_then(|h| h.as_array_mut()) else {
        return Ok(());
    };
    let compiled: Vec<Compiled> = req.fields.iter().map(|f| f.compile()).collect::<EsResult<_>>()?;
    let before = crate::painless::statements();
    for h in hits {
        crate::util::in_time();
        let src = match h.get("_source") {
            // (a source passed through unparsed: see `util::raw_mark`)
            Some(J::String(t)) if t.starts_with(crate::util::raw_mark()) => {
                serde_json::from_str(&t[crate::util::raw_mark().len()..]).unwrap_or(J::Null)
            }
            Some(v) => v.clone(),
            None => J::Null,
        };
        let mapping = h["_index"].as_str().and_then(mapping_of);
        let empty = Mapping::default();
        let mapping = mapping.as_deref().unwrap_or(&empty);
        for (rf, c) in req.fields.iter().zip(&compiled) {
            let vals = rf.values(c, &src, mapping)?;
            if crate::painless::statements() - before > MAX_STATEMENTS {
                return Err(EsError::illegal(format!(
                    "the scripts of the runtime fields of the hits take more than [{MAX_STATEMENTS}] statements: ask for fewer hits or fields"
                )));
            }
            if vals.is_empty() {
                continue;
            }
            if let Some(o) = h.as_object_mut() {
                let f = o.entry("fields").or_insert_with(|| J::Object(Map::new()));
                if let Some(f) = f.as_object_mut() {
                    f.insert(rf.name.clone(), J::Array(vals));
                }
            }
        }
        if !keep_source {
            if let Some(o) = h.as_object_mut() {
                o.remove("_source");
            }
        }
    }
    Ok(())
}

/// Takes the `_source` out of all hits.
pub fn drop_sources(out: &mut J) {
    let hits = out.pointer_mut("/hits/hits").and_then(|h| h.as_array_mut());
    for o in hits.into_iter().flatten().filter_map(|h| h.as_object_mut()) {
        o.remove("_source");
    }
}

/// What a script takes of a document: the fields it reads as `doc['f']` (`None`: it may read any), and whether it can
/// see `_source`.
fn reads(script: &J) -> (Option<Vec<String>>, bool) {
    let src = script.as_str().or_else(|| script["source"].as_str());
    let Some(src) = src else { return (None, true) };
    let mut out = Vec::new();
    let mut rest = src;
    let word = |c: char| c.is_alphanumeric() || c == '_';
    let mut all = false;
    while let Some(at) = rest.find("doc") {
        let before = rest[..at].chars().next_back();
        rest = &rest[at + 3..];
        if before.is_some_and(word) || rest.chars().next().is_some_and(word) {
            continue;
        }
        let name = rest.trim_start().strip_prefix('[').and_then(|r| {
            let r = r.trim_start();
            let q = r.chars().next().filter(|c| matches!(c, '\'' | '"'))?;
            let (name, after) = r[1..].split_once(q)?;
            (!name.contains('\\') && after.trim_start().starts_with(']')).then(|| name.to_string())
        });
        match name {
            Some(n) => out.push(n),
            None => all = true,
        }
    }
    (
        (!all).then_some(out),
        src.contains("source") || src.replace("params.", "").replace("params[", "").contains("params"),
    )
}

#[test]
fn a_script_gets_what_it_reads() {
    let r = |s: &str| reads(&J::String(s.into()));
    assert_eq!(
        r("emit(doc['a.b'].value + doc[\"c\"].value)"),
        (Some(vec!["a.b".into(), "c".into()]), false)
    );
    assert_eq!(r("emit(doc[params.f].value)"), (None, false));
    assert_eq!(r("def d = doc; emit(d['a'].value)").0, None);
    assert_eq!(r("emit(params._source.a)"), (Some(vec![]), true));
    assert!(r("def p = params; emit(p.x)").1);
}
