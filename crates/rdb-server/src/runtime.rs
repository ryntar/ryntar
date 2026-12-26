//! Runtime fields of a search request (`runtime_mappings`): fields computed when the request runs, by a
//! painless script that calls `emit(value)`, or read from `_source` when the definition has no script.
//!
//! They can be queried (`term`, `terms`, `range`, `exists`, `prefix`, `wildcard`, `match`) and returned in
//! `fields`. The queries are found in the request body before it is parsed and replaced by a `__runtime`
//! query that computes the field for every document of a segment; every other use of a runtime field
//! (other queries, highlighting, ...) is refused rather than answered as if the field were unmapped.
//! Aggregations and sorting read a column computed from `_source` for every segment (`RuntimeField::column`).

use rdb_common::sync::Arc;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::rc::Rc;

use serde_json::{json, Map, Value as J};

use crate::error::{EsError, EsResult};
use crate::index::SegState;
use crate::mapping::Mapping;
use crate::painless::context::emits;
use crate::painless::{Program, V};
use crate::query::ShardCtx;
use crate::scriptdoc::{Bound, Names, Record};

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
}

/// A compiled runtime field script, its `params` and the fields it reads.
pub struct Compiled(Option<(Rc<Program>, J, Names)>);

thread_local! {
    /// The runtime fields whose scripts are being bound: one may read another.
    static UNDER_WAY: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// A runtime field over the rows of a segment.
pub struct Rows<'a> {
    of: &'a RuntimeField,
    st: &'a SegState,
    bound: Option<Bound>,
}

impl Rows<'_> {
    /// The values of the field in a row, converted to its type.
    pub fn values(&mut self, row: u32) -> EsResult<Vec<J>> {
        let Some(bound) = &mut self.bound else {
            let src: J = serde_json::from_slice(&self.st.seg.source(row)?).unwrap_or(J::Null);
            return self.of.read_from(&src);
        };
        crate::painless::of_field(&self.of.name, None);
        let raw = crate::api::guarded_reading(|| {
            bound.go(row, 0.0)?;
            bound.emitted()
        })?;
        self.of.converted(raw)
    }
}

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
            crate::painless::parsed_for(s, emits(typ))?;
        }
        Ok(RuntimeField {
            name: name.to_string(),
            typ: typ.to_string(),
            script,
        })
    }

    pub fn compile(&self) -> EsResult<Compiled> {
        let Some(def) = &self.script else {
            return Ok(Compiled(None));
        };
        let (prog, params) = crate::painless::parsed_for(def, emits(&self.typ))?;
        let names = Names::of(prog.doc_reads(), &[&params]);
        Ok(Compiled(Some((prog, params, names))))
    }

    /// The field over the rows of a segment.
    pub fn bind<'a>(&'a self, ctx: &ShardCtx<'_>, st: &'a SegState) -> EsResult<Rows<'a>> {
        struct Out;
        impl Drop for Out {
            fn drop(&mut self) {
                UNDER_WAY.with_borrow_mut(Vec::pop);
            }
        }
        let path = UNDER_WAY.with_borrow_mut(|l| {
            l.push(self.name.clone());
            l[..l.len() - 1].contains(&self.name).then(|| l.join(" -> "))
        });
        let _out = Out;
        if let Some(path) = path {
            return Err(EsError::illegal(format!(
                "Cyclic dependency detected while resolving runtime fields: {path}"
            )));
        }
        let bound = match self.compile()?.0 {
            None => None,
            Some((prog, params, names)) => {
                let params = V::params(&params);
                Some(Bound::new(prog, params, &names, ctx, st, false)?)
            }
        };
        Ok(Rows { of: self, st, bound })
    }

    /// The values of the field in a document of an index, converted to its type.
    pub fn values(&self, compiled: &Compiled, source: &J, mapping: &Mapping, index: &str) -> EsResult<Vec<J>> {
        let Some((prog, params, names)) = &compiled.0 else {
            return self.read_from(source);
        };
        let emitted = V::list(vec![]);
        let params = V::params(params);
        if let (V::Map(p), true) = (&params, prog.source().contains("_source")) {
            p.borrow_mut().insert("_source", V::from_json(source));
        }
        crate::painless::of_field(&self.name, None);
        prog.run(vec![
            ("doc", V::doc(Record::read(names, source, mapping, index))),
            ("params", params),
            (crate::painless::EMITTED, emitted.clone()),
        ])?;
        match emitted {
            V::List(l) => self.converted(l.take()),
            _ => Ok(Vec::new()),
        }
    }

    fn converted(&self, raw: Vec<V>) -> EsResult<Vec<J>> {
        let raw = raw.iter().map(V::json).filter(|v| !v.is_null());
        Ok(self.sorted(raw.map(|v| self.convert(&v)).collect::<EsResult<_>>()?))
    }

    /// The values of a field without a script: those of the document. (What it has there need not be of the type: such a
    /// value is passed over.)
    fn read_from(&self, source: &J) -> EsResult<Vec<J>> {
        let mut raw = Vec::new();
        collect(source, &self.name, &mut raw);
        if raw.len() > MAX_VALUES {
            return Err(EsError::illegal(format!(
                "Runtime field [{}] is emitting [{}] values while the maximum number of values allowed is [{MAX_VALUES}]",
                self.name,
                raw.len()
            )));
        }
        let given = raw.iter().filter(|v| !v.is_null());
        Ok(self.sorted(given.filter_map(|v| self.read(v)).collect()))
    }

    fn sorted(&self, mut out: Vec<J>) -> Vec<J> {
        out.sort_by(|a, b| match (a, b) {
            (J::String(a), J::String(b)) => a.cmp(b),
            (J::Bool(a), J::Bool(b)) => a.cmp(b),
            _ => match (a.as_i64(), b.as_i64()) {
                (Some(a), Some(b)) => a.cmp(&b),
                _ => a.as_f64().partial_cmp(&b.as_f64()).unwrap_or(Ordering::Equal),
            },
        });
        out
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
        ctx: &ShardCtx<'_>,
        st: &SegState,
    ) -> EsResult<(Arc<crate::index::Dv>, Arc<crate::index::MultiCol>)> {
        use crate::index::{Dv, MultiCol, MvData};
        let mut of = self.bind(ctx, st)?;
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
            per[row as usize] = of.values(row)?;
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
pub fn collect(v: &J, path: &str, out: &mut Vec<J>) {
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

/// What a query asks of the values of a runtime field.
#[derive(Debug)]
pub enum Pred {
    Any(Vec<J>),
    /// gt, gte, lt, lte
    Range(Box<[Option<J>; 4]>),
    Exists,
    Pattern(Box<crate::multiterm::TermMatcher>),
}

impl Pred {
    /// Reads a leaf query (`{"term": {"f": ...}}`) on the field.
    pub fn parse(kind: &str, body: &J, field: &str) -> EsResult<(Pred, f32)> {
        let p = body.get(field).cloned().unwrap_or(J::Null);
        let boost = crate::query::boost_of;
        let value = |key: &str| match &p {
            J::Object(o) => o.get(key).cloned().unwrap_or(J::Null),
            v => v.clone(),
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
                (Pred::Any(vec![value("value")]), boost(&p)?)
            }
            "match" => {
                check(&["query", "boost", "_name"])?;
                (Pred::Any(vec![value("query")]), boost(&p)?)
            }
            "terms" => (Pred::Any(p.as_array().cloned().unwrap_or_default()), boost(body)?),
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
            Pred::Any(want) => values
                .iter()
                .any(|v| want.iter().any(|w| rf.compare(v, w) == Some(Ordering::Equal))),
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

impl Requested {
    /// Runtime fields are computed from `_source`: the search reads it, and it is dropped again if it is not wanted
    /// (`false`).
    pub fn keep_source(&self, body: &mut J) -> EsResult<bool> {
        let keep = match body.get("_source") {
            None | Some(J::Bool(true)) => true,
            Some(J::Bool(false)) => false,
            Some(_) if self.fields.is_empty() => true,
            Some(_) => {
                return Err(EsError::unsupported(
                    "a [_source] filter together with runtime [fields]",
                ))
            }
        };
        if !self.fields.is_empty() {
            if let Some(o) = body.as_object_mut() {
                o.remove("_source");
            }
        }
        Ok(keep)
    }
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
    let known: std::collections::HashSet<&str> = parsed.iter().map(String::as_str).collect();
    let mut query = |q: &mut J| {
        replace(q, &defs)?;
        match mentions(q, &known) {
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
            let mut found = Default::default();
            mentioned(v, &known, &mut found);
            for n in parsed.iter().filter(|n| found.contains(n.as_str())) {
                cols.insert(n.clone(), defs[n].clone());
            }
        }
    }
    if !cols.is_empty() {
        o.insert("__runtime_cols".into(), J::Object(cols));
    }
    for key in ["docvalue_fields", "highlight", "collapse", "script_fields", "rescore"] {
        if let Some(n) = o.get(key).and_then(|v| mentions(v, &known)) {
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

/// The runtime fields named anywhere in `v`, as [`mentions`] finds one.
fn mentioned<'n>(v: &J, names: &std::collections::HashSet<&'n str>, out: &mut std::collections::HashSet<&'n str>) {
    match v {
        J::Object(o) if !o.contains_key("__runtime") => {
            for (k, x) in o {
                out.extend(names.get(k.split(':').next().unwrap_or(k)));
                mentioned(x, names, out);
            }
        }
        J::Array(a) => a.iter().for_each(|x| mentioned(x, names, out)),
        J::String(s) => out.extend(names.get(s.as_str())),
        _ => {}
    }
}

/// A runtime field named anywhere in `v` outside the `__runtime` queries (as a key or a string value).
fn mentions(v: &J, names: &std::collections::HashSet<&str>) -> Option<String> {
    match v {
        J::Object(o) => {
            if o.contains_key("__runtime") {
                return None;
            }
            o.iter().find_map(|(k, x)| {
                let base = k.split(':').next().unwrap_or(k);
                names.get(base).map(|n| n.to_string()).or_else(|| mentions(x, names))
            })
        }
        J::Array(a) => a.iter().find_map(|x| mentions(x, names)),
        J::String(s) => names.get(s.as_str()).map(|n| n.to_string()),
        _ => None,
    }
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
        let index = h["_index"].as_str().unwrap_or_default().to_string();
        let mapping = mapping_of(&index);
        let empty = Mapping::default();
        let mapping = mapping.as_deref().unwrap_or(&empty);
        for (rf, c) in req.fields.iter().zip(&compiled) {
            let vals = rf.values(c, &src, mapping, &index)?;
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
