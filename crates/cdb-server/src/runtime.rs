//! Runtime fields of a search request (`runtime_mappings`): fields computed when the request runs, by a
//! painless script that calls `emit(value)`, or read from `_source` when the definition has no script.
//!
//! They can be queried (`term`, `terms`, `range`, `exists`, `prefix`, `wildcard`, `match`) and returned in
//! `fields`. The queries are found in the request body before it is parsed and replaced by a `__runtime`
//! query that computes the field for every document of a segment; every other use of a runtime field
//! (aggregations, sorting, other queries) is refused rather than answered as if the field were unmapped.

use std::cmp::Ordering;
use std::sync::Arc;

use serde_json::{json, Map, Value as J};

use crate::error::{EsError, EsResult};
use crate::mapping::Mapping;
use crate::painless::{Program, V};

const TYPES: &[&str] = &["keyword", "long", "double", "boolean"];
const LEAVES: &[&str] = &["term", "terms", "range", "exists", "prefix", "wildcard", "match"];

#[derive(Debug)]
pub struct RuntimeField {
    pub name: String,
    pub typ: String,
    /// the script definition (compiled where it runs: a compiled script stays on its thread)
    script: Option<J>,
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
            return Err(EsError::unsupported(format!("runtime field option [{k}]")));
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
                let mut params = params.clone();
                if let Some(p) = params.as_object_mut() {
                    p.insert("_source".into(), source.clone());
                }
                prog.run(vec![
                    ("doc", doc_values(source, mapping)),
                    ("params", V::from_json(&params)),
                    (crate::painless::EMITTED, emitted.clone()),
                ])?;
                match emitted.to_json() {
                    J::Array(a) => a,
                    _ => vec![],
                }
            }
        };
        raw.iter().filter(|v| !v.is_null()).map(|v| self.convert(v)).collect()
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
fn doc_values(source: &J, mapping: &Mapping) -> V {
    let mut doc = Map::new();
    for f in mapping.fields.values() {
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
        let boost = |x: &J| x.get("boost").and_then(|b| b.as_f64()).unwrap_or(1.0) as f32;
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
                (Pred::Any(vec![value("value")]), boost(&p))
            }
            "match" => {
                check(&["query", "boost", "_name"])?;
                (Pred::Any(vec![value("query")]), boost(&p))
            }
            "terms" => (Pred::Any(p.as_array().cloned().unwrap_or_default()), boost(body)),
            "exists" => (Pred::Exists, boost(body)),
            "range" => {
                check(&["gt", "gte", "lt", "lte", "boost", "_name"])?;
                let get = |k: &str| p.get(k).filter(|v| !v.is_null()).cloned();
                (
                    Pred::Range(Box::new([get("gt"), get("gte"), get("lt"), get("lte")])),
                    boost(&p),
                )
            }
            "prefix" => {
                check(&["value", "boost", "_name"])?;
                let v = value("value");
                let m = crate::multiterm::TermMatcher::prefix(v.as_str().unwrap_or(""), false);
                (Pred::Pattern(Box::new(m)), boost(&p))
            }
            _ => {
                check(&["value", "boost", "_name"])?;
                let v = value("value");
                let m = crate::multiterm::TermMatcher::wildcard(v.as_str().unwrap_or(""), false);
                (Pred::Pattern(Box::new(m)), boost(&p))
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
    for key in ["query", "post_filter"] {
        if let Some(q) = o.get_mut(key) {
            replace(q, &defs)?;
            if let Some(n) = mentions(q, &parsed) {
                return Err(EsError::unsupported(format!(
                    "this query on the runtime field [{n}] (supported: {})",
                    LEAVES.join(", ")
                )));
            }
        }
    }
    for key in [
        "aggs",
        "aggregations",
        "sort",
        "docvalue_fields",
        "highlight",
        "collapse",
        "script_fields",
        "rescore",
    ] {
        if let Some(n) = o.get(key).and_then(|v| mentions(v, &parsed)) {
            return Err(EsError::unsupported(format!("[{key}] on the runtime field [{n}]")));
        }
    }
    // `fields`: the runtime ones are computed after the search
    let mut wanted = Vec::new();
    if let Some(J::Array(list)) = o.get_mut("fields") {
        list.retain(|f| {
            let pat = f
                .as_str()
                .or_else(|| f.get("field").and_then(|x| x.as_str()))
                .unwrap_or("");
            let hits: Vec<&String> = parsed.iter().filter(|n| crate::util::wildcard(pat, n)).collect();
            for n in &hits {
                if !wanted.contains(*n) {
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

/// A runtime field named anywhere in `v` outside the `__runtime` queries (as a key or a string value).
fn mentions(v: &J, names: &[String]) -> Option<String> {
    match v {
        J::Object(o) => {
            if o.contains_key("__runtime") {
                return None;
            }
            o.iter().find_map(|(k, x)| {
                let base = k.split(':').next().unwrap_or(k);
                names
                    .iter()
                    .find(|n| *n == base)
                    .cloned()
                    .or_else(|| mentions(x, names))
            })
        }
        J::Array(a) => a.iter().find_map(|x| mentions(x, names)),
        J::String(s) => names.iter().find(|n| *n == s).cloned(),
        _ => None,
    }
}

/// Adds the requested runtime fields to the `fields` of every hit, computed from its `_source`; drops
/// `_source` again when the request did not want it.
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
    for h in hits {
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
