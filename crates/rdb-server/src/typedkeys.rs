//! `typed_keys=true`: the names of aggregations and suggestions in an answer begin with what they are (`sterms#colors`).
//! Clients that read an answer into types of their own, as the Java client of Elasticsearch does, ask for it.
use crate::index::Index;
use crate::mapping::FType;
use serde_json::{Map, Value as J};
use std::sync::Arc;

/// How the keys of a bucket aggregation over a field are read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Keys {
    Text,
    Whole,
    Decimal,
}

/// The aggregations and suggestions of a request that wants its names typed, as the request has them.
pub(crate) struct Typed {
    aggs: J,
    suggest: J,
    runtime: J,
}

pub(crate) fn wanted(query: &[(String, String)]) -> bool {
    query.iter().any(|(k, v)| k == "typed_keys" && v != "false")
}

impl Typed {
    /// `None`: the names stay as they are.
    pub(crate) fn of(query: &[(String, String)], body: &J) -> Option<Typed> {
        wanted(query).then(|| {
            let part = |k: &str| body.get(k).cloned().unwrap_or(J::Null);
            Typed {
                aggs: body
                    .get("aggs")
                    .or(body.get("aggregations"))
                    .cloned()
                    .unwrap_or(J::Null),
                suggest: part("suggest"),
                runtime: part("runtime_mappings"),
            }
        })
    }

    /// Changes the names in the answer `out` of a search of these indices.
    pub(crate) fn put<'a>(&self, indices: impl Iterator<Item = &'a Arc<Index>>, out: &mut J) {
        if out["aggregations"].is_object() {
            return self.with_keys(indices, |keys| self.rename_all(Some(keys), out));
        }
        self.rename_all(Some(&|_: &str| None), out)
    }

    /// Runs `f` with what tells of a field of these indices how its keys are read.
    fn with_keys<'a>(&self, indices: impl Iterator<Item = &'a Arc<Index>>, f: impl FnOnce(&FieldKeys<'_>)) {
        let mut seen = std::collections::HashSet::new();
        let mappings: Vec<_> = indices.filter(|i| seen.insert(&i.uuid)).map(|i| i.mapping()).collect();
        // (asked for in each bucket, of all indices)
        let known = std::cell::RefCell::new(std::collections::HashMap::<String, Option<Keys>>::new());
        let find = |f: &str| {
            let written = self.runtime[f]["type"].as_str().map(|t| match t {
                "long" | "date" | "boolean" => Keys::Whole,
                "double" => Keys::Decimal,
                _ => Keys::Text,
            });
            written.or_else(|| {
                // (whole numbers of one index and decimals of another are decimals together)
                let of = |t: &FType| match t {
                    t if t.is_float() => Keys::Decimal,
                    FType::Date { .. } | FType::Boolean => Keys::Whole,
                    t if crate::aggs::is_number_type(t) => Keys::Whole,
                    _ => Keys::Text,
                };
                let found = mappings.iter().filter_map(|m| m.get(f)).map(|d| of(&d.ty));
                found.reduce(|a, b| if b == Keys::Decimal { b } else { a })
            })
        };
        let keys = |f: &str| {
            let had = known.borrow().get(f).copied();
            had.unwrap_or_else(|| *known.borrow_mut().entry(f.to_string()).or_insert_with(|| find(f)))
        };
        f(&keys)
    }

    /// Gives the names in `out` their types, by what `keys` says of a field; `None`: takes the types away from them.
    fn rename_all(&self, keys: Option<&FieldKeys<'_>>, out: &mut J) {
        if let Some(a) = out.get_mut("aggregations").and_then(J::as_object_mut) {
            rename(a, &self.aggs, keys, 0);
        }
        if let Some(s) = out.get_mut("suggest").and_then(J::as_object_mut) {
            let kind = |name: &str| {
                let kinds = ["term", "phrase", "completion"].into_iter();
                kinds.into_iter().find(|k| self.suggest[name].get(k).is_some())
            };
            let named = std::mem::take(s).into_iter().map(|(k, v)| match (keys, kind(&k)) {
                (Some(_), Some(t)) => (format!("{t}#{k}"), v),
                (None, _) => (plain(&k, &self.suggest).to_string(), v),
                _ => (k, v),
            });
            *s = named.collect();
        }
    }
}

/// The name without its type, where it is one of `spec` with a type.
fn plain<'n>(name: &'n str, spec: &J) -> &'n str {
    let bare = name.split_once('#').map(|x| x.1);
    bare.filter(|n| spec.get(*n).is_some()).unwrap_or(name)
}

/// For an answer that is kept: whoever asks for it says anew whether the names in it are typed. The types of the fields are
/// those at the end of the search.
pub(crate) struct Kept {
    typed: Typed,
    fields: std::collections::HashMap<String, Option<Keys>>,
    /// the names in the text that is kept are typed
    are: bool,
}

impl Kept {
    /// `None`: the answer has no such names, or its indices are not known.
    pub(crate) fn of(srv: &crate::api::Server, req: &crate::http::Request, target: Option<&str>) -> Option<Kept> {
        let body = crate::api::body_json(req).ok()?;
        let typed = Typed::of(&[("typed_keys".into(), String::new())], &body)?;
        if typed.aggs.is_null() && typed.suggest.is_null() {
            return None;
        }
        let indices = srv.cat().resolve(&crate::join::target_of(target, &body), true).ok()?;
        let mut fields = std::collections::HashMap::new();
        typed.with_keys(indices.iter(), |keys| {
            each_field(&typed.aggs, &mut |f| {
                if !fields.contains_key(f) {
                    fields.insert(f.to_string(), keys(f));
                }
            });
        });
        let are = wanted(&req.query);
        Some(Kept { typed, fields, are })
    }

    pub(crate) fn bytes(&self) -> usize {
        let of = [&self.typed.aggs, &self.typed.suggest, &self.typed.runtime];
        of.iter().map(|v| crate::util::json_heap(v)).sum::<usize>() + self.fields.len() * 64
    }

    /// The answer `text` with typed names or without; `None`: as it is.
    pub(crate) fn shown(&self, text: &str, typed: bool) -> Option<String> {
        if typed == self.are {
            return None;
        }
        let mut out: J = crate::jsonin::from_str(text).ok()?;
        let keys = |f: &str| self.fields.get(f).copied().flatten();
        self.typed.rename_all(typed.then_some(&keys), &mut out);
        String::from_utf8(crate::util_fmt::to_vec(&out)).ok()
    }
}

/// The fields of aggregations.
fn each_field(aggs: &J, f: &mut dyn FnMut(&str)) {
    match aggs {
        J::Object(o) => {
            if let Some(J::String(name)) = o.get("field") {
                f(name);
            }
            o.values().for_each(|v| each_field(v, f));
        }
        J::Array(a) => a.iter().for_each(|v| each_field(v, f)),
        _ => {}
    }
}

type FieldKeys<'a> = dyn Fn(&str) -> Option<Keys> + 'a;

/// Renames the aggregations `spec` in the object that holds them: the section of the answer, a bucket.
fn rename(at: &mut Map<String, J>, spec: &J, keys: Option<&FieldKeys<'_>>, deep: usize) {
    // (the parser of aggregations has its own, lower limit)
    let whole = spec;
    let Some(spec) = spec.as_object().filter(|s| !s.is_empty() && deep < 200) else {
        return;
    };
    crate::util::in_time();
    let named = std::mem::take(at).into_iter().map(|(name, mut v)| {
        let name = match keys {
            None => plain(&name, whole).to_string(),
            Some(_) => name,
        };
        let Some((kind, body)) = spec.get(&name).and_then(kind_of) else {
            return (name, v);
        };
        let subs = spec[&name].get("aggs").or(spec[&name].get("aggregations"));
        if let Some(subs) = subs {
            let inside = |b: &mut J| {
                if let Some(b) = b.as_object_mut() {
                    rename(b, subs, keys, deep + 1);
                }
            };
            match one_bucket(kind) {
                true => inside(&mut v),
                false => match v.get_mut("buckets") {
                    Some(J::Array(a)) => a.iter_mut().for_each(inside),
                    Some(J::Object(o)) => o.values_mut().for_each(inside),
                    _ => {}
                },
            }
        }
        match keys {
            Some(keys) => (format!("{}#{name}", shown(kind, body, keys)), v),
            None => (name, v),
        }
    });
    *at = named.collect();
}

fn kind_of(def: &J) -> Option<(&str, &J)> {
    let mut parts = def.as_object()?.iter();
    parts
        .find(|(k, _)| !matches!(k.as_str(), "aggs" | "aggregations" | "meta"))
        .map(|(k, v)| (k.as_str(), v))
}

/// Whether the result is a bucket itself, not a list of them.
fn one_bucket(kind: &str) -> bool {
    matches!(
        kind,
        "filter"
            | "global"
            | "missing"
            | "nested"
            | "reverse_nested"
            | "sampler"
            | "diversified_sampler"
            | "random_sampler"
            | "children"
            | "parent"
    )
}

/// What Elasticsearch calls the result of an aggregation. (Percentiles are those of t-digests: there are no others here.)
fn shown<'a>(kind: &'a str, body: &J, keys: &FieldKeys<'_>) -> &'a str {
    if !matches!(kind, "terms" | "rare_terms" | "significant_terms") {
        return of_no_keys(kind);
    }
    let field = body["field"].as_str();
    let of = field.and_then(keys).or(match body["value_type"].as_str() {
        // (of a field there is not, the values are those of no document: texts)
        Some("long" | "date" | "boolean") if field.is_none() => Some(Keys::Whole),
        Some("double") if field.is_none() => Some(Keys::Decimal),
        _ => None,
    });
    match kind {
        "terms" => match of {
            Some(Keys::Whole) => "lterms",
            Some(Keys::Decimal) => "dterms",
            _ => "sterms",
        },
        "rare_terms" => match of {
            Some(Keys::Whole) => "lrareterms",
            Some(_) => "srareterms",
            None => "sterms",
        },
        "significant_terms" => match of {
            Some(Keys::Whole | Keys::Decimal) => "siglterms",
            _ => "sigsterms",
        },
        other => other,
    }
}

fn of_no_keys(kind: &str) -> &str {
    match kind {
        "significant_text" => "sigsterms",
        "diversified_sampler" => "sampler",
        "percentiles" | "moving_percentiles" => "tdigest_percentiles",
        "percentile_ranks" => "tdigest_percentile_ranks",
        "cumulative_sum" | "moving_fn" | "bucket_script" | "serial_diff" | "normalize" | "avg_bucket"
        | "sum_bucket" => "simple_value",
        "cumulative_cardinality" => "simple_long_value",
        "min_bucket" | "max_bucket" => "bucket_metric_value",
        other => other,
    }
}

/// [`Typed::put`] for an answer whose fields are not those of an index: `whole` tells those with whole numbers.
pub(crate) fn put_as(aggs: &J, whole: &dyn Fn(&str) -> bool, out: &mut J) {
    let keys = |f: &str| Some(if whole(f) { Keys::Whole } else { Keys::Text });
    if let Some(a) = out.as_object_mut() {
        rename(a, aggs, Some(&keys), 0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn names_tell_what_they_name() {
        let s = crate::oracle::server();
        let call = |line: &str, body: J| {
            let (method, path) = line.split_once(' ').unwrap();
            let (path, q) = path.split_once('?').unwrap_or((path, ""));
            let q = q.split('&').filter(|x| !x.is_empty());
            let q = q.map(|kv| kv.split_once('=').unwrap_or((kv, "")));
            let q = q.map(|(k, v)| (k.to_string(), v.to_string())).collect();
            s.call(method, path, q, &body).1
        };
        let fields =
            json!({"k": {"type": "keyword"}, "n": {"type": "long"}, "f": {"type": "float"}, "t": {"type": "text"}});
        call("PUT /ty", json!({"mappings": {"properties": fields}}));
        call(
            "PUT /ty/_doc/1?refresh=true",
            json!({"k": "a", "n": 1, "f": 1.5, "t": "quick"}),
        );
        let body = json!({"size": 0, "query": {"match_all": {}},
            "suggest": {"s": {"text": "quik", "term": {"field": "t"}}},
            "aggs": {
                "k": {"terms": {"field": "k"}, "aggs": {
                    "buckets": {"filter": {"match_all": {}}, "aggs": {"n": {"terms": {"field": "n"}}}},
                    "p": {"percentiles": {"field": "n"}}}},
                "f": {"terms": {"field": "f"}},
                "none": {"terms": {"field": "none"}},
                "r": {"range": {"field": "n", "keyed": true, "ranges": [{"key": "x", "to": 5}]}, "aggs": {"m": {"max": {"field": "n"}}}},
                "b": {"max_bucket": {"buckets_path": "k>_count"}}}});
        let r = call("POST /ty/_search?typed_keys=true", body.clone());
        let a = &r["aggregations"];
        let names = |v: &J| v.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        assert_eq!(
            names(a),
            [
                "sterms#k",
                "dterms#f",
                "sterms#none",
                "range#r",
                "bucket_metric_value#b"
            ]
        );
        let bucket = &a["sterms#k"]["buckets"][0];
        assert_eq!(bucket["filter#buckets"]["lterms#n"]["buckets"][0]["key"], 1, "{r}");
        assert!(bucket["tdigest_percentiles#p"]["values"].is_object());
        assert_eq!(a["range#r"]["buckets"]["x"]["max#m"]["value"], 1.0, "{r}");
        assert_eq!(names(&r["suggest"]), ["term#s"]);
        // (nor does an answer kept for one of the two requests go to the other)
        for q in ["", "?typed_keys=false"] {
            let r = call(&format!("POST /ty/_search{q}"), body.clone());
            assert_eq!(names(&r["aggregations"]), ["k", "f", "none", "r", "b"], "{q}");
        }
        let one = r["aggregations"].clone();
        assert_eq!(call("POST /ty/_search?typed_keys=true", body)["aggregations"], one);
    }
}
