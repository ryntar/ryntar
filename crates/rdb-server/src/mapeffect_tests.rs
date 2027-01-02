//! Every parameter Elasticsearch knows for every type of field, and one nobody knows: it is carried out, which shows in an
//! answer that is another without it, or it is refused. A parameter that is only kept has the reason beside it.
//!
//! A parameter added to the table of [`crate::mapcheck`] without a row here fails the test.
use crate::mapcheck::{COMMON, FIELDS};
use crate::oracle::server;
use crate::regress::call;
use serde_json::{json, Value as J};

enum Demand {
    /// The search answers something else than without the parameter.
    Search(J),
    /// The same of another request.
    Get(&'static str),
    /// The documents are taken or refused otherwise.
    Docs,
    /// Known in Elasticsearch, not carried out here, and said so.
    Refused,
    /// Refused by Elasticsearch as well.
    Never,
    /// Kept and printed: there is nothing an answer could show.
    Kept(&'static str),
    /// Taken, and not printed either.
    Quiet(&'static str),
}
use Demand::*;

struct Row {
    types: &'static str,
    param: &'static str,
    value: J,
    /// Parameters the field has in both cases.
    with: J,
    /// The values of the documents (`null`: those of the type).
    docs: J,
    demand: Demand,
}

fn row(types: &'static str, param: &'static str, value: J, demand: Demand) -> Row {
    Row {
        types,
        param,
        value,
        with: json!({}),
        docs: J::Null,
        demand,
    }
}

impl Row {
    fn with(mut self, with: J) -> Row {
        self.with = with;
        self
    }

    fn docs(mut self, docs: J) -> Row {
        self.docs = docs;
        self
    }
}

const COERCED: &str = "long integer short byte double float half_float scaled_float";
const NUMBERS: &str = "long integer short byte double float half_float scaled_float unsigned_long";
const NUMBER_RANGES: &str = "integer_range long_range float_range double_range";
const RANGES: &str = "integer_range long_range float_range double_range date_range ip_range";
const TEXTS: &str = "text match_only_text search_as_you_type";
/// Types that are not there at all.
const NO_TYPES: &str = "point counted_keyword";

/// Two values a field of the type takes.
fn samples(ty: &str) -> J {
    match ty {
        "text" | "match_only_text" | "search_as_you_type" | "token_count" => {
            json!(["quick brown fox", "fox fox and the brown dog"])
        }
        "keyword" | "wildcard" | "completion" => json!(["b", "a b"]),
        "constant_keyword" => json!(["b", "b"]),
        "date" | "date_nanos" => json!(["2026-01-02", "2025-01-02"]),
        "boolean" => json!([true, false]),
        "ip" => json!(["1.2.3.4", "::1"]),
        "binary" => json!(["aGk=", "aGk="]),
        "flattened" => json!([{"a": "p"}, {"a": "q", "b": {"c": "p"}}]),
        "join" => json!(["q", "q"]),
        "geo_point" => json!([[2.5, 1.5], [3, 4]]),
        "geo_shape" | "shape" => json!(["POINT (1 2)", "POINT (2 3)"]),
        "rank_feature" => json!([1, 5]),
        "rank_features" | "sparse_vector" => json!([{"a": 1}, {"a": 5}]),
        "dense_vector" => json!([[1, 2], [3, 4]]),
        "histogram" => json!([{"values": [1], "counts": [2]}, {"values": [1, 2], "counts": [2, 1]}]),
        "date_range" => json!([{"gte": "2026-01-02"}, {"gte": "2025-01-02", "lt": "2026-01-01"}]),
        "ip_range" => json!(["10.0.0.0/8", {"gte": "::1"}]),
        t if t.ends_with("_range") => json!([{"gte": 1, "lt": 5}, {"gte": 7}]),
        "version" => json!(["1.2.0", "1.10.0"]),
        "aggregate_metric_double" => json!([{"min": 1, "max": 3}, {"min": 2, "max": 9}]),
        _ => json!([3, 1]),
    }
}

/// What a type cannot be without.
fn needed(ty: &str) -> J {
    match ty {
        "scaled_float" => json!({"scaling_factor": 10}),
        "token_count" => json!({"analyzer": "standard"}),
        "join" => json!({"relations": {"q": "a"}}),
        "aggregate_metric_double" => json!({"metrics": ["min", "max"]}),
        _ => json!({}),
    }
}

fn rows() -> Vec<Row> {
    let sort = || Search(json!({"sort": ["x"]}));
    let query = |q: J| Search(json!({ "query": q }));
    let term = |v: J| Search(json!({"query": {"term": {"x": v}}}));
    let exists = || Search(json!({"query": {"exists": {"field": "x"}}}));
    let of = |option: &str| Search(json!({option: ["x"], "sort": ["_doc"]}));
    let caps = || Get("GET /p/_field_caps?fields=x");
    let count = |name: &str| Search(json!({"size": 0, "aggs": {"a": {name: {"field": "x"}}}}));
    let phrase = |t: &str| Search(json!({"query": {"match_phrase": {"x": t}}}));
    let no_dv = || json!({"doc_values": false});
    let nulls = |v: J| json!([v, null]);
    const SERIES: &str = "for indices of time series; Elasticsearch shows nothing of it in others";
    const SERVICE: &str = "it needs an inference service: see semantic_tests";
    const SPEED: &str = "a matter of speed";
    const WHOLE_SOURCE: &str = "the source is kept as it was given, whatever this says";
    vec![
        row(NO_TYPES, "*", J::Null, Refused),
        // of every type
        row("*", "meta", json!({"unit": "ms"}), caps()),
        row("*", "synthetic_source_keep", json!("all"), Kept(WHOLE_SOURCE)),
        row("*", "copy_to", json!("y"), Search(json!({"query": {"exists": {"field": "y"}}}))),
        row("*", "fields", json!({"k": {"type": "keyword"}}), Search(json!({"query": {"exists": {"field": "x.k"}}}))),
        row("flattened", "copy_to", json!("y"), Never),
        row("flattened", "fields", json!({"k": {"type": "keyword"}}), Never),
        row("binary sparse_vector dense_vector", "copy_to", json!("y"), Refused),
        row("rank_features", "fields", json!({"k": {"type": "keyword"}}), Refused),
        row("aggregate_metric_double geo_shape shape histogram sparse_vector dense_vector", "fields", json!({"k": {"type": "keyword"}}),
            Kept("they stay empty, as in Elasticsearch")),
        row("aggregate_metric_double", "copy_to", json!("y"), Docs),
        row("aggregate_metric_double", "metrics", json!(["max"]), Docs).docs(json!([{"min": 1, "max": 3}])),
        row("aggregate_metric_double", "default_metric", json!("max"), Kept("queries read the same with any other")),
        row("aggregate_metric_double", "ignore_malformed", json!(true), Docs).docs(json!([{"min": 1}])),
        row("aggregate_metric_double", "time_series_metric", json!("gauge"), Kept(SERIES)),
        // numbers, dates and the like
        row(COERCED, "coerce", json!(false), Docs).docs(json!(["1"])),
        row("geo_shape shape", "coerce", json!(true), Docs)
            .docs(json!([{"type": "Polygon", "coordinates": [[[0, 0], [0, 4], [4, 4], [4, 0]]]}])),
        row(NUMBER_RANGES, "coerce", json!(false), Docs).docs(json!([{"gte": "1"}])),
        row("date_range ip_range", "coerce", json!(false), Kept("dates and addresses are texts")),
        row("histogram", "coerce", json!(false), Kept("of forms of histograms that are not there")),
        row(NUMBERS, "doc_values", json!(false), sort()),
        row("date date_nanos boolean ip keyword", "doc_values", json!(false), sort()),
        row("geo_point", "doc_values", json!(false), of("docvalue_fields")),
        row("geo_shape shape", "doc_values", json!(false), sort()),
        row("shape", "index", json!(false), Kept("there is no query of shapes on a plane")),
        row("shape", "orientation", json!("left"), Kept("there is no query of shapes on a plane")),
        row("token_count", "doc_values", json!(false), sort()),
        row("flattened", "doc_values", json!(false), Search(json!({"sort": ["x.a"]}))),
        row(RANGES, "doc_values", json!(false), count("value_count")),
        row("text match_only_text", "doc_values", json!(true), Refused),
        row("search_as_you_type", "doc_values", json!(true), Never),
        row("binary", "doc_values", json!(true), Refused),
        row(NUMBERS, "index", json!(false), term(json!(1))).with(no_dv()),
        row("date date_nanos", "index", json!(false), term(json!("2026-01-02"))).with(no_dv()),
        row("boolean", "index", json!(false), term(json!(true))).with(no_dv()),
        row("ip", "index", json!(false), term(json!("::1"))).with(no_dv()),
        row("keyword", "index", json!(false), term(json!("b"))).with(no_dv()),
        row("token_count", "index", json!(false), term(json!(3))).with(no_dv()),
        row("flattened", "index", json!(false), Search(json!({"query": {"term": {"x.a": "p"}}}))).with(no_dv()),
        row(TEXTS, "index", json!(false), query(json!({"match": {"x": "fox"}}))),
        row("geo_point geo_shape", "index", json!(false),
            query(json!({"geo_distance": {"distance": "1km", "x": [2.5, 1.5]}}))).with(no_dv()),
        row(NUMBER_RANGES, "index", json!(false), term(json!(2))),
        row("date_range", "index", json!(false), term(json!("2026-01-02"))),
        row("ip_range", "index", json!(false), term(json!("::1"))),
        row("integer long short byte double float half_float unsigned_long date date_nanos boolean ip geo_point geo_shape shape",
            "ignore_malformed", json!(true), Docs).docs(json!(["bad"])),
        row("scaled_float", "ignore_malformed", json!(true), Docs).docs(json!(["bad"])),
        row("histogram", "ignore_malformed", json!(true), Docs).docs(json!([5])),
        row(NUMBERS, "null_value", json!(7), sort()).docs(nulls(json!(3))),
        row("date date_nanos", "null_value", json!("2020-01-01"), sort()).docs(nulls(json!("2026-01-02"))),
        row("boolean", "null_value", json!(true), sort()).docs(nulls(json!(false))),
        row("ip", "null_value", json!("1.1.1.1"), sort()).docs(nulls(json!("::1"))),
        row("keyword", "null_value", json!("none"), sort()).docs(nulls(json!("a"))),
        row("wildcard", "null_value", json!("none"), sort()).docs(nulls(json!("a"))),
        row("token_count", "null_value", json!(7), sort()).docs(nulls(json!("a b"))),
        row("geo_point", "null_value", json!([1, 2]), exists()).docs(nulls(json!([2.5, 1.5]))),
        row("rank_feature", "null_value", json!(7), exists()).docs(nulls(json!(3))),
        row("flattened", "null_value", json!("none"), Search(json!({"query": {"term": {"x.a": "none"}}})))
            .docs(json!([{"a": null}])),
        row(NUMBERS, "store", json!(true), of("stored_fields")),
        row("date date_nanos boolean ip keyword geo_point geo_shape token_count text search_as_you_type",
            "store", json!(true), of("stored_fields")),
        row(RANGES, "store", json!(true), of("stored_fields")),
        row("binary", "store", json!(true), Refused),
        row("sparse_vector", "store", json!(true), Quiet("Elasticsearch neither prints it nor answers with the values")),
        row("long double date date_nanos boolean ip keyword geo_point", "script", J::Null, exists()).docs(json!([])),
        row("long double date date_nanos boolean ip keyword geo_point", "on_script_error", json!("continue"), Docs)
            .with(json!({"script": "long a = 0; emit(1 / a)"})),
        row("geo_shape", "script", json!("emit('POINT (1 2)')"), Refused),
        row("geo_shape", "on_script_error", json!("continue"), Never),
        row(NUMBERS, "time_series_metric", json!("gauge"), Kept(SERIES)),
        row("histogram", "time_series_metric", json!("histogram"), Kept(SERIES)),
        row("geo_point", "time_series_metric", json!("position"), Kept(SERIES)),
        row("long integer short byte double float half_float unsigned_long ip keyword boolean", "time_series_dimension",
            json!(true), Kept(SERIES)),
        row("geo_point", "time_series_dimension", json!(true), Never),
        row("scaled_float", "scaling_factor", json!(100), sort()).docs(json!([1.234])),
        row("date date_nanos", "format", json!("yyyy"), Docs),
        row("date_range", "format", json!("yyyy"), Docs),
        row("date date_nanos date_range", "locale", json!("de"), Refused).with(json!({"format": "dd MMM yyyy"})),
        row("integer_range long_range float_range double_range ip_range", "format", json!("yyyy"), Never),
        row("integer_range long_range float_range double_range ip_range", "locale", json!("de"),
            Quiet("Elasticsearch takes it and does not print it")),
        row("geo_point geo_shape shape", "ignore_z_value", json!(false), Docs)
            .docs(json!([{"type": "Point", "coordinates": [1, 2, 3]}])),
        row("geo_shape", "orientation", json!("left"), query(json!({"geo_distance": {"distance": "1km", "x": [5, 5]}})))
            .docs(json!([{"type": "Polygon", "coordinates": [[[170, 0], [-170, 0], [-170, 10], [170, 10], [170, 0]]]}])),
        row("geo_shape", "tree tree_levels precision strategy distance_error_pct points_only", json!("5"), Never),
        // words
        row("text search_as_you_type", "analyzer", json!("keyword"), query(json!({"match": {"x": "fox"}}))),
        row("token_count", "analyzer", json!("keyword"), sort()),
        row("completion", "analyzer search_analyzer", json!("keyword"), Refused),
        row("text search_as_you_type", "search_analyzer", json!("keyword"), query(json!({"match": {"x": "brown fox"}}))),
        row("text search_as_you_type", "search_quote_analyzer", json!("keyword"), phrase("brown fox"))
            .with(json!({"analyzer": "standard", "search_analyzer": "standard"})),
        row("text", "eager_global_ordinals", json!(true), Kept(SPEED)),
        row("keyword flattened join", "eager_global_ordinals", json!(true), Kept(SPEED)),
        row("text", "fielddata", json!(true), sort()),
        row("text", "fielddata_frequency_filter", json!({"min": 2}), Refused),
        row("text", "index_options", json!("docs"), query(json!({"match": {"x": "fox"}}))),
        row("search_as_you_type", "index_options", json!("docs"), query(json!({"match": {"x": "fox"}}))),
        row("keyword flattened", "index_options", json!("freqs"), Refused),
        row("text", "index_phrases", json!(true), phrase("brown fox")),
        row("text", "index_prefixes", json!({}), Kept(SPEED)),
        row("text search_as_you_type", "norms", json!(false), query(json!({"match": {"x": "brown"}}))),
        row("keyword", "norms", json!(true), Refused),
        row("text", "position_increment_gap", json!(0), phrase("a b")).docs(json!([["a", "b"]])),
        row("text search_as_you_type", "similarity", json!("boolean"), query(json!({"match": {"x": "fox"}}))),
        row("keyword", "similarity", json!("boolean"), term(json!("b"))),
        row("flattened", "similarity", json!("boolean"), Kept("Elasticsearch scores the keys by BM25 all the same")),
        row("text search_as_you_type", "term_vector", json!("yes"), Kept("`_termvectors` counts a document when it is asked for")),
        row("keyword wildcard", "ignore_above", json!(1), term(json!("a b"))),
        row("flattened", "ignore_above", json!(1), Search(json!({"query": {"term": {"x.a": "long"}}})))
            .docs(json!([{"a": "long"}])),
        row("keyword", "normalizer", json!("lowercase"), term(json!("A"))).docs(json!(["A", "a"])),
        row("keyword", "split_queries_on_whitespace", json!(true), query(json!({"match": {"x": "b c"}}))),
        row("flattened", "split_queries_on_whitespace", json!(true),
            Search(json!({"query": {"match": {"x.a": "p c"}}}))),
        row("constant_keyword", "value", json!("a"), Docs),
        row("flattened", "depth_limit", json!(1), Docs),
        row("flattened", "properties", json!({"a": {"type": "keyword"}}), Refused),
        row("flattened", "time_series_dimensions", json!(["a"]), Refused),
        row("token_count", "enable_position_increments", json!(false), sort())
            .with(json!({"analyzer": "stop"})),
        row("search_as_you_type", "max_shingle_size", json!(2), query(json!({"match": {"x._3gram": "quick brown fox"}}))),
        row("completion", "contexts", json!([{"name": "c", "type": "category"}]), Refused),
        row("completion", "max_input_length", json!(2),
            Search(json!({"suggest": {"s": {"prefix": "abc", "completion": {"field": "x"}}}}))).docs(json!(["abcd"])),
        row("completion", "preserve_position_increments preserve_separators", json!(false), Refused),
        // the rest
        row("join", "relations", json!({"b": "c"}), Docs),
        row("rank_feature", "positive_score_impact", json!(false), query(json!({"rank_feature": {"field": "x"}}))),
        row("rank_features", "positive_score_impact", json!(false), query(json!({"rank_feature": {"field": "x.a"}}))),
        row("sparse_vector", "index_options", json!({"prune": false}), Kept(SPEED)),
        row("semantic_text", "inference_id search_inference_id", json!("e"), Kept(SERVICE)),
        row("semantic_text", "copy_to", json!("y"), Kept(SERVICE)),
        row("semantic_text", "fields", json!({"k": {"type": "keyword"}}), Kept(SERVICE)),
        row("semantic_text", "chunking_settings", json!({"strategy": "none"}), Kept(SERVICE)),
        row("semantic_text", "index_options", json!({"dense_vector": {"type": "flat"}}), Kept(SPEED)),
        row("semantic_text", "model_settings",
            json!({"task_type": "text_embedding", "dimensions": 4, "similarity": "cosine", "element_type": "float"}),
            Kept(SERVICE)),
        row("dense_vector", "dims", json!(3), Docs),
        row("dense_vector", "element_type", json!("byte"), Docs).docs(json!([[1.5, 2.5]])),
        row("dense_vector", "index", json!(false),
            Search(json!({"knn": {"field": "x", "query_vector": [1, 2], "k": 2, "num_candidates": 5}}))),
        row("dense_vector", "index_options", json!({"type": "flat"}), Kept(SPEED)),
        row("dense_vector", "similarity", json!("l2_norm"),
            Search(json!({"knn": {"field": "x", "query_vector": [1, 2], "k": 2, "num_candidates": 5}}))),
    ]
}

fn has(list: &str, name: &str) -> bool {
    list.split(' ').any(|x| x == name)
}

/// The mapping of the field, or the error of the request.
fn made(def: &J) -> Result<crate::api::Server, (u16, String)> {
    let s = server();
    let body = json!({"mappings": {"properties": {"x": def}}}).to_string();
    match call(&s, "PUT /p", &body) {
        (200, _) => Ok(s),
        (status, v) => Err((status, v.to_string())),
    }
}

/// What the documents and the request answer, without what differs from run to run.
fn answers(def: &J, docs: &J, demand: &Demand) -> Vec<J> {
    let s = made(def).unwrap_or_else(|e| panic!("{def}: {e:?}"));
    let mut all = Vec::new();
    let docs = docs.as_array().unwrap();
    // (a document without the field, too: a script gives it a value)
    let bodies = docs.iter().map(|d| json!({ "x": d })).chain([json!({"other": 1})]);
    for (i, d) in bodies.enumerate() {
        let (status, r) = call(&s, &format!("PUT /p/_doc/{i}"), &d.to_string());
        assert!(status < 500, "{def} {d}: {r}");
        all.push(json!(status));
    }
    call(&s, "POST /p/_refresh", "");
    let (status, mut v) = match demand {
        Search(body) => call(&s, "POST /p/_search", &body.to_string()),
        Get(what) => call(&s, what, ""),
        _ => return all,
    };
    assert!(status < 500, "{def}: {v}");
    if let Some(o) = v.as_object_mut() {
        o.remove("took");
    }
    all.push(json!([status, v]));
    all
}

fn merged(parts: [&J; 3]) -> J {
    let mut all = serde_json::Map::new();
    for p in parts {
        all.extend(p.as_object().unwrap().clone());
    }
    J::Object(all)
}

/// A script that gives a value of the type.
fn script(ty: &str) -> J {
    json!(match ty {
        "double" => "emit(1.5)",
        "boolean" => "emit(true)",
        "ip" => "emit('1.1.1.1')",
        "keyword" => "emit('a')",
        "geo_point" => "emit(1.5, 2.5)",
        _ => "emit(1)",
    })
}

/// Why the parameter is neither carried out nor refused, if so.
fn wrong(ty: &str, param: &str, row: &Row) -> Option<String> {
    let base = needed(ty);
    let mut with = row.with.clone();
    if with.get("script").is_some() && ty != "long" {
        with["script"] = json!(format!("long a = 0; long b = 1 / a; {}", script(ty).as_str().unwrap()));
    }
    let value = match param {
        "script" if row.value.is_null() => script(ty),
        _ => row.value.clone(),
    };
    let without = merged([&json!({ "type": ty }), &base, &with]);
    let def = merged([&without, &json!({ param: value }), &json!({})]);
    match (&row.demand, made(&def)) {
        (Refused, Err((400, why))) if why.contains("not supported by this server") => return None,
        (Never, Err((400, why))) if !why.contains("not supported by this server") => return None,
        (Refused | Never, Ok(_)) => return Some("is taken".into()),
        (_, Err(e)) => return Some(format!("is refused: {e:?}")),
        (_, Ok(s)) => {
            let (_, m) = call(&s, "GET /p/_mapping", "");
            let printed = m["p"]["mappings"]["properties"]["x"].get(param).is_some();
            if printed == matches!(row.demand, Quiet(_)) {
                return Some(format!("is printed otherwise: {m}"));
            }
        }
    }
    if let Kept(why) | Quiet(why) = row.demand {
        assert!(!why.is_empty());
        return None;
    }
    let docs = match &row.docs {
        J::Null => samples(ty),
        d => d.clone(),
    };
    let (a, b) = (answers(&without, &docs, &row.demand), answers(&def, &docs, &row.demand));
    if std::env::var_os("SHOW").is_some() {
        println!("{ty} {param}\n   without {}\n   with    {}", json!(a), json!(b));
    }
    (a == b).then(|| format!("changes nothing: {}", json!(a)))
}

#[test]
fn every_parameter_is_carried_out_or_refused() {
    let rows = rows();
    let mut used = vec![false; rows.len()];
    let mut bad = Vec::new();
    for (types, params) in FIELDS {
        for ty in types.split(' ') {
            if has(NO_TYPES, ty) {
                used[0] = true;
                match made(&json!({ "type": ty })) {
                    Err((400, _)) => {}
                    _ => bad.push(format!("{ty}: the type is taken")),
                }
                continue;
            }
            let all = params.split(' ').chain(COMMON.split(' '));
            for param in all.filter(|p| !p.is_empty() && *p != "type") {
                // (a row that names the type is before those of every type)
                let found = |any: bool| {
                    rows.iter()
                        .position(|r| has(r.param, param) && if any { r.types == "*" } else { has(r.types, ty) })
                };
                let Some(i) = found(false).or_else(|| found(true)) else {
                    bad.push(format!("{ty} {param}: nothing is demanded"));
                    continue;
                };
                used[i] = true;
                if let Some(why) = wrong(ty, param, &rows[i]) {
                    bad.push(format!("{ty} {param} {why}"));
                }
            }
            let (status, why) = match made(&merged([&needed(ty), &json!({"type": ty, "nonsense": 1}), &json!({})])) {
                Err(e) => e,
                Ok(_) => (200, String::new()),
            };
            if status != 400 || !why.contains("nonsense") {
                bad.push(format!("{ty}: a parameter nobody knows: {status} {why}"));
            }
        }
    }
    for (r, _) in rows.iter().zip(&used).filter(|(_, used)| !**used) {
        bad.push(format!("{} {}: a row for nothing", r.types, r.param));
    }
    assert!(bad.is_empty(), "{} of them:\n{}", bad.len(), bad.join("\n"));
}
