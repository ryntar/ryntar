//! What a transform is made of: reading and checking definitions, the searches they stand for, and the documents and the
//! mapping that come out of these.
use super::{invalid, CONFIG, FORMAT, PAGE, PIVOT, REQUEST, VALIDATION};
use crate::api::Server;
use crate::btree::{BTreeMap, BTreeSet};
use crate::error::{EsError, EsResult};
use crate::util::parse_duration;
use crate::util_fmt::date_string;
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};
use std::time::Duration;

// ---------------------------------------------------------------------------------------------------------
// reading

/// What the parser of Elasticsearch calls a value.
fn token(v: &J) -> &'static str {
    match v {
        J::Null => "VALUE_NULL",
        J::Bool(_) => "VALUE_BOOLEAN",
        J::Number(_) => "VALUE_NUMBER",
        J::String(_) => "VALUE_STRING",
        J::Array(_) => "START_ARRAY",
        J::Object(_) => "START_OBJECT",
    }
}

/// The body of a request, which has to be an object.
pub(super) fn object(body: &J) -> EsResult<&Map<String, J>> {
    match body {
        J::Object(o) => Ok(o),
        J::Null => Err(EsError::new(400, "parse_exception", "request body is required")),
        v => Err(EsError::x_content(format!(
            "[1:1] [{CONFIG}] Expected START_OBJECT but was: {}",
            token(v)
        ))),
    }
}

/// `field` of what `parser` reads failed to parse, for this reason; `at`: the way to it in the body.
fn failed(parser: &str, field: &str, at: &[&str], why: EsError) -> EsError {
    let mut e = EsError::because(
        400,
        "x_content_parse_exception",
        format!("[{{pos}}] [{parser}] failed to parse field [{field}]"),
        why,
    )
    .at_end(at);
    e.wrap = true;
    e
}

/// `parser` has read everything, and it does not fit together.
fn unbuilt(parser: &str, why: EsError) -> EsError {
    let reason = format!("Failed to build [{parser}] after last required field arrived");
    let mut e = EsError::because(400, "x_content_parse_exception", reason, why);
    e.wrap = true;
    e
}

fn unknown(parser: &str, field: &str, known: &[&str]) -> EsError {
    let hint = crate::query::did_you_mean_above(field, known, 0.5);
    EsError::x_content(format!("[{{pos}}] [{parser}] unknown field [{field}]{hint}")).at_key(field)
}

/// A value of the wrong type.
fn mistyped(parser: &str, field: &str, v: &J) -> EsError {
    let why = format!(
        "[{{pos}}] [{parser}] {field} doesn't support values of type: {}",
        token(v)
    );
    EsError::x_content(why).at_value(field)
}

fn text(parser: &str, field: &str, v: &J) -> EsResult<String> {
    v.as_str().map(String::from).ok_or_else(|| mistyped(parser, field, v))
}

/// A list of texts, or one text that stands for a list of one.
fn list(parser: &str, field: &str, v: &J) -> EsResult<J> {
    match v {
        J::String(_) => Ok(json!([v])),
        J::Array(a) if a.iter().all(J::is_string) => Ok(v.clone()),
        v => Err(mistyped(parser, field, v)),
    }
}

/// The texts of a list.
pub(super) fn texts(v: &J) -> Vec<&str> {
    v.as_array().into_iter().flatten().filter_map(J::as_str).collect()
}

fn required(names: &[&str]) -> EsError {
    EsError::illegal(format!("Required [{}]", names.join(", ")))
}

fn time_value(setting: &str, text: &str) -> EsResult<Duration> {
    parse_duration(text).ok_or_else(|| {
        EsError::illegal(format!(
            "failed to parse setting [{setting}] with value [{text}] as a time value: unit is missing or unrecognized"
        ))
    })
}

fn read_source(v: &J) -> EsResult<J> {
    const P: &str = "data_frame_config_source";
    let o = v.as_object().ok_or_else(|| mistyped(CONFIG, "source", v))?;
    let mut index = None;
    let mut query = None;
    let mut runtime = None;
    for (k, v) in o {
        match k.as_str() {
            "index" => index = Some(list(P, k, v)?),
            "query" => query = Some(v.as_object().map(|_| v.clone()).ok_or_else(|| mistyped(P, k, v))?),
            "runtime_mappings" => runtime = Some(v.as_object().map(|_| v.clone()).ok_or_else(|| mistyped(P, k, v))?),
            k => return Err(unknown(P, k, &["index", "query", "runtime_mappings"])),
        }
    }
    let index = index.ok_or_else(|| required(&["index"]))?;
    if texts(&index).is_empty() || texts(&index).contains(&"") {
        let why = "must specify at least one index";
        return Err(unbuilt(P, EsError::illegal(why)));
    }
    let mut out = json!({"index": index, "query": query.unwrap_or_else(|| json!({"match_all": {}}))});
    if let Some(r) = runtime.filter(|r| r.as_object().is_some_and(|r| !r.is_empty())) {
        out["runtime_mappings"] = r;
    }
    Ok(out)
}

fn read_dest(v: &J, preview: bool) -> EsResult<J> {
    const P: &str = "data_frame_config_dest";
    let o = v.as_object().ok_or_else(|| mistyped(CONFIG, "dest", v))?;
    let mut out = Map::new();
    for (k, v) in o {
        let v = match k.as_str() {
            "index" | "pipeline" => J::String(text(P, k, v)?),
            "aliases" => {
                const A: &str = "data_frame_config_dest_alias";
                let mut all = Vec::new();
                for a in v.as_array().ok_or_else(|| mistyped(P, k, v))? {
                    let a = a.as_object().ok_or_else(|| mistyped(P, k, a))?;
                    if let Some(k) = a.keys().find(|k| !matches!(k.as_str(), "alias" | "move_on_creation")) {
                        return Err(unknown(A, k, &["alias", "move_on_creation"]));
                    }
                    let name = a.get("alias").ok_or_else(|| required(&["alias"]))?;
                    let moves = a.get("move_on_creation").is_some_and(|m| *m == true || *m == "true");
                    all.push(json!({"alias": text(A, "alias", name)?, "move_on_creation": moves}));
                }
                J::Array(all)
            }
            k => return Err(unknown(P, k, &["index", "pipeline", "aliases"])),
        };
        out.insert(k.clone(), v);
    }
    match preview || out.contains_key("index") {
        true => Ok(J::Object(out)),
        false => Err(required(&["index"])),
    }
}

/// `{"time": {..}}` of `sync` and of `retention_policy`, with the fields `field` and `span`.
fn read_time(what: &str, parser: &str, span: &str, default: Option<&str>, v: &J) -> EsResult<J> {
    let absent = |name: &str| {
        EsError::new(
            400,
            "named_object_not_found_exception",
            format!("[{{pos}}] unknown field [{name}]"),
        )
        .at_end(&[what])
    };
    let o = v.as_object().ok_or_else(|| mistyped(CONFIG, what, v))?;
    let Some((k, v)) = o.iter().next() else {
        return Err(failed(what, what, &[what], absent(what)));
    };
    if k != "time" {
        return Err(failed(what, k, &[what, k], absent(k)));
    }
    let wrong = |e: EsError| failed(what, "time", &[what, "time"], e);
    let o = v.as_object().ok_or_else(|| mistyped(what, "time", v))?;
    let mut out = Map::new();
    for k in ["field", span] {
        if let Some(v) = o.get(k).filter(|v| !v.is_null()) {
            out.insert(k.into(), J::String(text(parser, k, v).map_err(wrong)?));
        }
    }
    if let Some(k) = o.keys().find(|k| *k != "field" && *k != span) {
        return Err(wrong(unknown(parser, k, &["field", span])));
    }
    if let Some(d) = default {
        out.entry(span.to_string()).or_insert_with(|| d.into());
    }
    let missing: Vec<&str> = ["field", span].into_iter().filter(|k| !out.contains_key(*k)).collect();
    if !missing.is_empty() {
        return Err(wrong(required(&missing)));
    }
    let t = out[span].as_str().unwrap_or_default();
    if span != "delay" || !matches!(t, "0" | "-1") {
        time_value(span, t).map_err(|e| wrong(failed(parser, span, &[what, "time"], e)))?;
    }
    Ok(json!({"time": out}))
}

fn read_settings(v: &J) -> EsResult<Map<String, J>> {
    const P: &str = "transform_config_settings";
    const KNOWN: [&str; 8] = [
        "max_page_search_size",
        "docs_per_second",
        "dates_as_epoch_millis",
        "align_checkpoints",
        "use_point_in_time",
        "deduce_mappings",
        "num_failure_retries",
        "unattended",
    ];
    let o = v.as_object().ok_or_else(|| mistyped(CONFIG, "settings", v))?;
    if let Some(k) = o.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        return Err(unknown(P, k, &KNOWN));
    }
    let mut out = Map::new();
    for k in KNOWN {
        let Some(v) = o.get(k).filter(|v| !v.is_null()) else {
            continue;
        };
        let number = |whole: bool| -> EsResult<J> {
            let n = match v {
                J::Number(n) => n.as_f64(),
                J::String(s) => s.trim().parse::<f64>().ok(),
                v => return Err(mistyped(P, k, v)),
            };
            let n = n.filter(|n| n.is_finite()).ok_or_else(|| {
                let why = format!("For input string: \"{}\"", v.as_str().unwrap_or_default());
                failed(P, k, &["settings"], EsError::new(400, "number_format_exception", why))
            })?;
            Ok(if whole { json!(n as i64) } else { json!(n) })
        };
        let v = match k {
            "max_page_search_size" | "num_failure_retries" => number(true)?,
            "docs_per_second" => {
                // (what is no limit is not said)
                let n = number(false)?;
                if n.as_f64().is_some_and(|n| n <= 0.0) {
                    continue;
                }
                n
            }
            _ => match v {
                J::Bool(_) => v.clone(),
                J::String(s) if s == "true" || s == "false" => J::Bool(s == "true"),
                v => return Err(mistyped(P, k, v)),
            },
        };
        out.insert(k.into(), v);
    }
    Ok(out)
}

fn read_latest(v: &J) -> EsResult<J> {
    const P: &str = "latest_config";
    let o = v.as_object().ok_or_else(|| mistyped(CONFIG, "latest", v))?;
    if let Some(k) = o.keys().find(|k| *k != "unique_key" && *k != "sort") {
        return Err(unknown(P, k, &["unique_key", "sort"]));
    }
    let missing: Vec<&str> = ["unique_key", "sort"]
        .into_iter()
        .filter(|k| !o.contains_key(*k))
        .collect();
    if !missing.is_empty() {
        return Err(required(&missing));
    }
    Ok(json!({"unique_key": list(P, "unique_key", &o["unique_key"])?, "sort": text(P, "sort", &o["sort"])?}))
}

/// The types of groups, their parsers, and the fields they know.
const GROUPS: [(&str, &str, &[&str]); 4] = [
    (
        "terms",
        "data_frame_terms_group",
        &["field", "script", "missing_bucket"],
    ),
    (
        "histogram",
        "data_frame_histogram_group",
        &["field", "script", "missing_bucket", "interval"],
    ),
    (
        "date_histogram",
        "data_frame_date_histogram_group",
        &[
            "field",
            "script",
            "missing_bucket",
            "fixed_interval",
            "calendar_interval",
            "time_zone",
            "offset",
        ],
    ),
    (
        "geotile_grid",
        "data_frame_geo_tile_group",
        &["field", "missing_bucket", "precision", "bounds"],
    ),
];

fn read_group(v: &J) -> EsResult<J> {
    let o = v.as_object().ok_or_else(|| mistyped(PIVOT, "group_by", v))?;
    let Some((kind, body)) = o.iter().next() else {
        return Err(EsError::illegal("a group needs a type"));
    };
    let Some((_, parser, known)) = GROUPS.iter().find(|(k, ..)| k == kind) else {
        return Err(EsError::illegal(format!(
            "No enum constant org.elasticsearch.xpack.core.transform.transforms.pivot.SingleGroupSource.Type.{}",
            kind.to_uppercase()
        )));
    };
    if let Some((other, _)) = o.iter().nth(1) {
        return Err(EsError::illegal(format!(
            "a group has one type, found [{kind}] and [{other}]"
        )));
    }
    let body = body.as_object().ok_or_else(|| mistyped(parser, kind, body))?;
    if let Some(k) = body.keys().find(|k| !known.contains(&k.as_str())) {
        return Err(unknown(parser, k, known));
    }
    if body.contains_key("script") {
        return Err(EsError::unsupported(format!(
            "a script in the group [{kind}] of a transform (a runtime field of the source does the same)"
        )));
    }
    if !body.get("field").is_some_and(J::is_string) {
        return Err(EsError::illegal(
            "Required one of fields [field, script], but none were specified.",
        ));
    }
    match kind.as_str() {
        "date_histogram" => {
            let which = |k: &str| body.contains_key(k);
            let found = match (which("fixed_interval"), which("calendar_interval")) {
                (false, false) => Some("none"),
                (true, true) => Some("both"),
                _ => None,
            };
            if let Some(found) = found {
                let why = format!("You must specify either fixed_interval or calendar_interval, found {found}");
                return Err(unbuilt(parser, EsError::illegal(why)));
            }
            crate::aggs::date_bucket(&J::Object(body.clone()), 0).map_err(|e| unbuilt(parser, e))?;
        }
        "histogram" if !body.get("interval").and_then(J::as_f64).is_some_and(|i| i > 0.0) => {
            let why = "[interval] must be greater than 0.";
            return Err(unbuilt(parser, EsError::illegal(why)));
        }
        _ => {}
    }
    Ok(json!({ kind: body }))
}

/// `pivot` as it is kept, and `max_page_search_size`, which was in it once.
fn read_pivot(v: &J) -> EsResult<(J, Option<J>)> {
    let o = v.as_object().ok_or_else(|| mistyped(CONFIG, "pivot", v))?;
    const KNOWN: [&str; 4] = ["group_by", "aggregations", "aggs", "max_page_search_size"];
    if let Some(k) = o.keys().find(|k| !KNOWN.contains(&k.as_str())) {
        return Err(unknown(PIVOT, k, &KNOWN));
    }
    let wrong = |field: &str, e: EsError| failed(PIVOT, field, &["pivot", field], e);
    let groups = o.get("group_by").ok_or_else(|| required(&["group_by"]))?;
    let groups = groups.as_object().ok_or_else(|| mistyped(PIVOT, "group_by", groups))?;
    if groups.is_empty() {
        let why = "Pivot transform configuration must specify at least 1 group_by";
        return Err(wrong("group_by", EsError::illegal(why)));
    }
    let mut by = Map::new();
    for (name, g) in groups {
        by.insert(name.clone(), read_group(g).map_err(|e| wrong("group_by", e))?);
    }
    let (key, aggs) = match (o.get("aggregations"), o.get("aggs")) {
        (Some(_), Some(_)) => {
            let why = "Found two aggregation definitions: [aggs] and [aggregations]";
            return Err(unbuilt(PIVOT, EsError::illegal(why)));
        }
        (Some(a), None) => ("aggregations", a),
        (None, Some(a)) => ("aggs", a),
        (None, None) => return Err(unbuilt(PIVOT, required(&["aggregations"]))),
    };
    let wrong = |e: EsError| {
        let mut e = failed(PIVOT, "aggregations", &["pivot", key], e);
        e.wrap = true;
        e
    };
    match aggs.as_object() {
        None => return Err(mistyped(PIVOT, key, aggs)),
        Some(a) if a.is_empty() => {
            let why = "Pivot transform configuration must specify at least 1 aggregation";
            return Err(wrong(EsError::illegal(why)));
        }
        Some(_) => {}
    }
    if let Some(e) = foreign_pipeline(aggs) {
        return Err(e);
    }
    crate::aggs::parse(aggs).map_err(wrong)?;
    let pivot = json!({"group_by": by, "aggregations": aggs});
    Ok((pivot, o.get("max_page_search_size").cloned()))
}

/// The definition of the transform `id` in `body`, in the order Elasticsearch shows it; `preview`: where it is only tried.
pub(super) fn read(id: &str, body: &J, preview: bool) -> EsResult<Map<String, J>> {
    let o = object(body)?;
    let wrong = |field: &str, e: EsError| match e.typ.as_str() {
        // (that a value is of the wrong type is told where it is)
        "x_content_parse_exception" if e.reason.starts_with(&format!("[{{pos}}] [{CONFIG}]")) => e,
        "illegal_argument_exception" if e.reason.starts_with("No enum constant") && field == "aggs" => e,
        _ => failed(CONFIG, field, &[field], e),
    };
    let mut parts: Map<String, J> = Map::new();
    let mut settings = Map::new();
    for (k, v) in o {
        if v.is_null() {
            continue;
        }
        let v = match k.as_str() {
            "id" => {
                let given = text(CONFIG, k, v)?;
                if given != id && !preview {
                    let why = format!(
                        "Inconsistent id; '{given}' specified in the body differs from '{id}' specified as a URL argument"
                    );
                    return Err(unbuilt(CONFIG, EsError::illegal(why)));
                }
                continue;
            }
            "version" | "create_time" | "authorization" if preview => continue,
            "version" | "create_time" => {
                let why = format!("Found [{k}], not allowed for strict parsing");
                return Err(unbuilt(CONFIG, EsError::illegal(why)));
            }
            "source" => read_source(v).map_err(|e| wrong(k, e))?,
            "dest" => read_dest(v, preview).map_err(|e| wrong(k, e))?,
            "frequency" | "description" => J::String(text(CONFIG, k, v)?),
            "sync" => read_time("sync", "data_frame_transform_pivot_sync_time", "delay", Some("60s"), v)
                .map_err(|e| wrong(k, e))?,
            "retention_policy" => read_time(
                "retention_policy",
                "transform_retention_policy_time",
                "max_age",
                None,
                v,
            )
            .map_err(|e| wrong(k, e))?,
            "latest" => read_latest(v).map_err(|e| wrong(k, e))?,
            "pivot" => {
                let (pivot, size) = read_pivot(v).map_err(|e| match e.reason.starts_with("No enum constant") {
                    true => e,
                    false => wrong(k, e),
                })?;
                let size = read_settings(&json!({ "max_page_search_size": size })).map_err(|e| wrong(k, e))?;
                if let Some(size) = size.get("max_page_search_size").cloned() {
                    settings.entry("max_page_search_size".to_string()).or_insert(size);
                }
                pivot
            }
            "settings" => {
                settings.extend(read_settings(v).map_err(|e| wrong(k, e))?);
                continue;
            }
            "_meta" if v.is_object() => v.clone(),
            "_meta" => return Err(mistyped(CONFIG, k, v)),
            k => return Err(unknown(CONFIG, k, &[])),
        };
        parts.insert(k.clone(), v);
    }
    let needed: &[&str] = if preview { &["source"] } else { &["source", "dest"] };
    let missing: Vec<&str> = needed.iter().copied().filter(|k| !parts.contains_key(*k)).collect();
    if !missing.is_empty() {
        return Err(required(&missing));
    }
    let build = |why: &str| unbuilt(CONFIG, EsError::illegal(why));
    if parts.contains_key("pivot") == parts.contains_key("latest") {
        return Err(build("Transform configuration must specify exactly 1 function"));
    }
    if parts
        .get("description")
        .and_then(J::as_str)
        .is_some_and(|d| d.chars().count() > 1000)
    {
        return Err(build("[description] must be less than 1000 characters in length."));
    }
    if let Some(f) = parts.get("frequency").and_then(J::as_str) {
        time_value("frequency", f).map_err(|e| unbuilt(CONFIG, e))?;
    }
    let mut out = Map::new();
    out.insert("id".into(), id.into());
    out.insert("version".into(), FORMAT.into());
    out.insert("create_time".into(), super::now().into());
    out.insert("stamp".into(), crate::util::uuid().into());
    for k in ["source", "dest", "frequency", "sync", "pivot", "latest", "description"] {
        if let Some(v) = parts.remove(k) {
            out.insert(k.into(), v);
        }
    }
    out.insert("settings".into(), J::Object(settings));
    for k in ["retention_policy", "_meta"] {
        if let Some(v) = parts.remove(k) {
            out.insert(k.into(), v);
        }
    }
    check_request(id, &out, preview)?;
    Ok(out)
}

/// The names of the fields a pivot makes.
fn output_names(doc: &Map<String, J>) -> Vec<&str> {
    let of = |k: &str| doc.get("pivot").and_then(|p| p[k].as_object());
    let names = of("group_by").into_iter().chain(of("aggregations"));
    names.flat_map(|o| o.keys()).map(String::as_str).collect()
}

/// How many levels the name of a field may have, as the fields of a document.
const MAX_LEVELS: usize = crate::util::MAX_KEPT_DEPTH;

/// Every name below the aggregations `v` that becomes a field of a document: those of the aggregations in them, and the
/// fields `top_metrics` reads.
fn inner_names<'a>(v: &'a J, out: &mut Vec<&'a str>) {
    for a in aggs_of(v) {
        fn below<'a>(a: &Agg<'a>, out: &mut Vec<&'a str>) {
            if a.kind == "top_metrics" {
                let metrics = &a.body["metrics"];
                let one = std::slice::from_ref(metrics);
                let all = metrics.as_array().map_or(one, |l| l);
                out.extend(all.iter().filter_map(|m| m["field"].as_str()));
            }
            for s in &a.subs {
                out.push(s.name);
                below(s, out);
            }
        }
        below(&a, out);
    }
}

/// What can be said against a definition without looking at the indices.
fn check_request(id: &str, doc: &Map<String, J>, preview: bool) -> EsResult<()> {
    let mut why: Vec<String> = Vec::new();
    let names = output_names(doc);
    let mut seen = BTreeSet::new();
    let too_deep = |n: &str| {
        // (each is an object in the one before: no index has a field so deep)
        (n.matches('.').count() >= MAX_LEVELS).then(|| {
            let shown: String = n.chars().take(100).collect();
            format!("field [{shown}...] has more than [{MAX_LEVELS}] levels")
        })
    };
    let mut deeper = Vec::new();
    if let Some(p) = doc.get("pivot") {
        ["aggregations", "aggs"]
            .iter()
            .for_each(|k| inner_names(&p[*k], &mut deeper));
    }
    why.extend(deeper.into_iter().filter_map(too_deep));
    for n in &names {
        if n.starts_with('.') {
            why.push(format!("field [{n}] must not start with '.'"));
        } else if n.ends_with('.') {
            why.push(format!("field [{n}] must not end with '.'"));
        } else if let Some(w) = too_deep(n) {
            why.push(w);
        }
        if !seen.insert(*n) {
            why.push(format!("duplicate field [{n}] detected"));
        }
    }
    let inner = |n: &str| {
        crate::util::paced(1);
        let below = format!("{n}.");
        // (in order: what begins with it comes at once)
        let after = (std::ops::Bound::Included(below.as_str()), std::ops::Bound::Unbounded);
        seen.range::<str, _>(after)
            .next()
            .is_some_and(|m| m.starts_with(&below))
    };
    why.extend(
        seen.iter()
            .filter(|n| inner(n))
            .map(|n| format!("field [{n}] cannot be both an object and a field")),
    );
    if let Some(l) = doc.get("latest") {
        let keys = texts(&l["unique_key"]);
        let mut seen = BTreeSet::new();
        if keys.is_empty() {
            why.push("latest.unique_key must be non-empty".into());
        }
        for (i, k) in keys.iter().enumerate() {
            if k.is_empty() {
                why.push(format!("latest.unique_key[{i}] element must be non-empty"));
            } else if !seen.insert(*k) {
                why.push(format!(
                    "latest.unique_key elements must be unique, found duplicate element [{k}]"
                ));
            }
        }
        if l["sort"] == "" {
            why.push("latest.sort must be non-empty".into());
        }
    }
    let settings = &doc["settings"];
    if let Some(n) = settings["max_page_search_size"]
        .as_i64()
        .filter(|n| !(10..=65536).contains(n))
    {
        why.push(format!(
            "settings.max_page_search_size [{n}] is out of range. The minimum value is 10 and the maximum is 65536"
        ));
    }
    if let Some(n) = settings["num_failure_retries"].as_i64() {
        if !(-1..=100).contains(&n) {
            why.push(format!(
                "settings.num_failure_retries [{n}] is out of range. The minimum value is -1 (infinity) and the maximum is \
                 100"
            ));
        } else if settings["unattended"] == true {
            why.push(format!(
                "settings.num_failure_retries [{n}] can not be set in unattended mode, unattended retries indefinitely"
            ));
        }
    }
    if let Some(age) = doc.get("retention_policy").and_then(|r| r["time"]["max_age"].as_str()) {
        if parse_duration(age).is_none_or(|d| d <= Duration::from_secs(60)) {
            why.push(format!(
                "retention_policy.time.max_age must be greater than 60s, found [{age}]"
            ));
        }
    }
    if let Some(dest) = doc.get("dest").and_then(|d| d["index"].as_str()) {
        if dest.is_empty() {
            why.push("dest.index must not be empty".into());
            why.push("Invalid index name [], must not be empty".into());
        } else if dest.to_lowercase() != dest {
            why.push(format!("Destination index [{dest}] must be lowercase"));
        } else if let Err(e) = crate::api::valid_index_name(dest) {
            why.push(e.reason);
        }
    }
    if !preview {
        why.extend(super::check_id(id));
        if let Some(f) = doc.get("frequency").and_then(J::as_str).and_then(parse_duration) {
            if f < Duration::from_secs(1) {
                why.push("minimum permitted [frequency] is [1s]".into());
            } else if f > Duration::from_secs(3600) {
                why.push("highest permitted [frequency] is [1h]".into());
            }
        }
    }
    invalid(REQUEST, why)
}

// ---------------------------------------------------------------------------------------------------------
// aggregations

/// What the results of an aggregation are in a document.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Out {
    /// one number, whatever the field is
    Double,
    Long,
    /// a value of the field
    Value,
    /// several numbers under fixed names
    Numbers(&'static [&'static str]),
    Percentiles,
    /// an object with the keys of the buckets
    Keys,
    Range,
    /// one bucket
    Single,
    TopMetrics,
    Centroid,
    Bounds,
    Line,
    /// what a script gives
    Script,
    /// nothing (it chooses buckets)
    Nothing,
}

const STATS: &[&str] = &["count", "min", "max", "avg", "sum"];
const EXTENDED: &[&str] = &[
    "count",
    "min",
    "max",
    "avg",
    "sum",
    "sum_of_squares",
    "variance",
    "variance_population",
    "variance_sampling",
    "std_deviation",
    "std_deviation_population",
    "std_deviation_sampling",
    "std_deviation_bounds.upper",
    "std_deviation_bounds.lower",
    "std_deviation_bounds.upper_population",
    "std_deviation_bounds.lower_population",
    "std_deviation_bounds.upper_sampling",
    "std_deviation_bounds.lower_sampling",
];
const BOXPLOT: &[&str] = &["min", "max", "q1", "q2", "q3", "lower", "upper"];

fn output(kind: &str) -> Option<Out> {
    Some(match kind {
        "avg" | "sum" | "weighted_avg" | "median_absolute_deviation" => Out::Double,
        "value_count" | "cardinality" => Out::Long,
        "min" | "max" => Out::Value,
        "stats" => Out::Numbers(STATS),
        "extended_stats" => Out::Numbers(EXTENDED),
        "boxplot" => Out::Numbers(BOXPLOT),
        "percentiles" => Out::Percentiles,
        "terms" | "rare_terms" => Out::Keys,
        "range" => Out::Range,
        "filter" | "missing" => Out::Single,
        "top_metrics" => Out::TopMetrics,
        "geo_centroid" => Out::Centroid,
        "geo_bounds" => Out::Bounds,
        "geo_line" => Out::Line,
        "scripted_metric" | "bucket_script" => Out::Script,
        "bucket_selector" => Out::Nothing,
        _ => return None,
    })
}

/// One aggregation of a definition: its name, its type, its body and those below it.
struct Agg<'a> {
    name: &'a str,
    kind: &'a str,
    body: &'a J,
    subs: Vec<Agg<'a>>,
}

fn aggs_of(v: &J) -> Vec<Agg<'_>> {
    let mut out = Vec::new();
    for (name, def) in v.as_object().into_iter().flatten() {
        let Some(def) = def.as_object() else { continue };
        let own = def
            .iter()
            .find(|(k, _)| !matches!(k.as_str(), "aggs" | "aggregations" | "meta"));
        let Some((kind, body)) = own else { continue };
        let subs = def.get("aggs").or(def.get("aggregations"));
        out.push(Agg {
            name,
            kind,
            body,
            subs: subs.map_or_else(Vec::new, aggs_of),
        });
    }
    out
}

/// The aggregations over other aggregations that transforms do not know: Elasticsearch meets them as it reads the
/// definition.
fn foreign_pipeline(aggs: &J) -> Option<EsError> {
    const PIPELINES: [&str; 13] = [
        "avg_bucket",
        "bucket_sort",
        "cumulative_cardinality",
        "cumulative_sum",
        "derivative",
        "extended_stats_bucket",
        "max_bucket",
        "min_bucket",
        "moving_fn",
        "normalize",
        "percentiles_bucket",
        "stats_bucket",
        "sum_bucket",
    ];
    let of = aggs_of(aggs).into_iter().find(|a| PIPELINES.contains(&a.kind))?;
    Some(EsError::illegal(format!(
        "No enum constant org.elasticsearch.xpack.transform.transforms.pivot.TransformAggregations.AggregationType.{}",
        of.kind.to_uppercase()
    )))
}

fn unsupported<'a>(aggs: &[Agg<'a>], out: &mut Vec<&'a str>) {
    for a in aggs {
        match output(a.kind) {
            None => out.push(a.kind),
            Some(_) => unsupported(&a.subs, out),
        }
    }
}

/// The types of the fields a transform reads, by name.
pub(super) type Types = BTreeMap<String, String>;

fn is_whole(t: &str) -> bool {
    matches!(t, "long" | "integer" | "short" | "byte" | "unsigned_long")
}

fn is_number(t: &str) -> bool {
    is_whole(t) || matches!(t, "double" | "float" | "half_float" | "scaled_float")
}

fn is_date(t: &str) -> bool {
    matches!(t, "date" | "date_nanos")
}

fn field(body: &J) -> &str {
    body["field"].as_str().unwrap_or_default()
}

fn type_of<'a>(types: &'a Types, body: &J) -> Option<&'a str> {
    types.get(field(body)).map(String::as_str)
}

/// The name of a percentile or of the end of a range in a document: `99.9` is `99_9`, and `5.0` is `5`.
fn number_name(n: f64) -> String {
    if n == n as i64 as f64 {
        return (n as i64).to_string();
    }
    let text = crate::util_fmt::java_double_string(n);
    text.strip_suffix(".0").unwrap_or(&text).replace('.', "_")
}

fn range_name(r: &J) -> String {
    match r["key"].as_str() {
        Some(k) => k.replace('.', "_"),
        None => {
            let end = |k: &str| r[k].as_f64().map_or("*".to_string(), number_name);
            format!("{}-{}", end("from"), end("to"))
        }
    }
}

/// `v` as a double.
fn double(v: &J) -> J {
    v.as_f64().map_or(J::Null, |f| json!(f))
}

/// A point on the map as GeoJSON has it.
fn corner(p: &J) -> J {
    json!([p["lon"], p["lat"]])
}

fn polygon(ring: [J; 5]) -> J {
    json!({"type": "polygon", "coordinates": [ring]})
}

/// What an aggregation gives for a document; `None`: nothing.
fn value(a: &Agg<'_>, r: &J, types: &Types) -> Option<J> {
    let below = |bucket: &J| -> J {
        let mut o = Map::new();
        for s in &a.subs {
            if let Some(v) = value(s, &bucket[s.name], types) {
                o.insert(s.name.to_string(), v);
            }
        }
        J::Object(o)
    };
    // (a bucket with nothing below it is its documents)
    let bucket = |b: &J| match a.subs.is_empty() {
        true => b["doc_count"].clone(),
        false => below(b),
    };
    Some(match output(a.kind)? {
        Out::Nothing => return None,
        Out::Double => double(&r["value"]),
        Out::Long => r["value"].clone(),
        Out::Value => match (&r["value"], type_of(types, a.body)) {
            (J::Null, _) => J::Null,
            (v, Some(t)) if is_whole(t) => match v.as_f64() {
                Some(f) if v.is_f64() && f.abs() < 9.0e18 => json!(f as i64),
                _ => v.clone(),
            },
            (v, Some(t)) if is_number(t) => double(v),
            // (in the default format of a date: the field may have another, which the destination does not know)
            (v, Some(t)) if is_date(t) => v.as_f64().map_or(J::Null, |ms| date_string(ms as i64).into()),
            (v, Some("boolean")) => J::from(if v.as_f64() == Some(0.0) { "false" } else { "true" }),
            (v, _) => r
                .get("value_as_string")
                .filter(|s| s.is_string())
                .cloned()
                .unwrap_or_else(|| double(v)),
        },
        Out::Script => r["value"].clone(),
        Out::Numbers(names) => {
            let mut o = Map::new();
            for n in names {
                let v = n.split('.').fold(r, |v, part| &v[part]);
                put(&mut o, n, double(v));
            }
            J::Object(o)
        }
        Out::Percentiles => {
            let mut o = Map::new();
            let mut one = |key: Option<f64>, v: &J| {
                if let Some(k) = key {
                    o.insert(number_name(k), double(v));
                }
            };
            match &r["values"] {
                J::Array(all) => all.iter().for_each(|p| one(p["key"].as_f64(), &p["value"])),
                J::Object(all) => all
                    .iter()
                    .filter(|(k, _)| !k.ends_with("_as_string"))
                    .for_each(|(k, v)| one(k.parse().ok(), v)),
                _ => {}
            }
            J::Object(o)
        }
        Out::Keys => {
            let mut o = Map::new();
            for b in r["buckets"].as_array().into_iter().flatten() {
                let key = b["key_as_string"].as_str().or(b["key"].as_str());
                o.insert(key.map_or_else(|| b["key"].to_string(), String::from), bucket(b));
            }
            J::Object(o)
        }
        Out::Range => {
            let mut o = Map::new();
            let mut one = |key: Option<&str>, b: &J| {
                let own = range_name(&json!({"from": b["from"], "to": b["to"]}));
                let given = a.body["ranges"].as_array().into_iter().flatten();
                let named = given.filter_map(|r| r["key"].as_str()).find(|k| Some(*k) == key);
                o.insert(named.map_or(own, |k| k.replace('.', "_")), bucket(b));
            };
            match &r["buckets"] {
                J::Object(all) => all.iter().for_each(|(k, b)| one(Some(k), b)),
                J::Array(all) => all.iter().for_each(|b| one(b["key"].as_str(), b)),
                _ => {}
            }
            J::Object(o)
        }
        Out::Single => bucket(r),
        Out::TopMetrics => {
            let mut o = Map::new();
            for (k, v) in r["top"][0]["metrics"].as_object().into_iter().flatten() {
                let v = match v {
                    J::Null | J::String(_) => v.clone(),
                    v => J::String(v.to_string()),
                };
                put(&mut o, k, v);
            }
            J::Object(o)
        }
        Out::Centroid => {
            let p = &r["location"];
            match p.is_object() {
                true => format!("{}, {}", p["lat"], p["lon"]).into(),
                false => J::Null,
            }
        }
        Out::Bounds => {
            let (a, b) = (&r["bounds"]["top_left"], &r["bounds"]["bottom_right"]);
            if !a.is_object() {
                J::Null
            } else if a == b {
                json!({"type": "point", "coordinates": corner(a)})
            } else if a["lat"] == b["lat"] || a["lon"] == b["lon"] {
                json!({"type": "linestring", "coordinates": [corner(a), corner(b)]})
            } else {
                let (c, d) = (json!([b["lon"], a["lat"]]), json!([a["lon"], b["lat"]]));
                polygon([corner(a), c, corner(b), d, corner(a)])
            }
        }
        Out::Line => match r["geometry"].is_object() {
            true => r["geometry"].clone(),
            false => J::Null,
        },
    })
}

/// Puts a value under a name whose dots are levels.
fn put(mut o: &mut Map<String, J>, mut name: &str, v: J) {
    while let Some((first, rest)) = name.split_once('.') {
        let below = o.entry(first.to_string()).or_insert_with(|| json!({}));
        let Some(below) = below.as_object_mut() else { return };
        (o, name) = (below, rest);
    }
    o.insert(name.into(), v);
}

fn typed(out: &mut Map<String, J>, name: String, t: &str) {
    // (what is above a name with dots is an object)
    for (i, _) in name.match_indices('.') {
        let above = name[..i].to_string();
        out.entry(above).or_insert_with(|| json!({"type": "object"}));
    }
    // (the factor of a scaled one is not known)
    let t = if t == "scaled_float" { "float" } else { t };
    out.insert(name, json!({ "type": t }));
}

/// The mapping of what an aggregation gives.
fn mapping_of(a: &Agg<'_>, name: String, types: &Types, out: &mut Map<String, J>) {
    let below = |name: &str, out: &mut Map<String, J>| {
        for s in &a.subs {
            mapping_of(s, format!("{name}.{}", s.name), types, out);
        }
    };
    let Some(kind) = output(a.kind) else { return };
    match kind {
        Out::Nothing | Out::Script => {}
        Out::Double => typed(out, name, "double"),
        Out::Long => typed(out, name, "long"),
        Out::Value => {
            if let Some(t) = type_of(types, a.body) {
                // (the factor of a scaled one is not known)
                typed(out, name, if t == "scaled_float" { "float" } else { t });
            }
        }
        Out::Numbers(names) => names.iter().for_each(|n| typed(out, format!("{name}.{n}"), "double")),
        Out::Percentiles => {
            let given: Option<Vec<f64>> = match &a.body["percents"] {
                J::Array(p) => Some(p.iter().filter_map(J::as_f64).collect()),
                _ => None,
            };
            for p in given.unwrap_or_else(|| vec![1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0]) {
                typed(out, format!("{name}.{}", number_name(p)), "double");
            }
        }
        Out::Keys => typed(out, name, "flattened"),
        Out::Range => {
            for r in a.body["ranges"].as_array().into_iter().flatten() {
                let name = format!("{name}.{}", range_name(r));
                match a.subs.is_empty() {
                    true => typed(out, name, "long"),
                    false => {
                        typed(out, name.clone(), "object");
                        below(&name, out);
                    }
                }
            }
        }
        Out::Single if a.subs.is_empty() => typed(out, name, "long"),
        Out::Single => {
            typed(out, name.clone(), "object");
            below(&name, out);
        }
        Out::TopMetrics => {
            let metrics = &a.body["metrics"];
            let all = metrics.as_array().map_or_else(|| vec![metrics], |a| a.iter().collect());
            for m in all {
                if let Some(t) = type_of(types, m) {
                    typed(out, format!("{name}.{}", field(m)), t);
                }
            }
        }
        Out::Centroid => typed(out, name, "geo_point"),
        Out::Bounds | Out::Line => typed(out, name, "geo_shape"),
    }
}

/// The names of the fields the aggregations read whose types matter.
fn fields_of(aggs: &[Agg<'_>], out: &mut BTreeSet<String>) {
    for a in aggs {
        match output(a.kind) {
            Some(Out::Value) => {
                out.insert(field(a.body).to_string());
            }
            Some(Out::TopMetrics) => {
                let metrics = &a.body["metrics"];
                let one = metrics.as_object().map(|_| metrics).into_iter();
                let all = metrics.as_array().into_iter().flatten().chain(one);
                out.extend(all.map(|m| field(m).to_string()));
            }
            _ => {}
        }
        fields_of(&a.subs, out);
    }
}

// ---------------------------------------------------------------------------------------------------------
// groups

/// One of the groups a document of the destination stands for: a source of a `composite`.
pub(super) struct Group<'a> {
    pub name: &'a str,
    pub kind: &'a str,
    pub body: J,
    pub field: &'a str,
    /// documents without the field are a group, too
    pub missing: bool,
}

pub(super) fn groups(doc: &J) -> Vec<Group<'_>> {
    if let Some(by) = doc["pivot"]["group_by"].as_object() {
        return by
            .iter()
            .filter_map(|(name, g)| {
                let (kind, body) = g.as_object()?.iter().next()?;
                Some(Group {
                    name,
                    kind,
                    body: body.clone(),
                    field: field(body),
                    missing: matches!(&body["missing_bucket"], J::Bool(true)) || body["missing_bucket"] == "true",
                })
            })
            .collect();
    }
    let keys = texts(&doc["latest"]["unique_key"]).into_iter();
    keys.map(|k| Group {
        name: k,
        kind: "terms",
        body: json!({"field": k, "missing_bucket": true}),
        field: k,
        missing: true,
    })
    .collect()
}

/// The `composite` over these groups.
pub(super) fn composite(groups: &[&Group<'_>], size: usize, after: &J) -> J {
    let sources: Vec<J> = groups.iter().map(|g| json!({ g.name: { g.kind: g.body } })).collect();
    let mut c = json!({"size": size, "sources": sources});
    if after.is_object() {
        c["after"] = after.clone();
    }
    c
}

/// What is computed for each group.
pub(super) fn below(doc: &J) -> J {
    match doc.get("latest") {
        Some(l) => {
            let sort = l["sort"].as_str().unwrap_or_default();
            json!({"latest": {"top_hits": {"size": 1, "sort": [{sort: {"order": "desc"}}]}}})
        }
        None => doc["pivot"]["aggregations"].clone(),
    }
}

/// The `_id` of the document of a group: the same as Elasticsearch gives it, so that a destination it began can be gone
/// on with. The values are taken in the order of their names.
pub(super) fn id_of(names: &BTreeMap<&str, &Group<'_>>, key: &J) -> String {
    use base64::Engine;
    let (mut firsts, mut all) = (Vec::new(), Vec::new());
    for (name, g) in names {
        let v = &key[*name];
        let bytes: Vec<u8> = match v {
            J::Null => b"__NULL_VALUE__".to_vec(),
            J::Bool(b) => vec![*b as u8],
            J::Number(n) => match (n.as_i64(), n.as_u64()) {
                // (the keys of a histogram are doubles)
                (Some(i), _) if g.kind != "histogram" => i.to_be_bytes().to_vec(),
                (None, Some(u)) => u.to_be_bytes().to_vec(),
                _ => n.as_f64().unwrap_or(0.0).to_be_bytes().to_vec(),
            },
            J::String(s) => s.as_bytes().to_vec(),
            v => v.to_string().into_bytes(),
        };
        if firsts.len() < 8 {
            firsts.extend(bytes.first());
        }
        all.extend(bytes);
        all.push(b'$');
    }
    let (h1, h2) = crate::hll::murmur3_128_seeded(&all, 19);
    firsts.extend(h1.to_be_bytes());
    firsts.extend(h2.to_be_bytes());
    firsts.resize(24, 0);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(firsts)
}

/// The value of a group in a document.
fn group_value(g: &Group<'_>, v: &J, types: &Types, epoch: bool) -> J {
    let date = g.kind == "date_histogram" || type_of(types, &g.body).is_some_and(is_date);
    match (g.kind, v) {
        ("geotile_grid", J::String(s)) => {
            let part = |i: usize| s.split('/').nth(i).and_then(|p| p.parse::<u32>().ok()).unwrap_or(0);
            let (n, w, s, e) = crate::geo::tile_rect(part(0).min(crate::geo::MAX_ZOOM), part(1), part(2));
            polygon([
                json!([e, s]),
                json!([w, s]),
                json!([w, n]),
                json!([e, n]),
                json!([e, s]),
            ])
        }
        (_, J::Number(ms)) if date && !epoch => ms.as_i64().map_or(v.clone(), |ms| date_string(ms).into()),
        _ => v.clone(),
    }
}

/// The document of a bucket.
pub(super) fn document(doc: &J, groups: &[Group<'_>], b: &J, types: &Types) -> J {
    if doc.get("latest").is_some() {
        return b["latest"]["hits"]["hits"][0]["_source"].clone();
    }
    let settings = &doc["settings"];
    let epoch = settings["dates_as_epoch_millis"] == true || settings["deduce_mappings"] == false;
    let mut out = Map::new();
    for g in groups {
        put(&mut out, g.name, group_value(g, &b["key"][g.name], types, epoch));
    }
    for a in aggs_of(&doc["pivot"]["aggregations"]) {
        if let Some(v) = value(&a, &b[a.name], types) {
            put(&mut out, a.name, v);
        }
    }
    // (that is no field of a document)
    out.remove("_id");
    J::Object(out)
}

// ---------------------------------------------------------------------------------------------------------
// the indices

/// The indices of the source as a part of a path.
pub(super) fn source_path(doc: &J) -> String {
    let all = texts(&doc["source"]["index"]);
    let all: Vec<String> = all
        .iter()
        .flat_map(|e| e.split(','))
        .map(crate::util::url_encode)
        .collect();
    all.join(",")
}

/// A search of the source for `query` (and that of the definition).
pub(super) fn search(srv: &Server, doc: &J, more: &[J], body: J) -> EsResult<J> {
    let mut body = body;
    let own = &doc["source"]["query"];
    body["query"] = match more.is_empty() {
        true => own.clone(),
        false => {
            let all: Vec<&J> = std::iter::once(own).chain(more).collect();
            json!({"bool": {"filter": all}})
        }
    };
    if let Some(r) = doc["source"].get("runtime_mappings") {
        body["runtime_mappings"] = r.clone();
    }
    if body.get("size").is_none() {
        body["size"] = 0.into();
    }
    let path = format!("/{}/_search", source_path(doc));
    // (an answer from some of the shards is none)
    let whole = vec![("allow_partial_search_results".to_string(), "false".to_string())];
    srv.dispatch("POST", &path, whole, &body)
}

/// The types of the fields of the source whose types matter.
pub(super) fn types(srv: &Server, doc: &J) -> EsResult<Types> {
    let mut names = BTreeSet::new();
    names.extend(groups(doc).iter().map(|g| g.field.to_string()));
    fields_of(&aggs_of(&doc["pivot"]["aggregations"]), &mut names);
    names.remove("");
    let mut out = Types::new();
    // (those the transform itself defines hide what the indices have under the name)
    for (name, def) in doc["source"]["runtime_mappings"].as_object().into_iter().flatten() {
        if names.remove(name) {
            let t = def["type"].as_str().or(def.as_str()).unwrap_or("keyword");
            out.insert(name.clone(), t.to_string());
        }
    }
    if names.is_empty() {
        return Ok(out);
    }
    let names: Vec<J> = names.into_iter().map(J::from).collect();
    let body = json!({ "fields": names });
    let path = format!("/{}/_field_caps", source_path(doc));
    let mut caps = srv.dispatch("POST", &path, vec![], &body)?;
    for (name, types) in caps["fields"].as_object_mut().into_iter().flatten() {
        let mut kinds = types.as_object().into_iter().flatten().map(|(k, _)| k.as_str());
        let kind = kinds.find(|k| *k != "unmapped");
        if let Some(t) = kind {
            // (a constant is one of an index, and the destination has more)
            let t = if t == "constant_keyword" { "keyword" } else { t };
            out.insert(name.clone(), t.to_string());
        }
    }
    Ok(out)
}

/// The fields of the destination.
fn properties(doc: &J, types: &Types) -> Map<String, J> {
    let mut out = Map::new();
    if doc.get("pivot").is_none() || doc["settings"]["deduce_mappings"] == false {
        return out;
    }
    for g in groups(doc) {
        let t = match g.kind {
            "date_histogram" => "date",
            "histogram" => "double",
            "geotile_grid" => "geo_shape",
            _ => match type_of(types, &g.body) {
                Some("scaled_float") => "double",
                t => t.unwrap_or("keyword"),
            },
        };
        typed(&mut out, g.name.to_string(), t);
    }
    for a in aggs_of(&doc["pivot"]["aggregations"]) {
        mapping_of(&a, a.name.to_string(), types, &mut out);
    }
    out
}

/// The body the destination is made with.
fn dest_body(doc: &J, types: &Types) -> J {
    json!({
        "mappings": {
            "_meta": {
                "_transform": {
                    "transform": doc["id"], "version": {"created": FORMAT}, "creation_date_in_millis": super::now()
                },
                "created_by": "transform"
            },
            "properties": properties(doc, types)
        },
        "settings": {"index": {"number_of_shards": "1", "auto_expand_replicas": "0-1"}},
        "aliases": {}
    })
}

/// Whether the transform has made the index.
pub(super) fn is_own(index: &crate::index::Index, id: &str) -> bool {
    let mapping = index.mapping.stamped().1;
    let made = mapping.meta.as_ref().map(|m| &m["_transform"]["transform"]);
    made.is_some_and(|t| *t == id)
}

/// Whether there is something of the name of the destination.
fn dest_there(srv: &Server, name: &str) -> bool {
    let cat = srv.cat();
    cat.indices.contains_key(name)
        || cat.aliases.contains_key(name)
        || cat.meta.get("data_streams").is_some_and(|d| d.contains_key(name))
}

/// Makes the index the transform writes to, unless it is there.
pub(super) fn make_dest(srv: &Server, doc: &J) -> EsResult<()> {
    let dest = doc["dest"]["index"].as_str().unwrap_or_default();
    if dest_there(srv, dest) {
        return Ok(());
    }
    let body = dest_body(doc, &types(srv, doc)?);
    let path = format!("/{}", crate::util::url_encode(dest));
    match crate::memgov::apart(|| srv.dispatch("PUT", &path, vec![], &body)) {
        Err(e) if e.typ == "resource_already_exists_exception" => return Ok(()),
        r => r?,
    };
    let done = make_aliases(srv, doc, dest);
    if done.is_err() {
        // (it is empty yet: with it the next try would take the aliases for made)
        let _ = crate::memgov::apart(|| srv.dispatch("DELETE", &path, vec![], &J::Null));
    }
    done
}

fn make_aliases(srv: &Server, doc: &J, dest: &str) -> EsResult<()> {
    let mut actions = Vec::new();
    for a in doc["dest"]["aliases"].as_array().into_iter().flatten() {
        let name = a["alias"].as_str().unwrap_or_default();
        if a["move_on_creation"] == true && srv.cat().aliases.contains_key(name) {
            actions.push(json!({"remove": {"index": "*", "alias": name}}));
        }
        actions.push(json!({"add": {"index": dest, "alias": name}}));
    }
    if !actions.is_empty() {
        let body = json!({ "actions": actions });
        crate::memgov::apart(|| srv.dispatch("POST", "/_aliases", vec![], &body))?;
    }
    Ok(())
}

#[cfg(test)]
thread_local! {
    /// how often [`operations`] asked for them on this thread
    pub(super) static ASKED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The operations each shard of the source has had, by index and shard; `None`: they are not to be had now.
pub(super) fn operations(srv: &Server, doc: &J) -> Option<BTreeMap<String, u64>> {
    #[cfg(test)]
    ASKED.with(|n| n.set(n.get() + 1));
    let mut out = BTreeMap::new();
    let all = vec![("level".to_string(), "shards".to_string())];
    let path = format!("/{}/_stats/docs", source_path(doc));
    // (numbers, not documents: whoever sees the transform may know them)
    let _all = crate::scope::enter(None);
    let v = srv.dispatch("GET", &path, all, &J::Null).ok()?;
    for (_, i) in v["indices"].as_object().into_iter().flatten() {
        let uuid = i["uuid"].as_str().unwrap_or_default();
        for (n, copies) in i["shards"].as_object().into_iter().flatten() {
            let last = copies[0]["seq_no"]["max_seq_no"].as_i64()?;
            out.insert(format!("{uuid}/{n}"), (last + 1).max(0) as u64);
        }
    }
    Some(out)
}

/// Checks a definition against the indices; `source`: that there is what it reads, and that the search works, too.
pub(super) fn check(srv: &Server, doc: &J, source: bool) -> EsResult<()> {
    let mut why = Vec::new();
    let mut bad = Vec::new();
    unsupported(&aggs_of(&doc["pivot"]["aggregations"]), &mut bad);
    why.extend(bad.iter().map(|k| format!("Unsupported aggregation type [{k}]")));
    let dest = doc["dest"]["index"].as_str();
    if source {
        let names = resolved(srv, doc, &mut why)?;
        if let Some(dest) = dest {
            let behind = |d: &str| {
                srv.cat()
                    .aliases
                    .get(d)
                    .is_some_and(|a| a.keys().any(|i| names.contains(i)))
            };
            // (also one that is not there yet: once it is made, it would be read)
            let mut later = false;
            let of = texts(&doc["source"]["index"]);
            for one in of.iter().flat_map(|e| e.split(',')) {
                later = match one.strip_prefix('-') {
                    Some(not) => later && !crate::util::named(not, dest),
                    None => later || one == "_all" || one.contains('*') && crate::util::named(one, dest),
                };
            }
            if names.contains(dest) || behind(dest) || later {
                why.push(format!(
                    "Destination index [{dest}] is included in source expression [{}]",
                    texts(&doc["source"]["index"]).join(",")
                ));
            }
        }
    }
    why.extend(no_pipeline(srv, doc));
    invalid(VALIDATION, why)?;
    if source {
        let all = groups(doc);
        let all: Vec<&Group<'_>> = all.iter().collect();
        let body = json!({"aggs": {"_transform": {"composite": composite(&all, 1, &J::Null), "aggs": below(doc)}}});
        if let Err(e) = search(srv, doc, &[], body) {
            if e.status != 400 {
                return Err(e);
            }
            let reason = "Validation Failed: 1: Failed to test query, received status: BAD_REQUEST;";
            return Err(EsError::because(400, VALIDATION, reason.into(), e));
        }
    }
    Ok(())
}

/// The indices of the source; a name that is none is told in `why`.
fn resolved(srv: &Server, doc: &J, why: &mut Vec<String>) -> EsResult<BTreeSet<String>> {
    let mut out = BTreeSet::new();
    let asked = texts(&doc["source"]["index"]);
    let all: Vec<&str> = asked.iter().flat_map(|e| e.split(',')).collect();
    // (what is left out is left out of what came before it: only the whole says that)
    if all.iter().skip(1).any(|one| one.starts_with('-')) {
        for one in all.iter().filter(|one| !one.starts_with('-') && !one.contains('*')) {
            if srv.cat().resolve(one, false).is_err() {
                why.push(format!("no such index [{one}]"));
            }
        }
        if why.is_empty() {
            let whole = all.join(",");
            let seen = crate::scope::narrow(srv, "POST", "_search", Some(&whole))?;
            let found = srv.cat().resolve(seen.as_deref().unwrap_or(&whole), false)?;
            out.extend(found.iter().map(|i| i.name.clone()));
        }
        return Ok(out);
    }
    for one in all {
        let seen = crate::scope::narrow(srv, "POST", "_search", Some(one))?;
        match srv.cat().resolve(seen.as_deref().unwrap_or(one), false) {
            Ok(all) => out.extend(all.iter().map(|i| i.name.clone())),
            Err(e) if e.typ == "index_not_found_exception" => why.push(format!("no such index [{one}]")),
            Err(e) => return Err(e),
        }
    }
    Ok(out)
}

fn no_pipeline(srv: &Server, doc: &J) -> Option<String> {
    let p = doc["dest"]["pipeline"].as_str()?;
    let missing = srv.meta_doc("pipelines", p).is_none();
    missing.then(|| format!("Pipeline with id [{p}] could not be found"))
}

// ---------------------------------------------------------------------------------------------------------
// previews

/// The first documents a transform would make, and the index it would put them in.
pub(super) fn preview(srv: &Server, doc: &J) -> EsResult<J> {
    const DOCS: usize = 100;
    let mut why = Vec::new();
    let mut bad = Vec::new();
    unsupported(&aggs_of(&doc["pivot"]["aggregations"]), &mut bad);
    why.extend(bad.iter().map(|k| format!("Unsupported aggregation type [{k}]")));
    let names = resolved(srv, doc, &mut why)?;
    why.extend(no_pipeline(srv, doc));
    invalid(VALIDATION, why)?;
    if names.is_empty() {
        let why = "Source indices have been deleted or closed.";
        return Err(EsError::new(400, "status_exception", why));
    }
    let types = types(srv, doc)?;
    let all = groups(doc);
    let by: Vec<&Group<'_>> = all.iter().collect();
    let body = json!({"aggs": {"_transform": {"composite": composite(&by, DOCS, &J::Null), "aggs": below(doc)}}});
    let mut found = search(srv, doc, &[], body)?;
    let buckets = found["aggregations"]["_transform"]["buckets"].take();
    let names: BTreeMap<&str, &Group<'_>> = all.iter().map(|g| (g.name, g)).collect();
    let mut docs = Vec::new();
    for b in buckets.as_array().into_iter().flatten() {
        docs.push((id_of(&names, &b["key"]), document(doc, &all, b, &types)));
    }
    let docs: Vec<J> = match doc["dest"]["pipeline"].as_str() {
        None => docs.into_iter().map(|(_, d)| d).collect(),
        Some(p) => {
            let dest = doc["dest"]["index"]
                .as_str()
                .unwrap_or("unused-transform-preview-index");
            let all: Vec<J> = docs
                .into_iter()
                .map(|(id, d)| json!({"_index": dest, "_id": id, "_source": d}))
                .collect();
            let path = format!("/_ingest/pipeline/{}/_simulate", crate::util::url_encode(p));
            let mut v = srv.dispatch("POST", &path, vec![], &json!({ "docs": all }))?;
            let all = v["docs"].as_array_mut().into_iter().flatten();
            all.map(|d| match d.get("doc") {
                Some(_) => d["doc"]["_source"].take(),
                None => d.take(),
            })
            .collect()
        }
    };
    Ok(json!({"preview": docs, "generated_dest_index": dest_body(doc, &types)}))
}

/// The most documents one page asks for.
pub(super) fn page_size(doc: &J) -> usize {
    doc["settings"]["max_page_search_size"]
        .as_u64()
        .map_or(PAGE, |n| n as usize)
}

/// The definition a run works with.
pub(super) type Doc = Arc<J>;
