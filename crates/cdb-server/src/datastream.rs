//! Data streams: a name that writes go to and searches read from, backed by hidden indices
//! `.ds-<name>-<yyyy.MM.dd>-<generation>`. Writes go to the newest backing index and must create documents
//! that have an `@timestamp`; `_rollover` adds a backing index. A data stream is created by the first write
//! to a name an index template with `data_stream` matches, or by `PUT _data_stream/<name>`.
//!
//! The streams are kept as cluster-wide documents of the section `data_streams`:
//! `{"template", "generation", "indices": [...]}`.

use std::sync::Arc;

use serde_json::{json, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;

const SECTION: &str = "data_streams";

/// `yyyy.MM.dd` of the current day (UTC).
fn today() -> String {
    let days = (crate::util::now_ms() / 86_400_000) as i64;
    // civil date from days since 1970-01-01 (Howard Hinnant's algorithm)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}.{m:02}.{d:02}")
}

fn backing_name(name: &str, generation: u64) -> String {
    format!(".ds-{name}-{}-{generation:06}", today())
}

/// The stream of this name, if there is one.
pub fn get(srv: &Server, name: &str) -> Option<J> {
    srv.meta(SECTION).get(name).cloned()
}

/// Every stream: name → state.
pub fn all(srv: &Server) -> std::collections::BTreeMap<String, J> {
    srv.meta(SECTION)
}

fn indices_of(ds: &J) -> Vec<String> {
    ds["indices"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| x.as_str().map(String::from))
        .collect()
}

/// Creates a backing index of a stream from the stream's template, with `@timestamp` mapped as a date.
fn create_backing(srv: &Server, name: &str, index: &str) -> EsResult<Arc<Index>> {
    let mut body = srv.templates().apply(name, &J::Null);
    if !body.is_object() {
        body = json!({});
    }
    let props = body
        .as_object_mut()
        .map(|o| o.entry("mappings").or_insert_with(|| json!({})))
        .and_then(|m| m.as_object_mut())
        .map(|m| m.entry("properties").or_insert_with(|| json!({})));
    if let Some(J::Object(p)) = props {
        p.entry("@timestamp").or_insert_with(|| json!({"type": "date"}));
    }
    srv.create_index_inner(index, &body)
}

/// Creates the stream `name`; its template must exist and declare `data_stream`.
pub fn create(srv: &Server, name: &str) -> EsResult<Arc<Index>> {
    if get(srv, name).is_some() {
        return Err(EsError::new(
            400,
            "resource_already_exists_exception",
            format!("data_stream [{name}] already exists"),
        ));
    }
    let Some(template) = srv.templates().data_stream_template(name) else {
        return Err(EsError::illegal(format!(
            "no matching index template found for data stream [{name}]"
        )));
    };
    let backing = backing_name(name, 1);
    let index = create_backing(srv, name, &backing)?;
    srv.meta_put(
        SECTION,
        name,
        json!({"template": template, "generation": 1, "indices": [backing]}),
    )?;
    Ok(index)
}

/// The index a write to `name` goes to when `name` is a data stream (or would become one): `None` when it is
/// not one. Only document creation is allowed, and the document must have an `@timestamp`.
pub fn write_index(srv: &Server, name: &str, create_op: bool, source: Option<&[u8]>) -> EsResult<Option<Arc<Index>>> {
    let existing = get(srv, name);
    if existing.is_none() && (srv.cat().indices.contains_key(name) || srv.cat().aliases.contains_key(name)) {
        return Ok(None);
    }
    if existing.is_none() && srv.templates().data_stream_template(name).is_none() {
        return Ok(None);
    }
    if !create_op {
        let mut e = EsError::illegal("only write ops with an op_type of create are allowed in data streams");
        let mut c = EsError::index_not_found(name);
        c.extra.push(("excluded_ds".into(), J::String("true".into())));
        e.extra.push(("caused_by".into(), J::Object(c.cause())));
        return Err(e);
    }
    if let Some(src) = source {
        let doc: J = serde_json::from_slice(src).unwrap_or(J::Null);
        let has = doc.get("@timestamp").is_some_and(|v| !v.is_null());
        if !has {
            let why = "data stream timestamp field [@timestamp] is missing";
            // (the position is where the parser stands after the document: its end)
            let text = String::from_utf8_lossy(src);
            let line = text.trim_end().lines().count().max(1);
            let col = text.trim_end().lines().last().map_or(0, |l| l.chars().count());
            let mut e = EsError::document_parsing(format!("[{line}:{col}] failed to parse: {why}"));
            e.extra.push(("failure_store".into(), J::String("not_enabled".into())));
            e.extra
                .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
            return Err(e);
        }
    }
    let ds = match existing {
        Some(ds) => ds,
        None => match create(srv, name) {
            Ok(_) => get(srv, name).unwrap_or(J::Null),
            Err(e) if e.typ == "resource_already_exists_exception" => get(srv, name).unwrap_or(J::Null),
            Err(e) => return Err(e),
        },
    };
    let last = indices_of(&ds).pop().unwrap_or_default();
    srv.cat()
        .indices
        .get(&last)
        .cloned()
        .map(Some)
        .ok_or_else(|| EsError::index_not_found(name))
}

/// `POST <stream>/_rollover`: a new backing index becomes the write index.
pub fn rollover(srv: &Server, name: &str, dry_run: bool) -> EsResult<J> {
    let ds = get(srv, name).ok_or_else(|| EsError::index_not_found(name))?;
    let mut indices = indices_of(&ds);
    let old = indices.last().cloned().unwrap_or_default();
    let generation = ds["generation"].as_u64().unwrap_or(1) + 1;
    let new = backing_name(name, generation);
    if !dry_run {
        create_backing(srv, name, &new)?;
        indices.push(new.clone());
        let mut next = ds.clone();
        next["generation"] = json!(generation);
        next["indices"] = json!(indices);
        srv.meta_put(SECTION, name, next)?;
    }
    Ok(json!({
        "acknowledged": !dry_run, "shards_acknowledged": !dry_run, "old_index": old, "new_index": new,
        "rolled_over": !dry_run, "dry_run": dry_run, "lazy": false, "conditions": {}
    }))
}

/// `GET _data_stream[/<expr>]`.
pub fn describe(srv: &Server, expr: Option<&str>) -> EsResult<J> {
    let mut out = Vec::new();
    for (name, ds) in all(srv) {
        if let Some(e) = expr {
            if !e.split(',').any(|p| crate::util::wildcard(p, &name)) {
                continue;
            }
        }
        let indices: Vec<J> = indices_of(&ds)
            .iter()
            .map(|i| {
                let uuid = srv.cat().indices.get(i).map(|x| x.uuid.clone()).unwrap_or_default();
                json!({"index_name": i, "index_uuid": uuid, "managed_by": "Unmanaged", "prefer_ilm": true, "index_mode": "standard"})
            })
            .collect();
        out.push(json!({
            "name": name,
            "timestamp_field": {"name": "@timestamp"},
            "indices": indices,
            "generation": ds["generation"],
            "status": "GREEN",
            "template": ds["template"],
            "next_generation_managed_by": "Unmanaged",
            "prefer_ilm": true,
            "hidden": false,
            "system": false,
            "allow_custom_routing": false,
            "replicated": false,
            "rollover_on_write": false,
            "index_mode": "standard",
            "settings": {},
            "mappings": {},
            "failure_store": {"enabled": false, "rollover_on_write": true, "indices": []}
        }));
    }
    if let Some(e) = expr {
        if out.is_empty() && !e.contains('*') {
            return Err(EsError::index_not_found(e));
        }
    }
    Ok(json!({ "data_streams": out }))
}

/// `DELETE _data_stream/<expr>`: the streams and their backing indices.
pub fn delete(srv: &Server, expr: &str) -> EsResult<J> {
    let names: Vec<(String, J)> = all(srv)
        .into_iter()
        .filter(|(n, _)| expr.split(',').any(|p| crate::util::wildcard(p, n)))
        .collect();
    if names.is_empty() && !expr.contains('*') {
        return Err(EsError::index_not_found(expr));
    }
    for (name, ds) in names {
        let list = indices_of(&ds).join(",");
        if !list.is_empty() {
            srv.delete_index(&list)?;
        }
        srv.meta_delete(SECTION, &name)?;
    }
    Ok(json!({"acknowledged": true}))
}
