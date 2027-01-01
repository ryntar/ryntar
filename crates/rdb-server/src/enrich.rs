//! Enrichment: the API `_enrich` and the lookups of the ingest processor `enrich`.
//!
//! A policy says which fields of some indices are given to a document that has the same value (`match`), a value within a
//! range (`range`) or a place that lies in a shape (`geo_match`). Running it copies those fields into an index of its own,
//! `.enrich-<policy>-<time>`, which the processor searches. The policy, which is a document of the cluster state, names the
//! index in use: a run that is done puts the name of its index there in one step, so that a pipeline has the old data or
//! the new, on every node, and never none.
use crate::api::{body_json, ok, Server};
use crate::btree::{BTreeMap, BTreeSet};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::util::Compiled;
use rdb_common::sync::{Arc, LazyLock, Mutex};
use serde_json::{json, Map, Value as J};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

pub(crate) const SECTION: &str = "enrich_policies";
const TYPES: [&str; 3] = ["match", "geo_match", "range"];
const RANGES: [&str; 6] = [
    "integer_range",
    "float_range",
    "long_range",
    "double_range",
    "ip_range",
    "date_range",
];
/// The types of fields that know no `index`: all others are stored in the index of a policy without being searchable.
const WITHOUT_INDEX: [&str; 14] = [
    "alias",
    "binary",
    "completion",
    "constant_keyword",
    "histogram",
    "join",
    "nested",
    "object",
    "percolator",
    "rank_feature",
    "rank_features",
    "sparse_vector",
    "version",
    "wildcard",
];
const MAX_MATCHES: i64 = 128;

/// The name all indices of a policy begin with, which is also the alias of the one in use.
fn base(policy: &str) -> String {
    format!(".enrich-{policy}")
}

fn exception(reason: impl Into<String>) -> EsError {
    EsError::new(500, "exception", reason)
}

fn not_found(name: &str, what: &str) -> EsError {
    EsError::new(404, "resource_not_found_exception", format!("policy [{name}] {what}"))
}

fn no_index(policy: &str) -> EsError {
    EsError::illegal(format!("no enrich index exists for policy with name [{policy}]"))
}

/// `/_enrich/..`
pub fn route(srv: &Server, req: &Request, parts: &[&str]) -> EsResult<Response> {
    match (req.method.as_str(), parts) {
        ("GET", ["policy"]) => ok(listed(srv, None)),
        ("GET", ["policy", names]) => ok(listed(srv, Some(names))),
        ("PUT", ["policy", name]) => {
            put(srv, name, &body_json(req)?)?;
            ok(json!({"acknowledged": true}))
        }
        ("DELETE", ["policy", name]) => {
            delete(srv, name)?;
            ok(json!({"acknowledged": true}))
        }
        ("POST" | "PUT", ["policy", name, "_execute"]) => {
            if srv.meta_doc(SECTION, name).is_none() {
                return Err(not_found(name, "does not exist"));
            }
            if req.param("wait_for_completion") == Some("false") {
                // (whoever comes too soon hears of it now, not from the task)
                drop(Running::of(srv, name)?);
                return srv.as_task(req, ACTION, name.to_string());
            }
            execute(srv, name)?;
            ok(json!({"status": {"phase": "COMPLETE"}}))
        }
        ("GET", ["_stats"]) => ok(stats(srv)),
        (m, ["policy"] | ["policy", _] | ["policy", _, "_execute"] | ["_stats"]) => Err(EsError::new(
            405,
            "illegal_argument_exception",
            format!("Incorrect HTTP method for uri [{}] and method [{m}]", req.path),
        )),
        _ => Err(EsError::illegal(format!(
            "request [{}] contains unrecognized parameter or endpoint: not supported by this server",
            req.path
        ))),
    }
}

// ---------------------------------------------------------------------------------------------------------
// policies

/// Policies as `GET` gives them; a name that is not there is left out.
fn listed(srv: &Server, names: Option<&str>) -> J {
    let of = |(name, doc): (&String, &Arc<J>)| {
        let mut c = Map::new();
        c.insert("name".into(), name.as_str().into());
        for k in ["query", "indices", "match_field", "enrich_fields"] {
            if let Some(v) = doc.get(k) {
                crate::memgov::made(crate::util::json_heap(v), "<enrich>");
                c.insert(k.into(), v.clone());
            }
        }
        let kind = doc["type"].as_str().unwrap_or_default();
        json!({"config": {kind: c}})
    };
    let all = srv.meta(SECTION);
    let wanted: Option<BTreeSet<&str>> = names.map(|n| n.split(',').collect());
    let shown = all
        .iter()
        .filter(|(n, _)| wanted.as_ref().is_none_or(|w| w.contains(n.as_str())));
    json!({"policies": shown.map(of).collect::<Vec<J>>()})
}

fn check_name(name: &str) -> EsResult<()> {
    let why = if name.contains(['\\', '/', '*', '?', '"', '<', '>', '|', ' ', ',']) {
        "must not contain the following characters [' ','\"','*',',','/','<','>','?','\\','|']".to_string()
    } else if name.contains('#') {
        "must not contain '#'".into()
    } else if name.contains(':') {
        "must not contain ':'".into()
    } else if name.starts_with(['_', '-', '+']) {
        "must not start with '_', '-', or '+'".into()
    } else if name.len() > 255 {
        format!("index name is too long, ({} > 255)", name.len())
    } else if name == "." || name == ".." {
        "must not be '.' or '..'".into()
    } else if name.to_lowercase() != name {
        "must be lowercase".into()
    } else {
        return Ok(());
    };
    Err(EsError::illegal(format!("Invalid policy name [{name}], {why}")))
}

/// What the parser of Elasticsearch calls the beginning of a value.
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

/// The document of a policy from the body of a request: its type and what is in it.
fn read(body: &J) -> EsResult<Map<String, J>> {
    let unexpected = |line_col: Option<(u32, u32)>| {
        let mut e = EsError::parsing("unexpected token");
        if let Some((line, col)) = line_col {
            e.extra = vec![("line".into(), line.into()), ("col".into(), col.into())];
        }
        e
    };
    if body.is_null() {
        return Err(EsError::new(
            400,
            "parse_exception",
            "request body or source parameter is required",
        ));
    }
    let o = body.as_object().ok_or_else(|| unexpected(Some((1, 1))))?;
    let mut each = o.iter();
    let (kind, config) = each.next().ok_or_else(|| unexpected(Some((1, 2))))?;
    let config = config.as_object().ok_or_else(|| {
        let why = format!("[{{pos}}] [policy] Expected START_OBJECT but was: {}", token(config));
        EsError::x_content(why).at_value(kind)
    })?;
    let mut doc = Map::new();
    doc.insert("type".into(), kind.as_str().into());
    for (k, v) in config {
        let wrong = || {
            let why = format!("[{{pos}}] [policy] {k} doesn't support values of type: {}", token(v));
            EsError::x_content(why).at_value(k)
        };
        let v = match k.as_str() {
            "query" => v.is_object().then(|| v.clone()),
            "match_field" | "elasticsearch_version" => v.is_string().then(|| v.clone()),
            "indices" | "enrich_fields" => match v {
                J::String(_) => Some(json!([v])),
                // (a number is read as its text)
                J::Array(a) if a.iter().all(|x| x.is_string() || x.is_number()) => {
                    Some(a.iter().map(crate::mustache::text_of).collect::<Vec<_>>().into())
                }
                _ => None,
            },
            _ => {
                let why = format!("[{{pos}}] [policy] unknown field [{k}]");
                return Err(EsError::x_content(why).at_key(k));
            }
        };
        doc.insert(k.clone(), v.ok_or_else(wrong)?);
    }
    let missing: Vec<&str> = ["indices", "match_field", "enrich_fields"]
        .into_iter()
        .filter(|k| !doc.contains_key(*k))
        .collect();
    if !missing.is_empty() {
        return Err(EsError::illegal(format!("Required [{}]", missing.join(", "))));
    }
    if let Some((other, _)) = each.next() {
        return Err(unexpected(None).at_key(other));
    }
    doc.remove("elasticsearch_version");
    Ok(doc)
}

/// The texts of a list in the document of a policy.
fn texts<'a>(policy: &'a J, key: &str) -> Vec<&'a str> {
    let list = policy[key].as_array().into_iter().flatten();
    list.filter_map(J::as_str).collect()
}

/// An index a policy reads.
struct Source {
    name: String,
    mapping: J,
    shards: u32,
    /// it is there by its name or that of its data stream, not only through an alias, which may have a filter
    itself: bool,
}

/// The indices the policy reads, by their names, as the caller may read them.
fn sources(srv: &Server, policy: &J, closed_too: bool) -> EsResult<Vec<Source>> {
    let options = crate::ixopts::IndicesOptions {
        forbid_closed: !closed_too,
        ..crate::ixopts::IndicesOptions::STRICT
    };
    let mut out: BTreeMap<String, Source> = BTreeMap::new();
    let mut wild = false;
    for expr in texts(policy, "indices") {
        // (after a pattern a name with a minus takes away what was found)
        if let Some(not) = expr.strip_prefix('-').filter(|_| wild) {
            out.retain(|name, _| !crate::util::named(not, name));
            continue;
        }
        wild |= expr.contains('*');
        let seen = crate::scope::narrow(srv, "POST", "_search", Some(expr))?;
        let there = match expr {
            // (each is one name or one pattern: a comma is a part of it, which no index has)
            e if e.is_empty() || (e.contains(',') && !e.contains('*')) => return Err(EsError::index_not_found(e)),
            e if e.contains(',') => continue,
            _ => srv.cat().resolve_with(seen.as_deref().unwrap_or(expr), options)?,
        };
        let itself = !srv.cat().aliases.keys().any(|a| crate::util::named(expr, a));
        for index in there {
            let name = &index.name;
            if let Some(s) = out.get_mut(name) {
                s.itself |= itself;
                continue;
            }
            let path = format!("/{}/_mapping", crate::util::url_encode(name));
            let ask = || srv.dispatch("GET", &path, vec![], &J::Null);
            let mut of = crate::scope::with_names([name.clone()], ask)?;
            let mapping = of[name]["mappings"].take();
            let source = Source {
                name: name.clone(),
                mapping,
                shards: index.shards.len() as u32,
                itself,
            };
            out.insert(name.clone(), source);
        }
    }
    Ok(out.into_values().collect())
}

/// The type and the format of a field; `None`: it is not there, and need not be.
fn field_type<'a>(mapping: &'a J, field: &str, required: bool) -> EsResult<Option<(&'a str, Option<&'a str>)>> {
    let refused = |why: String| exception(format!("Could not traverse mapping to field [{field}]. {why}"));
    let mut now = mapping;
    let mut parent = String::from("root");
    // (dots at the end are nothing)
    let parts = match field.trim_end_matches('.') {
        "" if !field.is_empty() => return Ok(None),
        f => f.split('.'),
    };
    for (i, part) in parts.enumerate() {
        if let Some(t) = now["type"].as_str().filter(|t| *t != "object") {
            return Err(refused(format!(
                "The [{parent}] field must be regular object but was [{t}]."
            )));
        }
        let Some(inner) = now["properties"].as_object() else {
            if !required {
                return Ok(None);
            }
            return Err(refused(format!(
                "Expected the [{parent}] field to have sub fields but none were configured."
            )));
        };
        now = match inner.get(part) {
            Some(f) => f,
            None if !required => return Ok(None),
            None => return Err(refused(format!("Could not find the [{part}] field under [{parent}]"))),
        };
        match i {
            0 => parent = part.to_string(),
            _ => {
                parent.push('.');
                parent.push_str(part);
            }
        }
    }
    Ok(Some((now["type"].as_str().unwrap_or("object"), now["format"].as_str())))
}

/// Whether the fields of the policy are in the mapping of an index as they have to be.
fn check_mapping(name: &str, policy: &J, index: &str, mapping: &J) -> EsResult<()> {
    if !mapping["properties"].is_object() {
        return Err(exception(format!(
            "Enrich policy execution for [{name}] failed. Could not read mapping for source [{index}] included by pattern [[{}]]",
            texts(policy, "indices").join(", ")
        )));
    }
    let all = || {
        field_type(mapping, policy["match_field"].as_str().unwrap_or(""), true)?;
        for f in texts(policy, "enrich_fields") {
            field_type(mapping, f, false)?;
        }
        Ok(())
    };
    all().map_err(|cause: EsError| {
        let mut e = exception(format!(
            "Enrich policy execution for [{name}] failed while validating field mappings for index [{index}]"
        ));
        e.extra.push(("caused_by".into(), J::Object(cause.cause())));
        e.inner = Some(Box::new(cause));
        e
    })
}

fn put(srv: &Server, name: &str, body: &J) -> EsResult<()> {
    let policy = J::Object(read(body)?);
    let kind = policy["type"].as_str().unwrap_or_default();
    if policy["indices"].as_array().is_some_and(Vec::is_empty) {
        return Err(EsError::illegal(
            "indices privileges must refer to at least one index name or index name pattern",
        ));
    }
    check_name(name)?;
    if !TYPES.contains(&kind) {
        return Err(EsError::illegal(format!(
            "unsupported policy type [{kind}], supported types are [{}]",
            TYPES.join(", ")
        )));
    }
    let exists = || {
        let why = format!("policy [{name}] already exists");
        EsError::new(400, "resource_already_exists_exception", why)
    };
    if srv.meta_doc(SECTION, name).is_some() {
        return Err(exists());
    }
    for Source {
        name: index, mapping, ..
    } in sources(srv, &policy, true)?
    {
        if mapping.as_object().is_none_or(Map::is_empty) {
            return Err(EsError::illegal(format!("source index [{index}] has no mapping")));
        }
        check_mapping(name, &policy, &index, &mapping)?;
    }
    match srv.meta_replace(SECTION, name, None, Some(policy))? {
        true => Ok(()),
        false => Err(exists()),
    }
}

/// Whether a processor in this list, or in one below it, uses the policy.
fn uses(list: &J, policy: &str) -> bool {
    let mut left = vec![list];
    while let Some(v) = left.pop() {
        match v {
            J::Array(a) => left.extend(a),
            J::Object(o) => {
                if o.get("enrich").and_then(|c| c["policy_name"].as_str()) == Some(policy) {
                    return true;
                }
                // (only what is a processor, or holds some: a value may look like one)
                for (kind, cfg) in o {
                    left.extend(cfg.get("on_failure"));
                    left.extend(cfg.get("processor").filter(|_| kind == "foreach"));
                }
            }
            _ => {}
        }
    }
    false
}

fn delete(srv: &Server, name: &str) -> EsResult<()> {
    let Some(policy) = srv.meta_doc(SECTION, name) else {
        return Err(not_found(name, "not found"));
    };
    let _alone = Running::of(srv, name)?;
    let pipelines = srv.meta("pipelines");
    let of: Vec<&str> = pipelines
        .iter()
        .filter(|(_, p)| uses(&p["processors"], name) || uses(&p["on_failure"], name))
        .map(|(n, _)| n.as_str())
        .collect();
    if !of.is_empty() {
        return Err(EsError::new(
            409,
            "status_exception",
            format!(
                "Could not delete policy [{name}] because a pipeline is referencing it [{}]",
                of.join(", ")
            ),
        ));
    }
    if !srv.meta_replace(SECTION, name, Some(&policy), None)? {
        return Err(EsError::new(
            409,
            "status_exception",
            format!("policy [{name}] was changed while it was to be deleted"),
        ));
    }
    remove_indices(srv, name, |_| true);
    forget(name);
    Ok(())
}

/// Deletes the indices of the policy whose time `goes`. What cannot be deleted now goes with the next run.
fn remove_indices(srv: &Server, policy: &str, goes: impl Fn(u128) -> bool) {
    let front = format!("{}-", base(policy));
    let own = |n: &&String| {
        let time = n.strip_prefix(&front).and_then(|t| t.parse().ok());
        time.is_some_and(&goes)
    };
    let names: Vec<String> = srv.cat().indices.keys().filter(own).cloned().collect();
    for n in names {
        let _ = crate::memgov::apart(|| srv.delete_index_shared(&n));
    }
}

// ---------------------------------------------------------------------------------------------------------
// running a policy

const ACTION: &str = "policy_execution";

/// The policies this node works on now, with the node (a process may have several) and since when.
static RUNNING: LazyLock<Mutex<BTreeMap<(String, String), (u64, Instant)>>> = LazyLock::new(Default::default);

fn running() -> rdb_common::sync::MutexGuard<'static, BTreeMap<(String, String), (u64, Instant)>> {
    RUNNING.lock().unwrap_or_else(|p| p.into_inner())
}

/// A policy that nobody else runs or deletes on this node until it is dropped. (Two nodes may run it at the same time:
/// the one that ends last wins.)
struct Running((String, String));

impl Running {
    fn of(srv: &Server, policy: &str) -> EsResult<Running> {
        // (a server without a cluster is told by its own id of the cluster)
        let node = format!("{}/{}", srv.node_name_of_ids(), srv.cluster_uuid);
        let key = (node, policy.to_string());
        crate::memgov::commit();
        let mut all = running();
        if all.contains_key(&key) {
            return Err(EsError::new(
                429,
                "es_rejected_execution_exception",
                format!("Could not obtain lock because policy execution for [{policy}] is already in progress."),
            ));
        }
        all.insert(key.clone(), (crate::util::now_ms() as u64, Instant::now()));
        Ok(Running(key))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        running().remove(&self.0);
    }
}

/// An index in the making: it goes again unless it is kept.
struct Made<'a> {
    srv: &'a Server,
    name: Option<String>,
}

impl Drop for Made<'_> {
    fn drop(&mut self) {
        let Some(name) = self.name.take() else { return };
        let _firm = rdb_common::sync::Firm::new();
        let _ = crate::memgov::apart(|| self.srv.delete_index_shared(&name));
    }
}

/// The mapping of the field all indices have: its type and format, `None` when they do not agree or do not have it.
fn common(policy: &J, sources: &[Source], field: &str, required: bool) -> EsResult<Option<(String, Option<String>)>> {
    let mut types = BTreeSet::new();
    let mut formats = BTreeSet::new();
    for s in sources {
        if let Some((t, f)) = field_type(&s.mapping, field, required)? {
            types.insert(t.to_string());
            formats.extend(f.map(String::from));
        }
    }
    let list = |s: &BTreeSet<String>| s.iter().map(String::as_str).collect::<Vec<_>>().join(",");
    let indices = || texts(policy, "indices").join(",");
    if types.len() > 1 {
        return match required {
            false => Ok(None),
            true => Err(exception(format!(
                "Multiple distinct mapping types for field '{field}' - indices({})  types({})",
                indices(),
                list(&types)
            ))),
        };
    }
    if formats.len() > 1 {
        return match required {
            false => Ok(None),
            true => Err(exception(format!(
                "Multiple distinct formats specified for field '{field}' - indices({})  format entries({})",
                indices(),
                list(&formats)
            ))),
        };
    }
    Ok(types.pop_first().map(|t| (t, formats.pop_first())))
}

/// The body the index of a policy is made with.
fn index_body(name: &str, policy: &J, sources: &[Source]) -> EsResult<J> {
    let kind = policy["type"].as_str().unwrap_or_default();
    let field = policy["match_field"].as_str().unwrap_or_default();
    let Some((typ, format)) = common(policy, sources, field, true)? else {
        return Err(exception(format!(
            "Match field '{field}' doesn't have a correct mapping type for policy type '{kind}'"
        )));
    };
    let mut on = match kind {
        "match" => json!({"type": "keyword", "doc_values": false}),
        "geo_match" => json!({"type": "geo_shape"}),
        _ if RANGES.contains(&typ.as_str()) => json!({"type": typ, "doc_values": false}),
        _ => {
            return Err(exception(format!(
                "Field '{field}' has type [{typ}] which doesn't appear to be a range type"
            )))
        }
    };
    if let (Some(f), "range") = (format, kind) {
        on["format"] = f.into();
    }
    let mut fields = Map::new();
    for f in texts(policy, "enrich_fields") {
        if f == field {
            if let Some(o) = on.as_object_mut() {
                o.remove("doc_values");
            }
            continue;
        }
        if let Some((t, format)) = common(policy, sources, f, false)? {
            let mut m = Map::new();
            if !WITHOUT_INDEX.contains(&t.as_str()) {
                m.insert("index".into(), false.into());
            }
            m.insert("type".into(), t.into());
            if let Some(format) = format {
                m.insert("format".into(), format.into());
            }
            fields.insert(f.into(), m.into());
        }
    }
    fields.insert(field.into(), on);
    Ok(json!({
        "settings": {"index": {
            "number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "-1", "hidden": true, "warmer": {"enabled": false}
        }},
        "mappings": {
            "dynamic": false,
            "_meta": {
                "enrich_readme": "This index is managed by Elasticsearch and should not be modified in any way.",
                "enrich_policy_name": name, "enrich_match_field": field, "enrich_policy_type": kind
            },
            "properties": fields
        }
    }))
}

/// Makes the index of the policy anew, from what the caller may read.
fn execute(srv: &Server, name: &str) -> EsResult<()> {
    let policy = srv
        .meta_doc(SECTION, name)
        .ok_or_else(|| not_found(name, "does not exist"))?;
    let _alone = Running::of(srv, name)?;
    let sources = sources(srv, &policy, false)?;
    for Source {
        name: index, mapping, ..
    } in &sources
    {
        if mapping.as_object().is_none_or(Map::is_empty) {
            return Err(exception(format!(
                "Enrich policy execution for [{name}] failed. No mapping available on source [{index}] included in [[{}]]",
                texts(&policy, "indices").join(", ")
            )));
        }
        check_mapping(name, &policy, index, mapping)?;
    }
    let body = index_body(name, &policy, &sources)?;
    // (another run may have begun in the same millisecond, on another node)
    let mut time = crate::util::now_ms();
    while srv.cat().indices.contains_key(&format!("{}-{time}", base(name))) {
        time += 1;
    }
    let new = format!("{}-{time}", base(name));
    let index = crate::memgov::apart(|| match srv.node.get() {
        Some(n) => {
            let how = crate::cluster::Making {
                composed: true,
                ..Default::default()
            };
            crate::cluster::create_index_with(n, &new, &body, how)
        }
        None => srv.keep_index(&new, &body, true),
    })?;
    let mut made = Made {
        srv,
        name: Some(new.clone()),
    };
    let failed = |status: u16, v: &J| match status {
        0..400 => Ok(()),
        _ => Err(crate::docapi::error_of(status, v)),
    };
    let ask = |method: &str, what: &str, query: &[(&str, &str)], body: J| {
        let query = query.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let (status, v) = crate::memgov::apart(|| {
            srv.call(
                method,
                &format!("/{}/{what}", crate::util::url_encode(&new)),
                query,
                &body,
            )
        });
        failed(status, &v)
    };
    let mut fields = texts(&policy, "enrich_fields");
    fields.push(policy["match_field"].as_str().unwrap_or_default());
    let query = policy.get("query").cloned().unwrap_or_else(|| json!({"match_all": {}}));
    // (what is found first is given first: the shards one after another, as Elasticsearch reads them)
    let named: Vec<&str> = texts(&policy, "indices")
        .into_iter()
        .filter(|e| !e.contains(','))
        .collect();
    let named = named.join(",");
    for s in &sources {
        for shard in 0..s.shards {
            let whole = match s.itself {
                true => crate::scope::with_names([s.name.clone()], || {
                    crate::byquery::copy(srv, &s.name, shard, json!({"query": query, "_source": fields}), &new)
                })?,
                false => {
                    let only = json!({"terms": {"_index": [s.name]}});
                    let query = json!({"bool": {"filter": [query, only]}});
                    crate::byquery::copy(srv, &named, shard, json!({"query": query, "_source": fields}), &new)?
                }
            };
            if !whole {
                return Err(exception("Encountered bulk failures during reindex process"));
            }
        }
    }
    crate::scope::with_names([new.clone()], || {
        ask("POST", "_refresh", &[], J::Null)?;
        ask("POST", "_forcemerge", &[("max_num_segments", "1")], J::Null)?;
        let settings = json!({"index": {"auto_expand_replicas": "0-all", "blocks": {"write": true}}});
        ask("PUT", "_settings", &[], settings)
    })?;
    if srv.node.get().is_some() {
        // (a copy that is late is made all the same, and the others are searched until then)
        let wait = [("wait_for_status", "green"), ("timeout", "30s")];
        let query = wait.map(|(k, v)| (k.to_string(), v.to_string())).to_vec();
        let _ = crate::memgov::apart(|| {
            srv.call(
                "GET",
                &format!("/_cluster/health/{}", crate::util::url_encode(&new)),
                query,
                &J::Null,
            )
        });
    }
    // (a run on another node that began later may have taken it for one that was left behind, and a write made it anew)
    if srv.cat().indices.get(&new).is_none_or(|i| i.uuid != index.uuid) {
        return Err(exception(format!(
            "the index [{new}] was deleted while the policy [{name}] ran"
        )));
    }
    let mut seen = policy.clone();
    loop {
        let mut next = (*seen).clone();
        next["index"] = new.as_str().into();
        if srv.meta_replace(SECTION, name, Some(&seen), Some(next))? {
            break;
        }
        // (another run was done meanwhile: this one ends later. Another policy of this name is not the one that ran)
        let same = |a: &J| {
            ["type", "query", "indices", "match_field", "enrich_fields"]
                .iter()
                .all(|k| a.get(k) == policy.get(k))
        };
        seen = srv
            .meta_doc(SECTION, name)
            .filter(|p| same(p))
            .ok_or_else(|| not_found(name, "does not exist"))?;
        crate::memgov::check_search("<enrich>")?;
    }
    made.name = None;
    // from here on it is done, whatever becomes of the alias, which is for who looks, and of the old indices
    let alias = base(name);
    let _ = crate::scope::with_names([alias.clone(), new.clone()], || {
        let add = json!({"actions": [{"add": {"index": new, "alias": alias, "is_hidden": true}}]});
        crate::memgov::apart(|| srv.call("POST", "/_aliases", vec![], &add))
    });
    remove_indices(srv, name, |t| t < time);
    forget(name);
    Ok(())
}

// ---------------------------------------------------------------------------------------------------------
// lookups

/// What was found for the last values, up to this many bytes.
const KEPT: usize = 16 << 20;
type Found = Arc<Vec<J>>;

#[derive(Default)]
struct Cache {
    found: Compiled<Found, KEPT>,
    /// the indices of the policies (their uuids) the results are of
    of: BTreeMap<String, String>,
    /// those that were looked up before a document asked for them, and not read since
    ahead: std::collections::HashSet<String>,
}

static CACHE: LazyLock<Mutex<Cache>> = LazyLock::new(Default::default);

static HITS: AtomicU64 = AtomicU64::new(0);
static MISSES: AtomicU64 = AtomicU64::new(0);
/// (one may be for many values)
static SEARCHES: AtomicU64 = AtomicU64::new(0);
static EVICTIONS: AtomicU64 = AtomicU64::new(0);
static HIT_NANOS: AtomicU64 = AtomicU64::new(0);
static MISS_NANOS: AtomicU64 = AtomicU64::new(0);

/// As [`crate::ingest::shrink_regexes`].
pub fn shrink(bytes: usize) -> usize {
    CACHE.try_lock().map_or(0, |mut c| c.found.shrink(bytes))
}

fn cache() -> rdb_common::sync::MutexGuard<'static, Cache> {
    CACHE.lock().unwrap_or_else(|p| p.into_inner())
}

/// The results of the policy are those of an older index.
fn forget(policy: &str) {
    let mut c = cache();
    if let Some(old) = c.of.remove(policy) {
        c.found.forget(&old);
    }
}

fn since(t: Instant) -> u64 {
    t.elapsed().as_nanos() as u64
}

fn stats(srv: &Server) -> J {
    let of = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let node = srv.node_name_of_ids();
    let (count, size) = {
        let c = cache();
        (c.found.len(), c.found.bytes())
    };
    let here = format!("{node}/{}", srv.cluster_uuid);
    let running: Vec<J> = running()
        .iter()
        .filter(|((n, _), _)| *n == here)
        .enumerate()
        .map(|(i, ((_, policy), (start, since_)))| {
            json!({"name": policy, "task": {
                "node": node, "id": i, "type": "enrich", "action": ACTION, "description": policy, "start_time_in_millis": start,
                "running_time_in_nanos": since(*since_), "cancellable": false, "headers": {}
            }})
        })
        .collect();
    json!({
        "executing_policies": running,
        "coordinator_stats": [{
            "node_id": node, "queue_size": 0, "remote_requests_current": 0,
            "remote_requests_total": of(&SEARCHES), "executed_searches_total": of(&SEARCHES)
        }],
        "cache_stats": [{
            "node_id": node, "count": count, "hits": of(&HITS), "misses": of(&MISSES), "evictions": of(&EVICTIONS),
            "hits_time_in_millis": of(&HIT_NANOS) / 1_000_000, "misses_time_in_millis": of(&MISS_NANOS) / 1_000_000,
            "size_in_bytes": size
        }]
    })
}

/// The settings of a processor that say what is searched.
struct How<'a> {
    max: i64,
    relation: &'a str,
    left: bool,
}

/// `max_matches`, a number or the text of one.
fn max_matches(cfg: &J) -> Option<i64> {
    match cfg.get("max_matches") {
        None | Some(J::Null) => Some(1),
        Some(J::String(s)) => s.parse::<i32>().ok().map(i64::from),
        Some(v) => v.as_i64().filter(|n| i32::try_from(*n).is_ok()),
    }
}

/// Which way round the outline of a polygon goes: `Some(true)` for clockwise.
fn orientation(cfg: &J) -> Option<bool> {
    match cfg["orientation"].as_str().map(str::to_ascii_lowercase).as_deref() {
        None | Some("right" | "counterclockwise" | "ccw") => Some(false),
        Some("left" | "clockwise" | "cw") => Some(true),
        _ => None,
    }
}

fn relation(cfg: &J) -> &'static str {
    let given = cfg["shape_relation"].as_str().unwrap_or("intersects");
    let known = ["intersects", "disjoint", "within", "contains"];
    known.into_iter().find(|k| k.eq_ignore_ascii_case(given)).unwrap_or("")
}

/// Checks the definition of a processor: its policy must have been run.
pub fn check(srv: &Server, cfg: &J) -> EsResult<()> {
    let wrong = |property: &str, why: String| {
        let mut e = EsError::new(400, "parse_exception", format!("[{property}] {why}"));
        e.extra.push(("property_name".into(), property.into()));
        e
    };
    let is = |v: &J| crate::ingest::type_name(v);
    let text = |k: &str| match cfg.get(k) {
        None | Some(J::Null) => Ok(None),
        Some(J::String(s)) => Ok(Some(s.as_str())),
        Some(v) => Err(wrong(k, format!("property isn't a string, but of type [{}]", is(v)))),
    };
    let required = |k: &str| text(k)?.ok_or_else(|| wrong(k, "required property is missing".into()));
    let flag = |k: &str| match cfg.get(k) {
        None | Some(J::Null | J::Bool(_)) => Ok(()),
        Some(v) => Err(wrong(k, format!("property isn't a boolean, but of type [{}]", is(v)))),
    };
    let java = |why: EsError| {
        let mut e = exception(format!("java.lang.IllegalArgumentException: {}", why.reason));
        e.extra.push(("caused_by".into(), J::Object(why.cause())));
        e
    };
    let name = required("policy_name")?;
    let policy = srv.meta_doc(SECTION, name);
    let there = policy.as_ref().filter(|p| {
        let index = p["index"].as_str();
        index.is_some_and(|i| srv.cat().indices.contains_key(i))
    });
    let policy = there.ok_or_else(|| java(no_index(name)))?;
    required("field")?;
    flag("ignore_missing")?;
    flag("override")?;
    required("target_field")?;
    match max_matches(cfg) {
        None => {
            let given = crate::mustache::text_of(&cfg["max_matches"]);
            return Err(wrong(
                "max_matches",
                format!("property cannot be converted to an int [{given}]"),
            ));
        }
        Some(1..=MAX_MATCHES) => {}
        Some(_) => return Err(wrong("max_matches", format!("should be between 1 and {MAX_MATCHES}"))),
    }
    let of_shapes = ["shape_relation", "orientation"];
    let shapes = policy["type"] == "geo_match";
    if shapes {
        text("shape_relation")?;
        if let (Some(o), None) = (text("orientation")?, orientation(cfg)) {
            return Err(java(EsError::illegal(format!("Unknown orientation [{o}]"))));
        }
    }
    let unknown = crate::ingestcheck::unknown("enrich", cfg, |k| !shapes && of_shapes.contains(&k));
    unknown.map_or(Ok(()), Err)
}

/// The shapes of WKT that a document may give.
const WKT: [&str; 9] = [
    "point",
    "multipoint",
    "linestring",
    "multilinestring",
    "polygon",
    "multipolygon",
    "geometrycollection",
    "bbox",
    "circle",
];

/// The query a shape from a document stands for: GeoJSON, WKT, or a point in one of its other forms.
fn shape(v: &J, left: bool) -> EsResult<J> {
    let no_shape = || {
        EsError::new(
            400,
            "parse_exception",
            "shape must be an object consisting of type and coordinates",
        )
    };
    let point = |v: &J| {
        let (lat, lon) = crate::geo::parse_point(v)?;
        Some(json!({"type": "Point", "coordinates": [lon, lat]}))
    };
    match v {
        J::Array(a) if a.len() == 2 && a[0].is_number() => point(v).ok_or_else(no_shape),
        J::Array(a) => match a.as_slice() {
            [] => Err(EsError::illegal("the list of shapes cannot be null or empty")),
            [one] => shape(one, left),
            all => {
                let each: Vec<J> = all.iter().map(|x| shape(x, left)).collect::<EsResult<_>>()?;
                Ok(json!({"type": "GeometryCollection", "geometries": each}))
            }
        },
        J::Object(o) if o.contains_key("lat") && o.contains_key("lon") => point(v).ok_or_else(no_shape),
        J::Object(o) if !o.contains_key("type") => Err(EsError::illegal("Required [type]")),
        J::Object(o) => {
            let mut o = o.clone();
            if left && !o.contains_key("orientation") {
                o.insert("orientation".into(), "left".into());
            }
            Ok(J::Object(o))
        }
        J::String(s) if s.is_empty() => {
            let (typ, why) = (
                "string_index_out_of_bounds_exception",
                "Index 0 out of bounds for length 0",
            );
            Err(EsError::new(500, typ, why))
        }
        J::String(s) if s.contains('(') => {
            let read = crate::esql::wkt_geojson(s, false);
            read.ok_or_else(|| {
                let name = s.split('(').next().unwrap_or_default().trim().to_ascii_lowercase();
                EsError::illegal(match WKT.contains(&name.as_str()) {
                    true => format!("failed to parse the shape [{s}]"),
                    false => format!("Unknown geometry type: {name}"),
                })
            })
        }
        J::String(s) => point(v).ok_or_else(|| {
            let Some(why) = crate::geo::geohash_parse(s.trim()).err() else {
                return EsError::new(400, "parse_exception", format!("failed to parse [{s}] as a geo_point"));
            };
            let mut e = EsError::new(400, "parse_exception", why.clone());
            let cause = json!({"type": "illegal_argument_exception", "reason": why});
            e.extra.push(("caused_by".into(), cause));
            e
        }),
        _ => Err(no_shape()),
    }
}

/// A large or a tiny number is `1.0E20` in Java, and `1e+20` as the text of a number in our indices.
fn as_ours(text: &str) -> Option<String> {
    let number = crate::util_fmt::parse_java_double(Some(text).filter(|t| t.contains('E'))?)?;
    let same = number.is_finite() && crate::util_fmt::java_double_string(number) == text;
    same.then(|| json!(number).to_string())
}

/// The filter that finds what the policy has for a value.
fn filter(policy: &J, value: &J, how: &How<'_>) -> EsResult<J> {
    let field = policy["match_field"].as_str().unwrap_or_default();
    if policy["type"] == "geo_match" {
        let shape = shape(value, how.left)?;
        return Ok(json!({"geo_shape": {field: {"shape": shape, "relation": how.relation}}}));
    }
    // (a range takes a number as it is, a keyword its text)
    let whole = policy["type"] == "match";
    let term = |v: &J| match v {
        J::Number(_) | J::Bool(_) if !whole => v.clone(),
        v => J::String(crate::mustache::text_of(v)),
    };
    let ours = |v: &J| v.as_str().filter(|_| whole).and_then(as_ours).map(J::String);
    Ok(match value {
        J::Array(a) => {
            if !whole {
                // (nothing as a bound is no bound: any range has it; the texts are read in their order)
                let mut there: Vec<J> = a.iter().filter(|v| !v.is_null()).map(term).collect();
                if there.iter().all(J::is_string) {
                    there.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
                }
                let any = (there.len() < a.len()).then(|| json!({"exists": {"field": field}}));
                let listed = json!({"terms": {field: there}});
                return Ok(match any {
                    Some(any) => json!({"bool": {"should": [listed, any]}}),
                    None => listed,
                });
            }
            if a.iter().any(J::is_null) {
                let what = if a.len() == 1 { "bytes" } else { "term" };
                return Err(EsError::new(
                    500,
                    "null_pointer_exception",
                    format!("Cannot read field \"length\" because \"{what}\" is null"),
                ));
            }
            let mut all: Vec<J> = a.iter().map(term).collect();
            all.extend(all.iter().filter_map(ours).collect::<Vec<J>>());
            json!({"terms": {field: all}})
        }
        v => match (term(v), ours(&term(v))) {
            (a, Some(b)) => json!({"terms": {field: [a, b]}}),
            (a, None) => json!({"term": {field: {"value": a}}}),
        },
    })
}

/// Searches the index of a policy. What it holds is for whoever may write through a pipeline that names the policy.
fn search(srv: &Server, index: &str, body: &J) -> EsResult<J> {
    crate::scope::with_names([index.to_string()], || {
        crate::memgov::apart(|| {
            crate::util::names_anew(|| {
                let (status, r) = srv.call(
                    "POST",
                    &format!("/{}/_search", crate::util::url_encode(index)),
                    vec![],
                    body,
                );
                match status {
                    0..400 => crate::join::whole(r),
                    _ => Err(cause(status, &r)),
                }
            })
        })
    })
}

/// Where the cache has the result for a value.
fn key(uuid: &str, how: &How<'_>, value: &J) -> String {
    format!("{uuid}\0{}\0{}\0{}\0{value}", how.max, how.relation, how.left)
}

/// Keeps a result, if there is room.
fn keep(key: String, all: Found, size: usize) {
    if size + key.len() < KEPT / 8 && crate::memgov::has_room(size + key.len()) {
        let mut c = cache();
        // (a result another thread has put there meanwhile is replaced)
        let before = c.found.len() + usize::from(c.found.get(&key).is_none());
        c.found.insert(key, all, size);
        let gone = before.saturating_sub(c.found.len());
        EVICTIONS.fetch_add(gone as u64, Ordering::Relaxed);
    }
}

fn size_of(all: &[J]) -> usize {
    256 + all.iter().map(crate::util::json_heap).sum::<usize>()
}

/// What the policy has for `value`: the sources of the documents that match, as many as the processor takes.
fn found(srv: &Server, cfg: &J, value: &J) -> EsResult<Found> {
    let name = cfg["policy_name"].as_str().unwrap_or_default();
    let how = How {
        max: max_matches(cfg).unwrap_or(1),
        relation: relation(cfg),
        left: orientation(cfg).unwrap_or(false),
    };
    let start = Instant::now();
    let mut tried = String::new();
    loop {
        let policy = srv.meta_doc(SECTION, name).ok_or_else(|| no_index(name))?;
        let index = policy["index"].as_str().ok_or_else(|| no_index(name))?;
        let uuid = srv.cat().indices.get(index).map(|i| i.uuid.clone());
        // (the run that made it is known before the index only for a moment)
        let uuid = uuid.ok_or_else(|| no_index(name))?;
        let key = key(&uuid, &how, value);
        {
            let mut c = cache();
            if c.of.get(name) != Some(&uuid) {
                if let Some(old) = c.of.insert(name.to_string(), uuid.clone()) {
                    c.found.forget(&old);
                }
            }
            if let Some(f) = c.found.get(&key) {
                // (it was counted as a miss when it was looked up)
                if c.ahead.remove(&key) {
                    return Ok(f);
                }
                HITS.fetch_add(1, Ordering::Relaxed);
                HIT_NANOS.fetch_add(since(start), Ordering::Relaxed);
                return Ok(f);
            }
        }
        let query = json!({"constant_score": {"filter": filter(&policy, value, &how)?}});
        let body = json!({"size": how.max, "track_total_hits": false, "query": query});
        let mut answer = match search(srv, index, &body) {
            Ok(a) => a,
            // (a newer run replaced it between the two steps)
            Err(e) if e.typ == "index_not_found_exception" && tried != index => {
                tried = index.to_string();
                continue;
            }
            Err(e) => return Err(e),
        };
        let hits = answer["hits"]["hits"].as_array_mut().into_iter().flatten();
        let all: Vec<J> = hits.map(|h| crate::util::source_of(h)).collect();
        let size = size_of(&all);
        crate::memgov::made(size, "<enrich>");
        let all = Arc::new(all);
        SEARCHES.fetch_add(1, Ordering::Relaxed);
        MISSES.fetch_add(1, Ordering::Relaxed);
        MISS_NANOS.fetch_add(since(start), Ordering::Relaxed);
        keep(key, all.clone(), size);
        return Ok(all);
    }
}

/// So many documents of a bulk request are looked at at once.
pub const AHEAD: usize = 256;
/// Longer texts are looked up one by one.
const SHORT: usize = 512;

/// Looks up at once what the next documents of a bulk request will ask for one after another, each with its named
/// pipeline and its index. It only fills the cache: a value that a processor changes before it is looked up, one that
/// is no text, and whatever goes wrong here is left to [`lookup`].
pub fn ahead<'a>(srv: &Server, docs: impl Iterator<Item = (Option<&'a str>, &'a str, &'a [u8])>) {
    if srv.meta(SECTION).values().all(|p| p["type"] != "match") {
        return;
    }
    let _ = crate::api::guarded_reading(|| {
        let mut seen: Vec<(Option<&str>, &str, Vec<J>)> = Vec::new();
        let mut wanted: BTreeMap<(String, i64), BTreeSet<String>> = BTreeMap::new();
        for (pipeline, index, source) in docs {
            let at = match seen.iter().position(|s| (s.0, s.1) == (pipeline, index)) {
                Some(at) => at,
                None => {
                    let all = crate::ingest::processors(srv, pipeline, index, "enrich");
                    seen.push((pipeline, index, all));
                    seen.len() - 1
                }
            };
            let all = &seen[at].2;
            if all.is_empty() {
                continue;
            }
            let Ok(doc) = crate::jsonin::from_slice::<J>(source) else {
                continue;
            };
            let doc = json!({ "_source": doc });
            for cfg in all {
                let name = cfg["policy_name"].as_str().unwrap_or_default();
                let value = cfg["field"]
                    .as_str()
                    .and_then(|f| crate::ingest::get(&doc, f)?.as_str());
                if let Some(v) = value.filter(|v| v.len() <= SHORT && as_ours(v).is_none()) {
                    let of = wanted.entry((name.into(), max_matches(cfg).unwrap_or(1))).or_default();
                    if !of.contains(v) {
                        crate::memgov::made(v.len() + 64, "<enrich>");
                        of.insert(v.into());
                    }
                }
            }
        }
        for ((name, max), values) in wanted {
            several(srv, &name, max, values)?;
        }
        Ok(())
    });
}

/// Looks up many texts for a policy of the type `match` with one search.
fn several(srv: &Server, name: &str, max: i64, mut values: BTreeSet<String>) -> EsResult<()> {
    let start = Instant::now();
    let Some(policy) = srv.meta_doc(SECTION, name).filter(|p| p["type"] == "match") else {
        return Ok(());
    };
    let index = policy["index"].as_str().ok_or_else(|| no_index(name))?;
    let uuid = srv.cat().indices.get(index).map(|i| i.uuid.clone());
    let uuid = uuid.ok_or_else(|| no_index(name))?;
    let how = How {
        max,
        relation: relation(&J::Null),
        left: false,
    };
    {
        let c = cache();
        // (the first lookup after a run sees to what was found before it)
        if c.of.get(name) != Some(&uuid) {
            return Ok(());
        }
        values.retain(|v| c.found.get(&key(&uuid, &how, &J::String(v.clone()))).is_none());
    }
    if values.len() < 2 {
        return Ok(());
    }
    let field = policy["match_field"].as_str().unwrap_or_default();
    let size = values.len() * 2 + 64;
    let query = json!({"constant_score": {"filter": {"terms": {field: values}}}});
    let body = json!({"size": size, "track_total_hits": false, "query": query});
    let mut answer = search(srv, index, &body)?;
    let hits = answer["hits"]["hits"]
        .as_array_mut()
        .map(std::mem::take)
        .unwrap_or_default();
    if hits.len() >= size {
        // (there may be more)
        return Ok(());
    }
    let mut found: BTreeMap<String, Vec<J>> = values.into_iter().map(|v| (v, Vec::new())).collect();
    for h in hits {
        let source = crate::util::source_of(&h);
        // (the documents come in the order of the index, as for one value; each must show by which of them it was found)
        let mut texts = Vec::new();
        if !texts_at(&source, field, &mut texts) {
            return Ok(());
        }
        let mut any = false;
        for t in texts {
            let Some(of) = found.get_mut(t) else { continue };
            any = true;
            if (of.len() as i64) < max {
                crate::memgov::made(crate::util::json_heap(&source), "<enrich>");
                of.push(source.clone());
            }
        }
        if !any {
            return Ok(());
        }
    }
    SEARCHES.fetch_add(1, Ordering::Relaxed);
    MISSES.fetch_add(found.len() as u64, Ordering::Relaxed);
    MISS_NANOS.fetch_add(since(start), Ordering::Relaxed);
    for (v, all) in found {
        let (size, key) = (size_of(&all), key(&uuid, &how, &J::String(v)));
        {
            let ahead = &mut cache().ahead;
            // (those of requests that ended early are never read)
            if ahead.len() > 16 * AHEAD {
                ahead.clear();
            }
            ahead.insert(key.clone());
        }
        keep(key, Arc::new(all), size);
    }
    Ok(())
}

/// The texts of a field of a document; `false`: some of its values are no texts, or it is not where its name says.
fn texts_at<'a>(source: &'a J, field: &str, out: &mut Vec<&'a str>) -> bool {
    let mut at = source;
    for part in field.split('.') {
        match at.get(part) {
            Some(v) => at = v,
            None => return false,
        }
    }
    match at {
        J::String(s) => out.push(s),
        J::Array(a) => {
            let mut known: std::collections::HashSet<&str> = out.iter().copied().collect();
            for v in a {
                match v {
                    // (a text that is there twice finds its document once)
                    J::String(s) if !known.insert(s) => {}
                    J::String(s) => out.push(s),
                    _ => return false,
                }
            }
        }
        _ => return false,
    }
    true
}

/// The error of the shard, not that of the search.
fn cause(status: u16, answer: &J) -> EsError {
    let mut e = crate::docapi::error_of(status, answer);
    // (Elasticsearch makes the query of an enrichment without the step that wraps its errors)
    if let Some(why) = e.reason.strip_prefix("failed to create query: ") {
        let number = why.starts_with("For input string") || ["empty String", "multiple points"].contains(&why);
        let typ = match number {
            true => "number_format_exception",
            false => "illegal_argument_exception",
        };
        let why = if why == "For input string: \"\"" {
            "empty String"
        } else {
            why
        };
        return EsError::new(status, typ, why);
    }
    let why = &answer["error"]["failed_shards"][0]["reason"]["caused_by"];
    if why.is_object() {
        e.extra.push(("caused_by".into(), why.clone()));
    }
    e
}

/// The value for `target_field`; `None`: there is nothing for it.
pub fn lookup(srv: &Server, cfg: &J, value: &J) -> EsResult<Option<J>> {
    let all = found(srv, cfg, value)?;
    let one = max_matches(cfg) == Some(1);
    let Some(first) = all.first() else { return Ok(None) };
    let size = match one {
        true => crate::util::json_heap(first),
        false => all.iter().map(crate::util::json_heap).sum(),
    };
    crate::memgov::made(size, "<enrich>");
    Ok(Some(match one {
        true => first.clone(),
        false => J::Array(all.to_vec()),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oracle::http;

    fn server() -> Arc<Server> {
        let s = Arc::new(crate::oracle::server());
        let _ = s.me.set(Arc::downgrade(&s));
        s
    }

    fn call(s: &Server, method: &str, path: &str, body: J) -> (u16, J) {
        let text = if body.is_null() {
            String::new()
        } else {
            body.to_string()
        };
        http(s, method, path, text.as_bytes())
    }

    fn ok(s: &Server, method: &str, path: &str, body: J) -> J {
        let (st, r) = call(s, method, path, body);
        assert!(st < 300, "{method} {path}: {st} {r}");
        r
    }

    fn write(s: &Server, index: &str, docs: &[J]) {
        for d in docs {
            ok(s, "POST", &format!("/{index}/_doc"), d.clone());
        }
        ok(s, "POST", &format!("/{index}/_refresh"), J::Null);
    }

    /// The document after one processor `enrich`, or the error.
    fn run(s: &Server, cfg: J, doc: J) -> J {
        let body = json!({"pipeline": {"processors": [{"enrich": cfg}]}, "docs": [{"_source": doc}]});
        let r = ok(s, "POST", "/_ingest/pipeline/_simulate", body);
        match r["docs"][0].get("doc") {
            Some(d) => d["_source"].clone(),
            None => r["docs"][0]["error"].clone(),
        }
    }

    fn made(s: &Server, name: &str, policy: J) {
        ok(s, "PUT", &format!("/_enrich/policy/{name}"), policy);
        let r = ok(s, "POST", &format!("/_enrich/policy/{name}/_execute"), J::Null);
        assert_eq!(r, json!({"status": {"phase": "COMPLETE"}}));
    }

    fn own(s: &Server) -> Vec<String> {
        let names = s.cat().indices.keys().cloned().collect::<Vec<_>>();
        names.into_iter().filter(|n| n.starts_with(".enrich-")).collect()
    }

    /// (the answers are those of Elasticsearch 9.5.7)
    #[test]
    fn a_match_gives_the_fields_of_the_policy() {
        let s = server();
        ok(
            &s,
            "PUT",
            "/users",
            json!({"mappings": {"properties": {"mail": {"type": "keyword"}, "d": {"type": "double"}}}}),
        );
        let u = |m: &str, n: i64| json!({"mail": m, "n": n, "secret": "s", "d": 1e20});
        write(&s, "users", &[u("a@x", 1), u("a@x", 2), u("b@x", 3)]);
        let of = |field: &str| json!({"match": {"indices": "users", "match_field": field, "enrich_fields": ["n"]}});
        made(&s, "p", of("mail"));
        let cfg = |more: J| {
            let mut c = json!({"policy_name": "p", "field": "e", "target_field": "u"});
            for (k, v) in more.as_object().unwrap() {
                c[k] = v.clone();
            }
            c
        };
        let doc = json!({"e": "a@x"});
        // (one is an object, more are a list; what the policy does not name stays behind)
        assert_eq!(
            run(&s, cfg(json!({})), doc.clone()),
            json!({"e": "a@x", "u": {"mail": "a@x", "n": 1}})
        );
        let two = run(&s, cfg(json!({"max_matches": 5})), doc.clone());
        assert_eq!(two["u"], json!([{"mail": "a@x", "n": 1}, {"mail": "a@x", "n": 2}]));
        let any = run(&s, cfg(json!({"max_matches": 5})), json!({"e": ["b@x", "zz"]}));
        assert_eq!(any["u"], json!([{"mail": "b@x", "n": 3}]));
        assert_eq!(run(&s, cfg(json!({})), json!({"e": "zz"})), json!({"e": "zz"}));
        let there = json!({"e": "a@x", "u": 7});
        assert_eq!(run(&s, cfg(json!({"override": false})), there.clone()), there);
        assert_eq!(run(&s, cfg(json!({})), there)["u"]["n"], 1);
        let none = run(&s, cfg(json!({})), json!({"x": 1}));
        assert_eq!(none["reason"], "field [e] not present as part of path [e]");
        assert_eq!(
            run(&s, cfg(json!({"ignore_missing": true})), json!({"x": 1})),
            json!({"x": 1})
        );
        // a number is found by its text, a large one too
        made(&s, "d", of("d"));
        let mut c = cfg(json!({}));
        c["policy_name"] = "d".into();
        assert_eq!(run(&s, c, json!({"e": 1e20}))["u"]["n"], 1);
        let bad = |c: J| call(&s, "PUT", "/_ingest/pipeline/x", json!({"processors": [{"enrich": c}]}));
        let (st, r) = bad(cfg(json!({"policy_name": "nope"})));
        assert_eq!(
            (st, &r["error"]["caused_by"]["type"]),
            (500, &json!("illegal_argument_exception")),
            "{r}"
        );
        for more in [
            json!({"max_matches": 0}),
            json!({"max_matches": 129}),
            json!({"shape_relation": "within"}),
        ] {
            assert_eq!(bad(cfg(more.clone())).0, 400, "{more}");
        }
    }

    #[test]
    fn ranges_and_shapes_are_matched() {
        let s = server();
        ok(
            &s,
            "PUT",
            "/places",
            json!({"mappings": {"properties": {
                "ports": {"type": "integer_range"}, "net": {"type": "ip_range"}, "area": {"type": "geo_shape"}
            }}}),
        );
        let area = |x: i64| json!({"type": "envelope", "coordinates": [[x, 10], [x + 10, 0]]});
        write(
            &s,
            "places",
            &[
                json!({"ports": {"gte": 1, "lt": 10}, "net": "10.0.0.0/8", "area": area(0), "n": "one"}),
                json!({"ports": {"gte": 10, "lt": 20}, "net": "192.168.0.0/16", "area": area(20), "n": "two"}),
            ],
        );
        for (name, kind, field) in [
            ("r", "range", "ports"),
            ("i", "range", "net"),
            ("g", "geo_match", "area"),
        ] {
            made(
                &s,
                name,
                json!({kind: {"indices": ["places"], "match_field": field, "enrich_fields": ["n"]}}),
            );
        }
        let get = |policy: &str, more: J, value: J| {
            let mut c = json!({"policy_name": policy, "field": "e", "target_field": "u", "max_matches": 4});
            for (k, v) in more.as_object().unwrap() {
                c[k] = v.clone();
            }
            let r = run(&s, c, json!({ "e": value }));
            match r["u"].as_array() {
                Some(a) => a
                    .iter()
                    .map(|x| x["n"].as_str().unwrap().to_string())
                    .collect::<Vec<_>>()
                    .join(","),
                None => r["reason"].as_str().unwrap_or("nothing").to_string(),
            }
        };
        let no = json!({});
        assert_eq!(get("r", no.clone(), json!(9)), "one");
        assert_eq!(get("r", no.clone(), json!("10")), "two");
        assert_eq!(get("r", no.clone(), json!([3, 15])), "one,two");
        assert_eq!(get("r", no.clone(), json!(20)), "nothing");
        // (nothing in a list has no bounds)
        assert_eq!(get("r", no.clone(), json!([null])), "one,two");
        assert_eq!(get("r", no.clone(), json!("x")), "For input string: \"x\"");
        assert_eq!(get("r", no.clone(), json!("")), "empty String");
        assert_eq!(get("i", no.clone(), json!("192.168.3.4")), "two");
        assert_eq!(get("i", no.clone(), json!("x")), "'x' is not an IP string literal.");
        for point in [
            json!("POINT(25 5)"),
            json!("5,25"),
            json!([25, 5]),
            json!({"lat": 5, "lon": 25}),
            json!({"type": "Point", "coordinates": [25, 5]}),
        ] {
            assert_eq!(get("g", no.clone(), point.clone()), "two", "{point}");
            // (each relation is asked anew)
            let away = json!({"shape_relation": "disjoint"});
            assert_eq!(get("g", away, point.clone()), "one", "{point}");
        }
    }

    #[test]
    fn a_run_takes_the_place_of_the_last() {
        let s = server();
        write(&s, "users", &[json!({"k": "a", "n": 1})]);
        let policy = json!({"match": {"indices": "users", "match_field": "k.keyword", "enrich_fields": ["n"]}});
        let (st, r) = call(&s, "PUT", "/_enrich/policy/P", policy.clone());
        assert_eq!(st, 400, "{r}");
        ok(&s, "DELETE", "/users", J::Null);
        ok(
            &s,
            "PUT",
            "/users",
            json!({"mappings": {"properties": {"k": {"type": "keyword"}}}}),
        );
        write(&s, "users", &[json!({"k": "a", "n": 1})]);
        let policy = json!({"match": {"indices": "users", "match_field": "k", "enrich_fields": ["n"]}});
        let cfg = json!({"policy_name": "p", "field": "k", "target_field": "u"});
        ok(&s, "PUT", "/_enrich/policy/p", policy.clone());
        // (there is nothing to look in until it ran)
        let line = json!({"processors": [{"enrich": cfg}]});
        let (st, r) = call(&s, "PUT", "/_ingest/pipeline/early", line);
        assert_eq!(st, 500, "{r}");
        let why = r["error"]["reason"].as_str().unwrap_or_default();
        assert!(why.contains("no enrich index exists for policy with name [p]"), "{r}");
        ok(&s, "POST", "/_enrich/policy/p/_execute", J::Null);
        let first = own(&s);
        assert_eq!(first.len(), 1);
        assert_eq!(run(&s, cfg.clone(), json!({"k": "a"}))["u"]["n"], 1);
        // what is written later is there after the next run, also for a value that was looked up before
        write(&s, "users", &[json!({"k": "b", "n": 2})]);
        assert_eq!(run(&s, cfg.clone(), json!({"k": "b"})), json!({"k": "b"}));
        let r = ok(
            &s,
            "POST",
            "/_enrich/policy/p/_execute?wait_for_completion=false",
            J::Null,
        );
        assert!(r["task"].is_string(), "{r}");
        let mut left = 2000;
        while own(&s) == first || own(&s).len() != 1 || run(&s, cfg.clone(), json!({"k": "b"})) == json!({"k": "b"}) {
            left -= 1;
            assert!(left > 0, "{:?}", own(&s));
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert_eq!(run(&s, cfg.clone(), json!({"k": "b"}))["u"]["n"], 2);
        // nobody writes into it, and `.enrich-p` is its name
        let (st, r) = call(&s, "POST", "/.enrich-p/_doc", json!({"k": "x"}));
        assert_eq!(
            (st, &r["error"]["type"]),
            (403, &json!("cluster_block_exception")),
            "{r}"
        );
        let stats = ok(&s, "GET", "/_enrich/_stats", J::Null);
        assert_eq!(stats["executing_policies"], json!([]));
        assert!(
            stats["cache_stats"][0]["misses"].as_u64().is_some_and(|n| n > 0),
            "{stats}"
        );
        // a policy stays while a pipeline has it, however deep
        let deep = json!({"processors": [{"foreach": {"field": "l", "processor": {"set": {
            "field": "x", "value": 1, "on_failure": [{"enrich": cfg}]
        }}}}]});
        ok(&s, "PUT", "/_ingest/pipeline/deep", deep);
        let (st, r) = call(&s, "DELETE", "/_enrich/policy/p", J::Null);
        assert_eq!(st, 409, "{r}");
        assert_eq!(
            r["error"]["reason"],
            "Could not delete policy [p] because a pipeline is referencing it [deep]"
        );
        ok(&s, "DELETE", "/_ingest/pipeline/deep", J::Null);
        ok(&s, "DELETE", "/_enrich/policy/p", J::Null);
        assert_eq!(own(&s), Vec::<String>::new());
        assert_eq!(ok(&s, "GET", "/_enrich/policy", J::Null), json!({"policies": []}));
        assert_eq!(call(&s, "DELETE", "/_enrich/policy/p", J::Null).0, 404);
        assert_eq!(call(&s, "POST", "/_enrich/policy/p/_execute", J::Null).0, 404);
    }

    #[test]
    fn what_a_policy_says_is_checked() {
        let s = server();
        let map = json!({"mappings": {"properties": {
            "k": {"type": "keyword"}, "n": {"type": "nested", "properties": {"k": {"type": "keyword"}}}
        }}});
        for i in ["one", "two"] {
            ok(&s, "PUT", &format!("/{i}"), map.clone());
        }
        write(
            &s,
            "two",
            &[json!({"k": "a", "from": "two"}), json!({"k": "x", "from": "two"})],
        );
        write(&s, "one", &[json!({"k": "a", "from": "one"})]);
        let put = |body: J| call(&s, "PUT", "/_enrich/policy/p", body);
        let good = |indices: J| json!({"match": {"indices": indices, "match_field": "k", "enrich_fields": ["from"]}});
        for (body, status, typ) in [
            (json!({}), 400, "parsing_exception"),
            (json!({"match": 5}), 400, "x_content_parse_exception"),
            (json!({"match": {"indices": "one"}}), 400, "illegal_argument_exception"),
            (good(json!("nope")), 404, "index_not_found_exception"),
            // (a comma is a part of the name)
            (good(json!("one,two")), 404, "index_not_found_exception"),
            (good(json!([])), 400, "illegal_argument_exception"),
        ] {
            let (st, r) = put(body.clone());
            assert_eq!((st, r["error"]["type"].as_str()), (status, Some(typ)), "{body}: {r}");
        }
        let nested = json!({"match": {"indices": "one", "match_field": "n.k", "enrich_fields": ["from"]}});
        assert!(put(nested).0 >= 400);
        // all of an index comes before the next, and only what the query finds
        made(&s, "p", good(json!(["two", "one"])));
        let cfg = json!({"policy_name": "p", "field": "k", "target_field": "u", "max_matches": 9});
        let r = run(&s, cfg.clone(), json!({"k": "a"}));
        assert_eq!(r["u"], json!([{"k": "a", "from": "one"}, {"k": "a", "from": "two"}]));
        assert_eq!(put(good(json!("one"))).0, 400);
        let mut some = good(json!("two"));
        some["match"]["query"] = json!({"term": {"k": "x"}});
        made(&s, "q", some);
        let mut c = cfg.clone();
        c["policy_name"] = "q".into();
        assert_eq!(run(&s, c.clone(), json!({"k": "a"})), json!({"k": "a"}));
        assert_eq!(run(&s, c, json!({"k": "x"}))["u"], json!([{"k": "x", "from": "two"}]));
        let all = ok(&s, "GET", "/_enrich/policy/p,q", J::Null);
        assert_eq!(all["policies"].as_array().map(Vec::len), Some(2));
    }

    /// Values that are looked up at once for a bulk request get what each gets by itself.
    #[test]
    fn a_bulk_request_finds_what_single_lookups_find() {
        let s = server();
        let map = json!({"mappings": {"properties": {"o": {"properties": {"k": {"type": "keyword"}}}}}});
        for i in ["texts", "mixed", "many"] {
            ok(&s, "PUT", &format!("/{i}"), map.clone());
        }
        let lines = |docs: &[J]| -> String { docs.iter().map(|d| format!("{{\"index\":{{}}}}\n{d}\n")).collect() };
        let bulk = |path: &str, docs: &[J]| {
            let (st, r) = http(&s, "POST", path, lines(docs).as_bytes());
            assert_eq!((st, &r["errors"]), (200, &json!(false)), "{r}");
        };
        let one = |k: J, n: usize| json!({"o": {"k": k}, "n": n});
        let mut texts: Vec<J> = (0..300).map(|i| one(json!(format!("v{}", i % 200)), i)).collect();
        texts.push(one(json!(["v1", "v1", "v250", "\u{1}é\"x"]), 300));
        // (a number is found by its text, one that is no text by its own way)
        let mixed = [
            one(json!(5), 0),
            one(json!("v3"), 1),
            one(json!(1e20), 2),
            one(json!(["v4", 6]), 3),
        ];
        let many: Vec<J> = (0..900).map(|i| one(json!(format!("v{}", i % 3)), i)).collect();
        for (index, docs) in [("texts", &texts[..]), ("mixed", &mixed), ("many", &many)] {
            bulk(&format!("/{index}/_bulk?refresh=true"), docs);
            made(
                &s,
                index,
                json!({"match": {"indices": index, "match_field": "o.k", "enrich_fields": ["n"]}}),
            );
            for max in [1, 3] {
                let cfg = json!({"policy_name": index, "field": "e", "target_field": "u", "max_matches": max});
                let mut asked: Vec<J> = (0..260).map(|i| json!({"e": format!("v{i}")})).collect();
                asked.extend([
                    json!({"e": "\u{1}é\"x"}),
                    json!({"e": 5}),
                    json!({"e": "5"}),
                    json!({"e": "6"}),
                ]);
                asked.extend([
                    json!({"e": 1e20}),
                    json!({"e": "1.0E20"}),
                    json!({"e": ["v1", "v2"]}),
                    json!({"e": ""}),
                ]);
                let alone: Vec<J> = asked.iter().map(|d| run(&s, cfg.clone(), d.clone())).collect();
                // (the next run forgets them, and the first lookup after it is a single one)
                ok(&s, "POST", &format!("/_enrich/policy/{index}/_execute"), J::Null);
                run(&s, cfg.clone(), json!({"e": "none"}));
                ok(
                    &s,
                    "PUT",
                    "/_ingest/pipeline/e",
                    json!({"processors": [{"enrich": cfg}]}),
                );
                let to = format!("out-{index}-{max}");
                bulk(&format!("/{to}/_bulk?refresh=true&pipeline=e"), &asked);
                let all = ok(
                    &s,
                    "GET",
                    &format!("/{to}/_search?size=1000"),
                    json!({"sort": ["_doc"]}),
                );
                let got: Vec<J> = all["hits"]["hits"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(crate::util::source_of)
                    .collect();
                assert_eq!(got.len(), alone.len());
                for a in &alone {
                    assert!(got.contains(a), "{index} {max}: {a}");
                }
            }
        }
        // it is one search, unless there is more than it asked for
        for (index, there) in [("texts", true), ("mixed", true), ("many", false)] {
            ok(&s, "POST", &format!("/_enrich/policy/{index}/_execute"), J::Null);
            run(
                &s,
                json!({"policy_name": index, "field": "e", "target_field": "u"}),
                json!({"e": "none"}),
            );
            several(&s, index, 1, ["v1", "v2"].map(String::from).into_iter().collect())
                .unwrap_or_else(|e| panic!("{}", e.reason));
            let policy = s.meta_doc(SECTION, index).unwrap();
            let uuid = s.cat().indices[policy["index"].as_str().unwrap()].uuid.clone();
            let how = How {
                max: 1,
                relation: relation(&J::Null),
                left: false,
            };
            assert_eq!(
                cache().found.get(&key(&uuid, &how, &json!("v1"))).is_some(),
                there,
                "{index}"
            );
        }
    }
}
