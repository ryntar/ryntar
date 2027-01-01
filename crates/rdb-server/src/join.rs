//! `join` fields: parent/child relations between documents of one index, and the queries over them.
//!
//! A document names its relation in the field (`"q"` or `{"name": "a", "parent": "1"}`). The field itself
//! holds the relation name; a child also puts its parent's id in the hidden keyword field
//! `<field>#<parent relation>`. (Elasticsearch puts a parent's own id there too; here only children have it.)
//!
//! `has_child`, `has_parent` and `parent_id` are rewritten on the coordinator (see `rewrite`): the inner query
//! runs as a search of its own, and the query becomes one over the ids it found, scored as Elasticsearch
//! scores it. At most `MAX_MATCHES` inner matches are taken; more is refused. Documents of different indices are never
//! joined: an id is looked for in the index it was found in.

use std::borrow::Cow;

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;
use crate::mapping::FieldDef;

const MAX_MATCHES: usize = 10_000;

/// The relations of a join field: (parent, child) pairs.
pub fn relations(def: &FieldDef) -> Vec<(String, String)> {
    linked(def.extra.get("relations"))
}

/// [`relations`] of a field as a mapping has it.
pub(crate) fn pairs(v: &J) -> Vec<(String, String)> {
    linked(v.get("relations"))
}

fn linked(of: Option<&J>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (parent, children) in of.and_then(|r| r.as_object()).into_iter().flatten() {
        out.extend(children_of(children).into_iter().flatten().map(|c| (parent.clone(), c)));
    }
    out
}

/// The names of the children of one parent, each once; `None` is a null among them.
fn children_of(v: &J) -> Vec<Option<String>> {
    let all = match v {
        J::Null => &[],
        J::Array(a) => &a[..],
        c => std::slice::from_ref(c),
    };
    let mut out: Vec<Option<String>> = Vec::new();
    // (a name that is no text is its text, as in Elasticsearch)
    for c in all.iter().map(|c| (!c.is_null()).then(|| crate::mapcheck::java(c))) {
        match (out.contains(&c), &c) {
            (true, _) => {}
            (false, None) => out.insert(0, c),
            (false, Some(_)) => out.push(c),
        }
    }
    out
}

/// The relations as they are printed: names as texts, a single child without a list.
pub(crate) fn printed(v: &J) -> J {
    let Some(r) = v.as_object() else { return v.clone() };
    let list = |v: &J| match &children_of(v)[..] {
        [Some(one)] => json!(one),
        all => json!(all),
    };
    r.iter()
        .map(|(p, v)| (p.clone(), list(v)))
        .collect::<Map<_, _>>()
        .into()
}

/// Checks the mapping of a join field.
pub fn check_mapping(path: &str, v: &J) -> EsResult<()> {
    let failed = |why| crate::mapcheck::failed(EsError::illegal(why));
    if path.contains('.') {
        return Err(failed(format!(
            "join field [{path}] cannot be added inside an object or in a multi-field"
        )));
    }
    let Some(r) = v.get("relations").and_then(|r| r.as_object()) else {
        return Ok(());
    };
    let mut seen = crate::btree::BTreeSet::new();
    if r.values().any(J::is_null) {
        return Err(failed(format!(
            "[relations] of join field [{path}] must map names to names"
        )));
    }
    for (_, c) in linked(Some(&J::Object(r.clone()))) {
        if !seen.insert(c.clone()) {
            return Err(failed(format!("[{c}] cannot have multiple parents")));
        }
    }
    Ok(())
}

/// An index has one join field at most. (`now`: the mapping before the change; those it has stay.)
pub fn check_one(new: &crate::mapping::Mapping, now: Option<&crate::mapping::Mapping>) -> EsResult<()> {
    let is = |f: &&FieldDef| f.declared.as_deref() == Some("join") && f.alias_of.is_none();
    let was = |f: &FieldDef| now.is_some_and(|m| m.fields.get(&f.path).is_some_and(|f| is(&f)));
    let (old, mut names): (Vec<&FieldDef>, Vec<&FieldDef>) = new.fields.values().filter(is).partition(|f| was(f));
    if names.is_empty() || names.len() + old.len() < 2 {
        return Ok(());
    }
    names.extend(old);
    let names: Vec<&str> = names.iter().map(|f| f.path.as_str()).collect();
    Err(EsError::illegal(format!(
        "Only one [parent-join] field can be defined per index, got [{}]",
        names.join(", ")
    )))
}

/// A document parsing error about the join value `v` of field `path` (placed in the document's text later).
fn doc_error(why: String, path: &str, v: &J) -> EsError {
    let mut e = EsError::document_parsing(format!("[{}] failed to parse: {why}", crate::error::DOC_POS));
    e.doc_at = Some(Box::new((path.to_string(), v.clone())));
    e.extra
        .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
    e
}

/// Reads the name and the parent of a join value from what is in it under `key`.
fn read(to: &mut (&mut Option<String>, &mut Option<String>), field: &str, key: &str, v: &J) -> EsResult<()> {
    let unknown = || {
        let why = format!("unknown field name [{key}] in join field [{field}]");
        Err(doc_error(why, field, v))
    };
    match (key, v) {
        (_, J::Object(o)) => return o.iter().try_for_each(|(k, v)| read(to, field, k, v)),
        (_, J::Array(a)) => return a.iter().try_for_each(|v| read(to, field, key, v)),
        (_, J::Null | J::Bool(_)) => {}
        ("name", J::String(s)) => *to.0 = Some(s.clone()),
        ("parent", J::String(s)) => *to.1 = Some(s.clone()),
        ("parent", J::Number(n)) => *to.1 = Some(n.to_string()),
        _ => return unknown(),
    }
    Ok(())
}

/// What one value of a join field indexes: the relation name, and (for a child) the parent field and id.
type Link = (String, Option<(String, String)>);

/// What a document's join value indexes, a list of one like the one in it; `None`: an empty list.
pub fn values(def: &FieldDef, v: &J) -> EsResult<Option<Link>> {
    let mut all: Vec<Link> = Vec::new();
    for v in each(v) {
        let link = value(def, v)?;
        if let Some(twice) = all.first() {
            // (the relation of a child is that of its parent, whose id is stored)
            let rel = twice
                .1
                .as_ref()
                .map_or(format!("{}#{}", def.path, twice.0), |(f, _)| f.clone());
            return Err(EsError::illegal(format!(
                "DocValuesField \"{rel}\" appears more than once in this document (only one value is allowed per field)"
            )));
        }
        all.push(link);
    }
    Ok(all.pop())
}

/// The values in lists of lists.
fn each(v: &J) -> Vec<&J> {
    match v {
        J::Array(a) => a.iter().flat_map(each).collect(),
        v => vec![v],
    }
}

fn value(def: &FieldDef, v: &J) -> EsResult<Link> {
    let field = &def.path;
    let (mut name, mut parent) = (None, None);
    match v {
        J::String(s) => name = Some(s.clone()),
        // (as Elasticsearch reads it: the texts and numbers in it, by the names nearest to them)
        J::Object(_) => read(&mut (&mut name, &mut parent), field, "", v)?,
        _ => {
            return Err(doc_error(
                format!(
                    "[{field}] expected START_OBJECT or VALUE_STRING but was: {}",
                    crate::query::token_name(v)
                ),
                field,
                v,
            ))
        }
    }
    let Some(name) = name else {
        return Err(doc_error(format!("null join name in field [{field}]"), field, v));
    };
    let rels = relations(def);
    let parent_of = rels.iter().find(|(_, c)| *c == name).map(|(p, _)| p.clone());
    let is_parent = rels.iter().any(|(p, _)| *p == name);
    if parent_of.is_none() && !is_parent {
        return Err(doc_error(
            format!("unknown join name [{name}] for field [{field}]"),
            field,
            v,
        ));
    }
    match (parent_of, parent) {
        (Some(p), Some(id)) => Ok((name, Some((format!("{field}#{p}"), id)))),
        (Some(_), None) => Err(doc_error(
            format!("[parent] is missing for join field [{field}]"),
            field,
            v,
        )),
        // (a parent given to one that has none is not looked at)
        (None, _) => Ok((name, None)),
    }
}

/// What a document has in the hidden field `link` of a join field: the id of its parent.
pub fn link_of(mapping: &crate::mapping::Mapping, link: &FieldDef, src: &J) -> Option<String> {
    let join = mapping.get(link.path.split_once('#').filter(|_| link.hidden)?.0)?;
    if join.declared.as_deref() != Some("join") {
        return None;
    }
    let (field, id) = values(join, src.get(&join.path)?).ok()??.1?;
    (field == link.path).then_some(id)
}

/// A child document must be written with a routing (its parent's), as in Elasticsearch.
pub fn routing_check(index: &Index, doc: &J, routed: bool) -> EsResult<()> {
    if routed {
        return Ok(());
    }
    let m = index.mapping();
    for f in m.fields.values().filter(|f| f.declared.as_deref() == Some("join")) {
        let v = doc.get(&f.path);
        let is_child = |v: &&J| {
            let name = v.get("name").and_then(|n| n.as_str());
            name.is_some_and(|n| relations(f).iter().any(|(_, c)| c == n))
        };
        if v.map(each).into_iter().flatten().any(|v| is_child(&v)) {
            return Err(doc_error(
                format!("[routing] is missing for join field [{}]", f.path),
                &f.path,
                v.unwrap_or(&J::Null),
            ));
        }
    }
    Ok(())
}

/// Indices of a target with the same join field.
pub struct Joined {
    pub indices: Vec<String>,
    pub field: String,
    pub relations: Vec<(String, String)>,
    /// `index.max_inner_result_window`, the least of them
    window: u64,
}

/// The indices of a target that the caller may search.
pub(crate) fn indices_of(srv: &Server, target: &str) -> EsResult<Vec<rdb_common::sync::Arc<crate::index::Index>>> {
    let named = match target.starts_with(PIT) {
        true => None,
        false => crate::scope::narrow(srv, "POST", "_search", Some(target))?,
    };
    let target = named.as_deref().unwrap_or(target);
    match target.strip_prefix(PIT) {
        Some(id) => srv.pit_indices(id),
        None => srv.cat().resolve(target, true),
    }
}

/// The join fields of the target, and how many indices it has.
pub fn join_fields(srv: &Server, target: &str) -> EsResult<(Vec<Joined>, usize)> {
    let indices = indices_of(srv, target)?;
    let mut out: Vec<Joined> = Vec::new();
    for i in &indices {
        let m = i.mapping();
        let Some(f) = m.fields.values().find(|f| f.declared.as_deref() == Some("join")) else {
            continue;
        };
        let relations = relations(f);
        let window = crate::nested::inner_window(&i.settings);
        match out.iter_mut().find(|j| j.field == f.path && j.relations == relations) {
            Some(j) => {
                j.indices.push(i.name.clone());
                j.window = j.window.min(window);
            }
            None => out.push(Joined {
                indices: vec![i.name.clone()],
                field: f.path.clone(),
                relations,
                window,
            }),
        }
    }
    Ok((out, indices.len()))
}

/// Before the id of a point in time where a search has it in the place of index names: what is searched for the request
/// inside it goes to the same shards, through the same filters.
pub(crate) const PIT: &str = "\u{0}pit:";

/// What the searches inside a request search. One without index names: the point in time of its body, or everything.
pub(crate) fn target_of(idx: Option<&str>, body: &J) -> String {
    match (idx, body["pit"]["id"].as_str()) {
        (Some(i), _) => i.to_string(),
        (None, Some(id)) => format!("{PIT}{id}"),
        (None, None) => "_all".to_string(),
    }
}

thread_local! {
    static WINDOW: std::cell::RefCell<usize> = const { std::cell::RefCell::new(0) };
    /// the `runtime_mappings` of the request at hand
    static RUNTIME: std::cell::RefCell<Option<J>> = const { std::cell::RefCell::new(None) };
}

/// The window a search of the server itself may have, whatever `index.max_result_window` says.
pub(crate) fn own_window() -> usize {
    WINDOW.with(|w| *w.borrow())
}

/// Until the value is dropped, the searches of this thread are the server's own: `index.max_result_window` does not hold.
pub(crate) fn wide() -> crate::util::Lent<usize> {
    crate::util::lend(&WINDOW, MAX_MATCHES)
}

/// [`search_in`] with a window of the server's own: `index.max_result_window` is a limit for clients.
pub(crate) fn search_wide(srv: &Server, target: &str, body: J) -> EsResult<J> {
    let _window = crate::util::lend(&WINDOW, MAX_MATCHES);
    search_in(srv, target, body)
}

/// A search of `target` for the request it belongs to: an index expression, or a point in time ([`PIT`]).
pub(crate) fn search_in(srv: &Server, target: &str, body: J) -> EsResult<J> {
    search_with(srv, target, vec![], body)
}

/// [`search_wide`] with parameters of the URL.
pub(crate) fn search_wide_with(srv: &Server, target: &str, params: Vec<(String, String)>, body: J) -> EsResult<J> {
    let _window = crate::util::lend(&WINDOW, MAX_MATCHES);
    search_with(srv, target, params, body)
}

/// The searches inside the request `body` know its runtime fields too, until the value is dropped.
pub(crate) fn runtime_of(body: &J) -> crate::util::Lent<Option<J>> {
    let defs = body.get("runtime_mappings").filter(|d| !d.is_null());
    crate::util::lend(&RUNTIME, defs.cloned())
}

fn search_with(srv: &Server, target: &str, mut params: Vec<(String, String)>, mut body: J) -> EsResult<J> {
    if let Some(defs) = RUNTIME.with_borrow(Clone::clone) {
        if body.get("runtime_mappings").is_none() {
            body["runtime_mappings"] = defs;
        }
    }
    let path = match target.strip_prefix(PIT) {
        Some(id) => {
            body["pit"] = json!({ "id": id });
            "/_search".to_string()
        }
        None => {
            // (its names stand for what they do in the request it is a part of)
            params.extend(crate::ixopts::now().params());
            format!("/{}/_search", crate::util::url_encode(target))
        }
    };
    whole(srv.dispatch("POST", &path, params, &body)?)
}

/// The answer of a search inside another one: with a part of its hits the outer one would be wrong without a sign.
/// (A field that some indices do not have fails there, as it always did: they have nothing to give.)
pub(crate) fn whole(res: J) -> EsResult<J> {
    let failures = res["_shards"]["failures"].as_array();
    let failed = failures
        .into_iter()
        .flatten()
        .find(|f| !crate::search::is_unmapped_reason(&f["reason"]));
    if let Some(f) = failed {
        let why = &f["reason"];
        let short = why["type"] == "circuit_breaking_exception";
        return Err(EsError::new(
            match (short, why["type"].as_str()) {
                (true, _) => 429,
                (_, Some("illegal_argument_exception" | "query_shard_exception" | "script_exception")) => 400,
                _ => 503,
            },
            if short {
                "circuit_breaking_exception"
            } else {
                "search_phase_execution_exception"
            },
            format!(
                "an inner search of the request has no answer of the shard [{}] of [{}]: {}",
                f["shard"],
                f["index"].as_str().unwrap_or(""),
                why["reason"].as_str().unwrap_or("")
            ),
        ));
    }
    if res["timed_out"].as_bool() == Some(true) {
        return Err(EsError::new(
            504,
            "timeout_exception",
            "an inner search of the request did not end in the time a search has",
        ));
    }
    Ok(res)
}

fn shard_error(reason: String) -> EsError {
    EsError::new(400, "query_shard_exception", reason)
}

/// A document an inner query matches.
struct Match {
    index: String,
    id: String,
    score: f64,
    /// what it has in the field that was asked for
    link: Option<String>,
}

/// Runs a query and gives every match, with the value of the keyword field `link`. (Nothing else is read of them: the
/// sources of ten thousand children may be of any size.)
fn matches(srv: &Server, target: &str, query: J, scores: bool, link: Option<&str>) -> EsResult<Vec<Match>> {
    let mut req = json!({
        "size": MAX_MATCHES,
        "query": query,
        "track_total_hits": MAX_MATCHES + 1,
        "sort": if scores { json!(["_score"]) } else { json!(["_doc"]) },
        "track_scores": scores,
        "_source": false,
    });
    if let Some(f) = link {
        req["docvalue_fields"] = json!([f]);
    }
    let mut res = search_wide(srv, target, req)?;
    if res["hits"]["total"]["value"].as_u64().unwrap_or(0) > MAX_MATCHES as u64 {
        return Err(EsError::unsupported(format!(
            "join queries whose inner query matches more than {MAX_MATCHES} documents"
        )));
    }
    let hits = res["hits"]["hits"]
        .as_array_mut()
        .map(std::mem::take)
        .unwrap_or_default();
    Ok(hits
        .into_iter()
        .map(|h| Match {
            link: link.and_then(|f| h["fields"][f][0].as_str()).map(String::from),
            index: h["_index"].as_str().unwrap_or_default().to_string(),
            id: h["_id"].as_str().unwrap_or_default().to_string(),
            score: h["_score"].as_f64().unwrap_or(1.0),
        })
        .collect())
}

/// Any of the queries, of which a document matches one at most.
fn any(mut list: Vec<J>) -> J {
    match list.len() {
        0 => json!({"match_none": {}}),
        1 => list.remove(0),
        _ => json!({"bool": {"should": list, "minimum_should_match": 1}}),
    }
}

/// As many clauses as this may have a score of their own in a `bool`; more go into a list ([`crate::query::Listed`]).
const CLAUSES: usize = 1000;

/// [`scored`] in each index: `ids` are those found in it. `indices`: more than one was searched.
pub(crate) fn scored_in(
    found: indexmap::IndexMap<String, Vec<(String, f64)>>,
    indices: bool,
    field: Option<&str>,
    (boost, constant): (f64, bool),
    filter: Option<J>,
) -> J {
    let listed = !constant && found.values().map(Vec::len).sum::<usize>() > CLAUSES;
    let each = found
        .into_iter()
        .filter(|(_, ids)| !ids.is_empty())
        .map(|(index, ids)| {
            let mut filters: Vec<J> = filter.clone().into_iter().collect();
            if indices {
                filters.push(json!({"term": {"_index": index}}));
            }
            if !listed {
                return scored(ids, field, boost, constant, filters);
            }
            let ids: Vec<(String, f64)> = ids.into_iter().map(|(id, s)| (id, s * boost)).collect();
            json!({"bool": {"must": [crate::query::Listed::json(Some(&index), field, &ids)], "filter": filters}})
        });
    any(each.collect())
}

/// Documents among `ids` (by `field`, or by `_id` when `field` is None), each scored with its own score.
fn scored(ids: Vec<(String, f64)>, field: Option<&str>, boost: f64, constant: bool, mut filters: Vec<J>) -> J {
    let by = |values: Vec<&String>| match field {
        Some(f) => json!({"terms": {f: values}}),
        None => json!({"ids": {"values": values}}),
    };
    if constant {
        let values: Vec<&String> = ids.iter().map(|(i, _)| i).collect();
        filters.insert(0, by(values));
        return json!({"constant_score": {"filter": {"bool": {"filter": filters}}, "boost": boost}});
    }
    let should: Vec<J> = ids
        .iter()
        .map(|(id, s)| json!({"constant_score": {"filter": by(vec![id]), "boost": s * boost}}))
        .collect();
    json!({"bool": {"should": should, "minimum_should_match": 1, "filter": filters}})
}

/// The options of a join query. A null is none, and a list is read as the last value in it, as Elasticsearch reads them;
/// `parent_id` takes neither.
fn opts<'a>(name: &str, body: &'a J, allowed: &[&str]) -> EsResult<Cow<'a, J>> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing(format!("[{name}] query malformed, no start_object after query name")))?;
    let unknown = |k: &str| EsError::parsing(format!("[{name}] query does not support [{k}]"));
    let objects = |k: &str| matches!(k, "query" | "inner_hits");
    let mut plain = Cow::Borrowed(body);
    for (k, v) in o {
        if k == "inner_hits" && name == "parent_id" {
            return Err(EsError::unsupported(format!("[{name}] inner_hits")));
        }
        let odd = match v {
            J::Null => true,
            J::Object(_) | J::Array(_) => !objects(k),
            _ => false,
        };
        if odd {
            let last = match name {
                "parent_id" => return Err(unknown(k)),
                _ => last_of(v).ok_or_else(|| unknown(k))?,
            };
            if let Some(o) = plain.to_mut().as_object_mut() {
                match last {
                    J::Null => o.shift_remove(k),
                    v => o.insert(k.clone(), v.clone()),
                };
            }
            if last.is_null() {
                continue;
            }
        }
        if k != "inner_hits" && !allowed.contains(&k.as_str()) {
            return Err(unknown(k));
        }
    }
    Ok(plain)
}

/// The last value of a list that is not null; `None` when there are objects in it.
fn last_of(v: &J) -> Option<&J> {
    match v {
        J::Object(_) => None,
        J::Array(a) => a.iter().try_fold(&J::Null, |was, v| {
            let v = last_of(v)?;
            Some(if v.is_null() { was } else { v })
        }),
        v => Some(v),
    }
}

/// An option that is a text, a number or a flag read as one.
fn text(o: &J, key: &str) -> Option<String> {
    o.get(key).map(crate::mapping::json_word)
}

/// The query of a join query.
fn inner_query(name: &str, o: &J) -> EsResult<J> {
    match o.get("query") {
        None => Err(EsError::illegal(format!("[{name}] requires 'query' field"))),
        Some(J::Object(q)) if q.is_empty() => Err(EsError::empty_clause(&format!("{name}\0query"))),
        Some(q) => Ok(q.clone()),
    }
}

fn named(mut q: J, o: &J) -> J {
    if let Some(n) = text(o, "_name") {
        q = json!({"bool": {"must": [q], "_name": n}});
    }
    q
}

/// The `inner_hits` of a join query, filled in after the search (see [`fill_inner_hits`]).
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct InnerSpec {
    name: String,
    /// the indices with this join field
    indices: Vec<String>,
    /// `true`: the children of each hit; `false`: its parent
    children: bool,
    field: String,
    /// the type of the inner documents
    typ: String,
    /// the parent relation of the children (`has_child`)
    parent: String,
    query: J,
    opts: Map<String, J>,
}

thread_local! {
    static INNER: std::cell::RefCell<Vec<InnerSpec>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Runs a rewrite; with its result the inner hits the join queries in it asked for (searches nest: those of
/// enclosing ones are kept aside).
pub fn with_inner<T>(f: impl FnOnce() -> T) -> (T, Vec<InnerSpec>) {
    let kept = crate::util::lend(&INNER, Vec::new());
    let r = f();
    (r, kept.end().unwrap_or_default())
}

/// `query` without the inner hits of the joins in it, once they are looked at. A search that only finds documents shows
/// none, and one that makes them for its own hits runs the joins below it again: twice as many searches at each level.
fn without_inner(query: &J, most: u64) -> EsResult<J> {
    fn drop_them(v: &mut J, most: u64) -> EsResult<()> {
        match v {
            J::Array(a) => a.iter_mut().try_for_each(|v| drop_them(v, most)),
            J::Object(o) => o.iter_mut().try_for_each(|(k, v)| {
                if matches!(k.as_str(), "has_child" | "has_parent") && v.get("query").is_some_and(J::is_object) {
                    let typ = text(v, "type").or_else(|| text(v, "parent_type"));
                    inner_options(v, &typ.unwrap_or_default(), most)?;
                    v.as_object_mut().map(|o| o.shift_remove("inner_hits"));
                }
                // (still looked at, but none are read)
                if let ("nested", Some(J::Object(inner))) = (k.as_str(), v.get_mut("inner_hits")) {
                    inner.insert("size".into(), 0.into());
                    inner.shift_remove("from");
                }
                drop_them(v, most)
            }),
            _ => Ok(()),
        }
    }
    let mut query = query.clone();
    drop_them(&mut query, most)?;
    Ok(query)
}

fn want_inner(o: &J, children: bool, of: &Joined, typ: &str, parent: &str, query: &J) -> EsResult<()> {
    let Some((name, opts)) = inner_options(o, typ, of.window)? else {
        return Ok(());
    };
    INNER.with(|v| {
        let mut v = v.borrow_mut();
        // (the query for another index may have one of this name)
        let same = |s: &InnerSpec| s.name == name && s.indices.iter().any(|i| of.indices.contains(i));
        if v.iter().any(same) {
            return Err(twice(&name));
        }
        v.push(InnerSpec {
            name,
            indices: of.indices.clone(),
            children,
            field: of.field.clone(),
            typ: typ.to_string(),
            parent: parent.to_string(),
            query: query.clone(),
            opts,
        });
        Ok(())
    })
}

fn twice(name: &str) -> EsError {
    EsError::illegal(format!("[inner_hits] already contains an entry for key [{name}]"))
}

/// Whether the `inner_hits` of nested queries have the names of those of join queries.
pub fn check_names(specs: &[InnerSpec], nested: &[std::sync::Arc<crate::nested::NestedQ>]) -> EsResult<()> {
    let names = nested.iter().filter_map(|n| n.inner_name());
    let same = |n: &&str| specs.iter().any(|s| s.name == *n);
    names.into_iter().find(same).map_or(Ok(()), |n| Err(twice(n)))
}

/// The name and the options of the `inner_hits` of a join.
fn inner_options(o: &J, typ: &str, most: u64) -> EsResult<Option<(String, Map<String, J>)>> {
    let Some(ih) = o.get("inner_hits") else { return Ok(None) };
    let opts = ih
        .as_object()
        .cloned()
        .ok_or_else(|| EsError::parsing("[inner_hits] must be an object"))?;
    for k in opts.keys() {
        if !matches!(
            k.as_str(),
            "name" | "from" | "size" | "sort" | "_source" | "version" | "seq_no_primary_term"
        ) {
            return Err(EsError::unsupported(format!(
                "[inner_hits] option [{k}] of a join query"
            )));
        }
    }
    let name = opts.get("name").and_then(|n| n.as_str()).unwrap_or(typ).to_string();
    let whole = |k: &str, default: u64| match opts.get(k) {
        None => Ok(default),
        Some(v) => crate::mapping::num(Some(v))
            .ok_or_else(|| EsError::parsing(format!("[inner_hits] failed to parse field [{k}]"))),
    };
    let window = whole("from", 0)?.saturating_add(whole("size", 3)?);
    if window > most {
        return Err(EsError::illegal(format!(
            "Inner result window is too large, the inner hit definition's [{}]'s from + size must be less than or equal to: [{most}] but was [{window}]. This limit can be set by changing the [index.max_inner_result_window] index level setting.",
            opts.get("name").and_then(J::as_str).unwrap_or("null")
        )));
    }
    Ok(Some((name, opts)))
}

/// So many searches the inner hits within the inner hits of one request may take: each level has them for every hit of the
/// one above. (Those of the first level are as many as the hits asked for.)
const MAX_INNER_SEARCHES: usize = 10_000;

thread_local! {
    /// How deep the thread is in [`fill_inner_hits`], and how many searches that took.
    static SEARCHES: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// Counts one search more for the inner hits of the request under way.
fn one_more() -> EsResult<()> {
    let (deep, n) = SEARCHES.get();
    if deep <= 1 {
        return Ok(());
    }
    SEARCHES.set((deep, n + 1));
    if n >= MAX_INNER_SEARCHES {
        return Err(EsError::illegal(format!(
            "[inner_hits] of the join queries take more than [{MAX_INNER_SEARCHES}] searches: ask for fewer hits, or for \
             fewer of them in each other"
        )));
    }
    Ok(())
}

/// So many hits get their inner hits by one search, and it may give so many of them.
const TOGETHER: usize = 100;
const TOGETHER_FOUND: usize = 1000;

/// Adds the inner hits of join queries to the hits of a search response.
pub fn fill_inner_hits(srv: &Server, target: &str, out: &mut J, specs: &[InnerSpec]) -> EsResult<()> {
    if specs.is_empty() {
        return Ok(());
    }
    let Some(hits) = out.pointer_mut("/hits/hits").and_then(|h| h.as_array_mut()) else {
        return Ok(());
    };
    struct Back;
    impl Drop for Back {
        fn drop(&mut self) {
            let (deep, n) = SEARCHES.get();
            SEARCHES.set((deep - 1, if deep == 1 { 0 } else { n }));
        }
    }
    let (deep, n) = SEARCHES.get();
    SEARCHES.set((deep + 1, n));
    let _back = Back;
    let mut by_index: indexmap::IndexMap<String, Vec<&mut J>> = Default::default();
    for h in hits {
        let index = h["_index"].as_str().unwrap_or(target).to_string();
        by_index.entry(index).or_default().push(h);
    }
    for (index, mut hits) in by_index {
        for some in hits.chunks_mut(TOGETHER) {
            let own = |h: &J| {
                let of = |k: &str| h[k].as_str().unwrap_or_default().to_string();
                (of("_id"), of("_routing"))
            };
            let docs: Vec<(String, String)> = some.iter().map(|h| own(h)).collect();
            let mut all: Vec<Map<String, J>> = docs.iter().map(|_| Map::new()).collect();
            for s in specs {
                let found = match s.indices.contains(&index) {
                    true => s.of_hits(srv, target, &index, &docs)?,
                    // (another join field asks for hits of this index under the same name)
                    false if specs.iter().any(|o| o.name == s.name && o.indices.contains(&index)) => continue,
                    false => docs.iter().map(|_| no_hits()).collect(),
                };
                for (to, hits) in all.iter_mut().zip(found) {
                    to.insert(s.name.clone(), json!({ "hits": hits }));
                }
            }
            for (h, all) in some.iter_mut().zip(all) {
                // (beside those of nested objects and of `collapse`)
                match h.get_mut("inner_hits").and_then(J::as_object_mut) {
                    Some(there) => there.extend(all),
                    None => h["inner_hits"] = J::Object(all),
                }
            }
        }
    }
    Ok(())
}

fn no_hits() -> J {
    json!({"total": {"value": 0, "relation": "eq"}, "max_score": null, "hits": []})
}

impl InnerSpec {
    /// The inner hits of documents of `index`, given by id and routing.
    fn of_hits(&self, srv: &Server, target: &str, index: &str, docs: &[(String, String)]) -> EsResult<Vec<J>> {
        // what links a document to its inner hits: its id, or that of its parent
        let links: Vec<Option<String>> = match self.children {
            true => docs.iter().map(|(id, _)| Some(id.clone())).collect(),
            false => self.parents(srv, target, index, docs)?,
        };
        let mut asked: Vec<&String> = links.iter().flatten().collect();
        asked.sort_unstable();
        asked.dedup();
        if asked.is_empty() {
            return Ok(links.iter().map(|_| no_hits()).collect());
        }
        let found = match self.together(srv, target, index, &asked)? {
            Some(found) => found,
            // (documents with very many children: each on its own)
            None => {
                let one = |id: &&String| Ok(((*id).clone(), self.page(srv, target, index, id)?));
                asked.iter().map(one).collect::<EsResult<_>>()?
            }
        };
        let of = |l: &Option<String>| l.as_ref().and_then(|l| found.get(l)).cloned().unwrap_or_else(no_hits);
        Ok(links.iter().map(of).collect())
    }

    fn page_bounds(&self) -> (usize, usize) {
        let of = |k: &str| crate::mapping::num(self.opts.get(k)).map(|n| n as usize);
        (of("from").unwrap_or(0), of("size").unwrap_or(3))
    }

    fn request(&self, link: J) -> J {
        let mut req = json!({
            "query": {"bool": {"must": [self.query], "filter": [{"term": {self.field.clone(): self.typ}}, link]}},
            "track_total_hits": true,
        });
        for k in ["sort", "_source", "version", "seq_no_primary_term"] {
            if let Some(v) = self.opts.get(k) {
                req[k] = v.clone();
            }
        }
        req
    }

    /// The keyword field in which a child has the id of its parent.
    fn link(&self) -> String {
        match self.children {
            true => format!("{}#{}", self.field, self.parent),
            false => format!("{}#{}", self.field, self.typ),
        }
    }

    /// The inner hits of one document (`id`: its own, or that of its parent).
    fn page(&self, srv: &Server, target: &str, index: &str, id: &str) -> EsResult<J> {
        let mut req = self.request(match self.children {
            true => json!({"term": {self.link(): id}}),
            false => json!({"ids": {"values": [id]}}),
        });
        let (from, size) = self.page_bounds();
        req["from"] = from.into();
        req["size"] = size.into();
        one_more()?;
        Ok(search_of(srv, target, index, req)?["hits"].take())
    }

    /// The inner hits of many documents by one search; `None`: they have too many.
    fn together(
        &self,
        srv: &Server,
        target: &str,
        index: &str,
        ids: &[&String],
    ) -> EsResult<Option<std::collections::HashMap<String, J>>> {
        let link = self.link();
        let mut req = match self.children {
            true => {
                let mut req = self.request(json!({"terms": {link.clone(): ids}}));
                req["docvalue_fields"] = json!([link]);
                req
            }
            false => self.request(json!({"ids": {"values": ids}})),
        };
        let (from, size) = self.page_bounds();
        // (how many there are, before any of them is read; a child has one parent)
        let n = match self.children {
            false => TOGETHER_FOUND,
            true => {
                let mut count = req.clone();
                count["size"] = 0.into();
                count["query"] = without_inner(&count["query"], u64::MAX)?;
                count
                    .as_object_mut()
                    .map(|o| (o.remove("sort"), o.remove("docvalue_fields")));
                let n = search_of(srv, target, index, count)?["hits"]["total"]["value"].as_u64();
                n.unwrap_or(0) as usize
            }
        };
        if n > TOGETHER_FOUND || (ids.len() == 1 && self.children && n > from + size) {
            return Ok(None);
        }
        req["size"] = n.max(1).into();
        one_more()?;
        // (the joins in this one have their hits looked up for what is shown of it, see below)
        let whole = req["query"].clone();
        req["query"] = without_inner(&whole, u64::MAX)?;
        let nested = req["query"] != whole;
        let mut res = search_of(srv, target, index, req)?;
        let all = res["hits"]["hits"]
            .as_array_mut()
            .map(std::mem::take)
            .unwrap_or_default();
        let mut by: std::collections::HashMap<String, Vec<J>> = Default::default();
        for mut h in all {
            let id = match self.children {
                true => {
                    let id = h["fields"][&link][0].as_str().unwrap_or_default().to_string();
                    h.as_object_mut().map(|o| o.remove("fields"));
                    id
                }
                false => h["_id"].as_str().unwrap_or_default().to_string(),
            };
            by.entry(id).or_default().push(h);
        }
        let page = |hits: Vec<J>| {
            let total = hits.len();
            // (nothing is scored for a page of nothing)
            let best = hits
                .iter()
                .filter(|_| size > 0)
                .filter_map(|h| h["_score"].as_f64())
                .reduce(f64::max);
            let best = best.map_or(J::Null, |b| {
                hits.iter()
                    .map(|h| &h["_score"])
                    .find(|s| s.as_f64() == Some(b))
                    .cloned()
                    .unwrap_or(J::Null)
            });
            let hits: Vec<J> = hits.into_iter().skip(from).take(size).collect();
            json!({"total": {"value": total, "relation": "eq"}, "max_score": best, "hits": hits})
        };
        let mut found: std::collections::HashMap<String, J> =
            by.into_iter().map(|(id, hits)| (id, page(hits))).collect();
        if nested {
            let hits = found.values_mut().filter_map(|p| p["hits"].as_array_mut()).flatten();
            self.fill_shown(srv, target, index, hits.collect())?;
        }
        Ok(Some(found))
    }

    /// The inner hits of the joins within this one, for the `hits` of it that are shown.
    fn fill_shown(&self, srv: &Server, target: &str, index: &str, mut hits: Vec<&mut J>) -> EsResult<()> {
        let key = |h: &J| {
            let of = |k: &str| h[k].as_str().unwrap_or_default().to_string();
            (of("_id"), of("_routing"))
        };
        for some in hits.chunks_mut(TOGETHER_FOUND) {
            let ids: Vec<String> = some.iter().map(|h| key(h).0).collect();
            // (documents of one id may be on several shards)
            let req = json!({
                "query": {"bool": {
                    "must": [self.query],
                    "filter": [{"term": {self.field.clone(): self.typ}}, {"ids": {"values": ids}}],
                }},
                "size": MAX_MATCHES, "_source": false, "sort": ["_doc"],
            });
            one_more()?;
            let mut res = search_of(srv, target, index, req)?;
            let mut by: std::collections::HashMap<(String, String), J> = Default::default();
            for h in res["hits"]["hits"].as_array_mut().into_iter().flatten() {
                let inner = h["inner_hits"].take();
                by.insert(key(h), inner);
            }
            for h in some {
                if let Some(inner) = by.get(&key(h)).filter(|i| !i.is_null()) {
                    match (h.get_mut("inner_hits").and_then(J::as_object_mut), inner) {
                        (Some(there), J::Object(all)) => there.extend(all.clone()),
                        _ => h["inner_hits"] = inner.clone(),
                    }
                }
            }
        }
        Ok(())
    }

    /// The parents of children.
    fn parents(
        &self,
        srv: &Server,
        target: &str,
        index: &str,
        docs: &[(String, String)],
    ) -> EsResult<Vec<Option<String>>> {
        let ids: Vec<&String> = docs.iter().map(|d| &d.0).collect();
        let link = self.link();
        let req = json!({
            "query": {"bool": {"filter": [{"ids": {"values": ids}}, {"exists": {"field": link}}]}},
            "size": MAX_MATCHES, "_source": false, "docvalue_fields": [link], "sort": ["_doc"],
        });
        let res = search_of(srv, target, index, req)?;
        // (documents of one id on several shards have routings of their own)
        let mut by: std::collections::HashMap<(&str, &str), &str> = Default::default();
        for h in res["hits"]["hits"].as_array().into_iter().flatten() {
            if let (Some(id), Some(parent)) = (h["_id"].as_str(), h["fields"][&link][0].as_str()) {
                by.insert((id, h["_routing"].as_str().unwrap_or("")), parent);
            }
        }
        let of = |d: &(String, String)| by.get(&(d.0.as_str(), d.1.as_str())).map(|p| p.to_string());
        Ok(docs.iter().map(of).collect())
    }
}

/// A search of one index of `target`, at the same point in time.
fn search_of(srv: &Server, target: &str, index: &str, mut req: J) -> EsResult<J> {
    // (by the name that was asked for: an alias may have a filter, and be all the caller may read)
    if let Some(J::Array(f)) = req.pointer_mut("/query/bool/filter") {
        f.push(json!({"term": {"_index": index}}));
    }
    search_wide(srv, target, req)
}

/// The join fields of the target that `fits` chooses, or the error of a query of this name.
fn fitting(
    srv: &Server,
    target: &str,
    name: &str,
    ignore: bool,
    (typ, what): (&str, &str),
    fits: impl Fn(&Joined) -> bool,
) -> EsResult<(Vec<Joined>, usize)> {
    let (mut all, n) = join_fields(srv, target)?;
    let field = all.first().map(|j| j.field.clone());
    all.retain(fits);
    if all.is_empty() && !ignore {
        return Err(shard_error(match field {
            None => format!("[{name}] no join field has been configured"),
            Some(_) if name == "parent_id" => format!("[{name}] no relation found for {what} [{typ}]"),
            Some(field) => format!("[{name}] join field [{field}] doesn't hold [{typ}] as a {what}"),
        }));
    }
    Ok((all, n))
}

impl Joined {
    /// The parent relation of a child.
    fn parent_of(&self, child: &str) -> Option<&str> {
        self.relations.iter().find(|(_, c)| c == child).map(|(p, _)| p.as_str())
    }

    /// The query for the documents of type `typ` that `inner` matches, among `n` indices.
    fn inner(&self, typ: &str, inner: &J, n: usize) -> J {
        let mut filter = vec![json!({"term": {self.field.clone(): typ}})];
        if self.indices.len() < n {
            filter.push(json!({"terms": {"_index": self.indices}}));
        }
        json!({"bool": {"must": [inner], "filter": filter}})
    }
}

/// An option that is true or false; an empty text is false, as in Elasticsearch.
fn flag(name: &str, body: &J, key: &str) -> EsResult<bool> {
    if body.get(key).and_then(J::as_str) == Some("") {
        return Ok(false);
    }
    Ok(crate::query::bool_option(name, body, key)?.unwrap_or(false))
}

/// `has_child` → the parents of the children the inner query matches.
pub fn has_child(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    let o = opts(
        "has_child",
        body,
        &[
            "type",
            "query",
            "score_mode",
            "min_children",
            "max_children",
            "ignore_unmapped",
            "boost",
            "_name",
        ],
    )?;
    let o = &*o;
    let typ = text(o, "type").ok_or_else(|| EsError::illegal("[has_child] requires 'type' field"))?;
    let typ = typ.as_str();
    let inner = inner_query("has_child", o)?;
    let boost = f64::from(crate::query::boost_in("has_child", o)?);
    let mode = match o.get("score_mode") {
        None | Some(J::Null) => "none".to_string(),
        Some(m) => crate::mapping::json_word(m),
    };
    let mode = mode.as_str();
    if !matches!(mode, "none" | "avg" | "max" | "min" | "sum") {
        return Err(EsError::illegal(format!(
            "No score mode for child query [{mode}] found"
        )));
    }
    let count = |key: &str, or: i32| match crate::query::int_option("has_child", o, key, or)? {
        n if n > 0 => Ok(n as u64),
        _ => Err(EsError::illegal(format!("[has_child] requires positive '{key}' field"))),
    };
    let min = count("min_children", 1)?;
    let max = count("max_children", i32::MAX)?;
    if max < min {
        return Err(EsError::illegal(
            "[has_child] 'max_children' is less than 'min_children'",
        ));
    }
    let ignore = flag("has_child", o, "ignore_unmapped")?;
    let (fields, n) = fitting(srv, target, "has_child", ignore, (typ, "child"), |j| {
        j.parent_of(typ).is_some()
    })?;
    let mut list = Vec::new();
    for j in &fields {
        let parent = j.parent_of(typ).unwrap_or_default();
        want_inner(o, true, j, typ, parent, &inner)?;
        let bare = without_inner(&inner, j.window)?;
        let link = format!("{}#{parent}", j.field);
        let found = matches(srv, target, j.inner(typ, &bare, n), mode != "none", Some(&link))?;
        // per parent: the scores of its children
        let mut per: indexmap::IndexMap<(String, String), Vec<f64>> = Default::default();
        for m in found {
            if let Some(p) = m.link {
                per.entry((m.index, p)).or_default().push(m.score);
            }
        }
        let mut ids: indexmap::IndexMap<String, Vec<(String, f64)>> = Default::default();
        for ((index, id), s) in per {
            let children = s.len() as u64;
            if children < min || children > max {
                continue;
            }
            let score = match mode {
                "sum" => s.iter().sum(),
                "max" => s.iter().cloned().fold(f64::MIN, f64::max),
                "min" => s.iter().cloned().fold(f64::MAX, f64::min),
                "avg" => s.iter().sum::<f64>() / children as f64,
                _ => 1.0,
            };
            ids.entry(index).or_default().push((id, score as f32 as f64));
        }
        let filter = json!({"term": {j.field.clone(): parent}});
        list.push(scored_in(ids, n > 1, None, (boost, mode == "none"), Some(filter)));
    }
    Ok(named(any(list), o))
}

/// `has_parent` → the children of the parents the inner query matches.
pub fn has_parent(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    let o = opts(
        "has_parent",
        body,
        &["parent_type", "query", "score", "ignore_unmapped", "boost", "_name"],
    )?;
    let o = &*o;
    let typ = text(o, "parent_type").ok_or_else(|| EsError::illegal("[has_parent] requires 'parent_type' field"))?;
    let typ = typ.as_str();
    let inner = inner_query("has_parent", o)?;
    let boost = f64::from(crate::query::boost_in("has_parent", o)?);
    let score = flag("has_parent", o, "score")?;
    let ignore = flag("has_parent", o, "ignore_unmapped")?;
    let is_parent = |j: &Joined| j.relations.iter().any(|(p, _)| p == typ);
    let (fields, n) = fitting(srv, target, "has_parent", ignore, (typ, "parent"), is_parent)?;
    let mut list = Vec::new();
    for j in &fields {
        let children = j.relations.iter().filter(|(p, _)| p == typ);
        let children: Vec<&String> = children.map(|(_, c)| c).collect();
        want_inner(o, false, j, typ, "", &inner)?;
        let bare = without_inner(&inner, j.window)?;
        let mut ids: indexmap::IndexMap<String, Vec<(String, f64)>> = Default::default();
        for m in matches(srv, target, j.inner(typ, &bare, n), score, None)? {
            ids.entry(m.index).or_default().push((m.id, m.score));
        }
        let link = format!("{}#{typ}", j.field);
        let filter = json!({"terms": {j.field.clone(): children}});
        list.push(scored_in(ids, n > 1, Some(&link), (boost, !score), Some(filter)));
    }
    Ok(named(any(list), o))
}

/// `parent_id` → the children of one parent.
pub fn parent_id(srv: &Server, target: &str, body: &J) -> EsResult<J> {
    let o = opts("parent_id", body, &["type", "id", "ignore_unmapped", "boost", "_name"])?;
    let o = &*o;
    let typ = text(o, "type").ok_or_else(|| EsError::illegal("[parent_id] requires 'type' field"))?;
    let typ = typ.as_str();
    let id = text(o, "id").ok_or_else(|| EsError::illegal("[parent_id] requires 'id' field"))?;
    let ignore = flag("parent_id", o, "ignore_unmapped")?;
    let boost = crate::query::boost_in("parent_id", o)?;
    let (fields, n) = fitting(srv, target, "parent_id", ignore, (typ, "child"), |j| {
        j.parent_of(typ).is_some()
    })?;
    let list = fields.iter().map(|j| {
        let link = format!("{}#{}", j.field, j.parent_of(typ).unwrap_or_default());
        let mut term = json!({"term": {link.clone(): {"value": id}}});
        if boost != 1.0 {
            term["term"][&link]["boost"] = json!(boost);
        }
        j.inner(typ, &term, n)
    });
    Ok(named(any(list.collect()), o))
}

#[cfg(test)]
mod whole_tests {
    use super::*;

    #[test]
    fn a_part_of_an_inner_search_is_no_answer() {
        let of = |shards: J, late: bool| whole(json!({"_shards": shards, "timed_out": late, "hits": {"hits": [1]}}));
        let failed =
            |typ: &str| json!({"failures": [{"shard": 1, "index": "i", "reason": {"type": typ, "reason": "r"}}]});
        assert!(of(json!({"failed": 0}), false).is_ok());
        // (only a sort on a field an index does not have leaves out nothing)
        let mut unmapped = failed("query_shard_exception");
        assert_eq!(of(unmapped.clone(), false).unwrap_err().status, 400);
        unmapped["failures"][0]["reason"]["reason"] = json!("No mapping found for [f] in order to sort on");
        assert!(of(unmapped, false).is_ok());
        assert_eq!(of(failed("circuit_breaking_exception"), false).unwrap_err().status, 429);
        assert_eq!(of(failed("i_o_exception"), false).unwrap_err().status, 503);
        assert_eq!(of(json!({"failed": 0}), true).unwrap_err().status, 504);
    }
}
