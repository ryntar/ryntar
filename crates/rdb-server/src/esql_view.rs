//! Views (`_query/view`): queries kept under a name that stands where the name of an index does. The commands of the
//! view come before those of the query that names it.
use super::parse::{Cmd, Parser};
use super::*;
use crate::http::{Request, Response};

pub(super) const SECTION: &str = "esql_views";
const MOST: usize = 500;
const LONGEST: usize = 10_000;
/// how many views may stand in one another
const DEEPEST: usize = 10;

thread_local! {
    /// where the text of each view begins in the text of the query, and its name
    static TEXTS: std::cell::RefCell<Vec<(usize, String)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The view that has the place `at`, and where its text begins.
pub(super) fn at(at: usize) -> Option<(usize, String)> {
    TEXTS.with(|t| t.borrow().iter().rfind(|t| t.0 <= at).cloned())
}

pub(super) fn none_yet() {
    TEXTS.with(|t| t.borrow_mut().clear());
}

fn query_of(srv: &Server, name: &str) -> Option<String> {
    srv.meta_doc(SECTION, name)?["query"].as_str().map(String::from)
}

pub(crate) fn is_in(meta: &crate::index::MetaDocs, name: &str) -> bool {
    meta.get(SECTION).is_some_and(|s| s.contains_key(name))
}

/// The error that says an index can not have the name of a view.
pub(crate) fn is_a_view(name: &str) -> EsError {
    EsError::new(
        400,
        "invalid_index_name_exception",
        format!("Invalid index name [{name}], already exists as an ESQL view"),
    )
}

pub(crate) fn name_taken(meta: &crate::index::MetaDocs, name: &str) -> EsResult<()> {
    match is_in(meta, name) {
        true => Err(is_a_view(name)),
        false => Ok(()),
    }
}

fn full() -> EsError {
    EsError::illegal(format!(
        "cannot add view, the maximum number of views is reached: {MOST}"
    ))
}

/// Keeps a view, unless something else has its name by now: what that is.
fn keep(srv: &Server, name: &str, query: &str) -> EsResult<Option<String>> {
    let body = json!({ "query": query });
    if let Some(n) = srv.node.get() {
        // (one of 1.3 finds no views, and gives their names to aliases and indices)
        n.none_older("keeping a view")?;
        let mut c = json!({"op": "meta_put", "section": SECTION, "name": name, "body": body});
        // (the masters look at the names)
        c["unique"] = true.into();
        // (and count them, if they know how)
        if n.masters_know(6) {
            c["most"] = MOST.into();
        }
        let r = n.propose_sync(c)?;
        if r["error"] == "full" {
            return Err(full());
        }
        return Ok(r["what"].as_str().map(String::from));
    }
    let mut cat = srv.cat_mut();
    let what = match () {
        () if cat.indices.contains_key(name) => "concrete index",
        () if cat.aliases.contains_key(name) => "alias",
        () if crate::datastream::is_in(&cat.meta, name) => "data stream",
        () => {
            let of = cat.meta.entry(SECTION.to_string()).or_default();
            if of.len() >= MOST && !of.contains_key(name) {
                return Err(full());
            }
            of.insert(name.to_string(), Arc::new(body));
            cat.put();
            return Ok(None);
        }
    };
    Ok(Some(what.into()))
}

/// The query with the views its first command names put before it: the texts one after another, and the commands.
/// `deprecated`: what is told of words in them that are no longer to be used.
pub(super) fn expand(
    srv: &Server,
    text: &str,
    cmds: Vec<Cmd>,
    spans: Vec<Src>,
    deprecated: &mut Vec<String>,
) -> EsResult<Expanded> {
    let mut text = text.to_string();
    if !srv.with_meta(SECTION, |m| m.is_some_and(|m| !m.is_empty())) {
        return Ok((text, cmds, spans));
    }
    let mut open = Open {
        seen: Vec::new(),
        count: 0,
        deprecated,
    };
    let (cmds, spans) = opened(srv, &mut text, cmds, spans, &mut open)?;
    Ok((text, cmds, spans))
}

pub(super) type Expanded = (String, Vec<Cmd>, Vec<Src>);

/// What is known while views are opened.
struct Open<'a> {
    /// the views these commands are of, from the outermost one on
    seen: Vec<String>,
    /// the views opened so far
    count: usize,
    deprecated: &'a mut Vec<String>,
}

fn opened(
    srv: &Server,
    text: &mut String,
    mut cmds: Vec<Cmd>,
    mut spans: Vec<Src>,
    open: &mut Open,
) -> EsResult<(Vec<Cmd>, Vec<Src>)> {
    let begun = open.seen.len();
    while let Some(Cmd::From(names, metas)) = cmds.first() {
        let Some((mut views, others)) = named(srv, names)? else {
            break;
        };
        if views.len() != 1 || !others.is_empty() {
            let metas = metas.clone();
            let mut arms = Vec::with_capacity(views.len() + 1);
            if !others.is_empty() {
                arms.push((vec![Cmd::From(others, metas.clone())], vec![spans[0]]));
            }
            for v in views {
                let one = vec![Cmd::From(vec![v], metas.clone())];
                arms.push(opened(srv, text, one, vec![spans[0]], open)?);
            }
            cmds[0] = Cmd::Union(next_same(), arms);
            break;
        }
        let Some(name) = views.pop() else { break };
        let chain = || open.seen.join(" -> ");
        if open.seen.contains(&name) {
            return Err(refused(format!("circular view reference '{name}': {}", chain())));
        }
        let Some(query) = query_of(srv, &name) else { break };
        open.count += 1;
        if open.count > MOST {
            return Err(refused(format!("The query has more than {MOST} views in it")));
        }
        open.seen.push(name.clone());
        if open.seen.len() > DEEPEST {
            return Err(refused(format!(
                "The maximum allowed view depth of {DEEPEST} has been exceeded: {}",
                open.seen.join(" -> ")
            )));
        }
        let metas = metas.clone();
        text.push('\n');
        let from = text.len();
        text.push_str(&query);
        TEXTS.with(|t| t.borrow_mut().push((from, name)));
        let params = Params::default();
        let mut parser = Parser::after(text, from, &params)?;
        let mut all = parser.query()?;
        for told in std::mem::take(&mut parser.deprecated) {
            if !open.deprecated.contains(&told) {
                open.deprecated.push(told);
            }
        }
        let mut places = std::mem::take(&mut parser.spans);
        // (what the view does not tell of its documents is not known after it)
        if !metas.is_empty() {
            all.push(Cmd::Absent(metas));
            places.push(spans[0]);
        }
        all.extend(cmds.drain(1..));
        places.extend(spans.drain(1..));
        (cmds, spans) = (all, places);
    }
    open.seen.truncate(begun);
    Ok((cmds, spans))
}

fn refused(why: String) -> EsError {
    EsError::new(400, "verification_exception", why)
}

/// The views that the names of a `FROM` stand for, and the names that are of indices. `None`: all are of indices.
fn named(srv: &Server, names: &[String]) -> EsResult<Option<(Vec<String>, Vec<String>)>> {
    let mut found: Vec<String> = Vec::new();
    let mut others: Vec<String> = Vec::new();
    // (whether any name is that of a view or of nothing at all)
    let mut any = false;
    let mut known = std::collections::HashSet::new();
    let views = srv.with_meta(SECTION, |m| m.map_or(0, |m| m.len()));
    for name in names.iter().flat_map(|n| n.split(',')).map(str::trim) {
        crate::util::paced(1 + if name.contains('*') { views } else { 0 });
        let pattern = name.strip_prefix('-').unwrap_or(name);
        let all: Vec<String> = srv.with_meta(SECTION, |m| match pattern.contains('*') {
            true => (m.into_iter().flat_map(|m| m.keys()))
                .filter(|v| crate::util::wildcard(pattern, v))
                .cloned()
                .collect(),
            false => m
                .and_then(|m| m.get_key_value(pattern))
                .map(|v| v.0.clone())
                .into_iter()
                .collect(),
        });
        if name.starts_with('-') {
            let all_of: std::collections::HashSet<&String> = all.iter().collect();
            found.retain(|v| !all_of.contains(v));
            known.retain(|v| !all_of.contains(v));
            if all.is_empty() || pattern.contains('*') {
                others.push(name.into());
            }
            continue;
        }
        // (a view the caller may not read is not there)
        let all: Vec<String> = all.into_iter().filter(|v| !crate::scope::denies(srv, v)).collect();
        any |= !all.is_empty();
        if all.is_empty() || pattern.contains('*') {
            others.push(name.into());
        }
        for v in all {
            if known.insert(v.clone()) {
                found.push(v);
            }
        }
    }
    // (a pattern that no index matches is not in the way)
    let there = |n: &String| !n.starts_with('-') && !n.contains('*');
    let patterns = !others.iter().any(there);
    if patterns {
        let joined = others.join(",");
        // (what the caller may not read is not there)
        let seen = match others.iter().all(|n| n.starts_with('-')) {
            true => None,
            false => crate::scope::narrow(srv, "POST", "_query", Some(&joined))
                .ok()
                .flatten(),
        };
        let seen = seen.filter(|e| !crate::scope::is_nothing(e));
        let none = match &seen {
            Some(e) => srv.cat().resolve(e, true)?.is_empty(),
            None => true,
        };
        if none {
            // (one that matches closed indices only is told of as without views)
            let closed = !crate::scope::is_limited() && srv.cat().any_like(&joined);
            return Ok((any || !closed).then_some((found, vec![])));
        }
    }
    let given = names.iter().flat_map(|n| n.split(',')).count();
    if found.is_empty() && others.len() == given {
        return Ok(None);
    }
    if !patterns && !crate::scope::is_limited() {
        srv.cat().resolve(&others.join(","), true)?;
    }
    Ok(Some((found, others)))
}

fn answer(body: J) -> Response {
    Response::json(200, crate::util_fmt::to_vec(&body))
}

/// `_query/view` and `_query/view/{name}`.
pub(crate) fn route(srv: &Server, req: &Request, name: Option<&str>) -> EsResult<Response> {
    let not_found = |name: &str| EsError::new(404, "resource_not_found_exception", format!("view [{name}] not found"));
    match (req.method.as_str(), name) {
        ("GET", asked) => {
            let all = srv.meta(SECTION);
            let mut out: crate::btree::BTreeMap<&String, J> = Default::default();
            for part in asked.unwrap_or("*").split(',') {
                let matching = |n: &&String| match part {
                    "_all" => true,
                    p if p.contains('*') => crate::util::wildcard(p, n),
                    p => p == n.as_str(),
                };
                let before = out.len();
                for n in all.keys().filter(matching) {
                    out.insert(n, json!({"name": n, "query": all[n]["query"]}));
                }
                if out.len() == before && !part.contains('*') && part != "_all" && !all.contains_key(part) {
                    return Err(not_found(part));
                }
            }
            Ok(answer(json!({"views": out.into_values().collect::<Vec<_>>()})))
        }
        ("PUT", Some(name)) => {
            let body = crate::api::body_json(req)?;
            if body.is_null() {
                return Err(EsError::new(
                    400,
                    "parse_exception",
                    "request body or source parameter is required",
                ));
            }
            if let Some(k) = body.as_object().and_then(|o| o.keys().find(|k| *k != "query")) {
                return Err(EsError::x_content(format!("[{{pos}}] [view] unknown field [{k}]")).at_key(k));
            }
            let query = match body.get("query") {
                Some(J::String(q)) => q.clone(),
                _ => return Err(EsError::illegal("Required [query]")),
            };
            let invalid = |why: String| {
                EsError::new(
                    400,
                    "action_request_validation_exception",
                    format!("Validation Failed: 1: {why};"),
                )
            };
            if name.chars().any(char::is_uppercase) {
                return Err(invalid(format!("invalid view name [{name}], must be lowercase")));
            }
            if let Err(e) = crate::api::valid_index_name(name) {
                let why = match name.starts_with(['_', '-', '+']) {
                    true => "must not start with '_', '-', or '+'",
                    false => e.reason.split_once("], ").map_or(e.reason.as_str(), |w| w.1),
                };
                return Err(invalid(format!("invalid view name [{name}], {why}")));
            }
            if query.trim().is_empty() {
                return Err(invalid("view query is missing or empty".into()));
            }
            let length = query.chars().count();
            if length > LONGEST {
                return Err(EsError::illegal(format!(
                    "view query is too large: {length} characters, the maximum allowed is {LONGEST}"
                )));
            }
            let all = srv.meta(SECTION);
            if !all.contains_key(name) && all.len() >= MOST {
                return Err(full());
            }
            let other = {
                let cat = srv.cat();
                match () {
                    () if cat.indices.contains_key(name) => Some("concrete index"),
                    () if cat.aliases.contains_key(name) => Some("alias"),
                    () => None,
                }
            };
            let taken = |what: &str| {
                EsError::new(
                    400,
                    "resource_already_exists_exception",
                    format!("view [{name}] cannot be created, an existing {what} with that name is present"),
                )
            };
            if let Some(what) = other.or_else(|| crate::datastream::get(srv, name).map(|_| "data stream")) {
                return Err(taken(what));
            }
            none_yet();
            Parser::new(&query, &Params::default())?.query()?;
            if let Some(what) = keep(srv, name, &query)? {
                return Err(taken(&what));
            }
            Ok(answer(json!({"acknowledged": true})))
        }
        ("DELETE", Some(names)) => {
            if names.contains('*') || names.split(',').any(|n| n == "_all") {
                return Err(EsError::illegal("Wildcard expressions or all indices are not allowed"));
            }
            let all = srv.meta(SECTION);
            if let Some(n) = names.split(',').find(|n| !all.contains_key(*n)) {
                return Err(not_found(n));
            }
            for n in names.split(',') {
                srv.meta_delete(SECTION, n)?;
            }
            Ok(answer(json!({"acknowledged": true})))
        }
        _ => Ok(crate::methods::no_handler(req)),
    }
}
