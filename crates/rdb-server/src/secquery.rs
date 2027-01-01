//! `_security/_query/role` and `_security/_query/user`: queries over the records of roles and users.
use crate::api::{body_json, Server};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use serde_json::{json, Value as J};
use std::cmp::Ordering;

fn allowed(users: bool, field: &str) -> EsResult<()> {
    let ok = match users {
        true => matches!(field, "username" | "roles" | "full_name" | "email" | "enabled"),
        false => {
            matches!(field, "name" | "description" | "metadata")
                || field.starts_with("metadata.")
                || matches!(
                    field,
                    "applications.application" | "applications.privileges" | "applications.resources"
                )
        }
    };
    match ok {
        true => Ok(()),
        false => Err(EsError::illegal(format!(
            "Field [{field}] is not allowed for querying or aggregation"
        ))),
    }
}

/// The values of a field, as texts.
fn values(doc: &J, field: &str) -> Vec<String> {
    fn walk(v: &J, path: &str, out: &mut Vec<String>) {
        if let J::Array(a) = v {
            return a.iter().for_each(|v| walk(v, path, out));
        }
        if path.is_empty() {
            match v {
                J::String(s) => out.push(s.clone()),
                J::Bool(_) | J::Number(_) => out.push(v.to_string()),
                // (a field of the metadata as a whole: what is in it)
                J::Object(o) => o.values().for_each(|v| walk(v, "", out)),
                _ => {}
            }
            return;
        }
        let J::Object(o) = v else { return };
        for (k, v) in o {
            match path.strip_prefix(k.as_str()) {
                Some("") => walk(v, "", out),
                Some(rest) if rest.starts_with('.') => walk(v, &rest[1..], out),
                _ => {}
            }
        }
    }
    let mut out = Vec::new();
    walk(doc, field, &mut out);
    out
}

fn text(v: &J) -> Option<String> {
    match v {
        J::String(s) => Some(s.clone()),
        J::Bool(_) | J::Number(_) => Some(v.to_string()),
        _ => None,
    }
}

/// The fields of a record: names are whole words to the queries, a description, a full name and an address are texts.
fn mapping(users: bool) -> J {
    let (word, text) = (json!({"type": "keyword"}), json!({"type": "text"}));
    json!({"dynamic": false, "properties": match users {
        true => json!({
            "username": word, "roles": word, "full_name": text, "email": text, "enabled": {"type": "boolean"},
        }),
        false => json!({
            "name": word, "description": text, "metadata": {"type": "flattened"},
            "applications": {"properties": {"application": word, "privileges": word, "resources": word}},
        }),
    }})
}

/// The documents `q` finds, by their place in `docs`.
fn found(srv: &Server, q: &J, users: bool, docs: &[J]) -> EsResult<Vec<usize>> {
    let of = |d: &J| {
        let keys = mapping(users)["properties"].as_object().cloned().unwrap_or_default();
        let given = keys.keys().filter(|k| !d[k.as_str()].is_null());
        J::Object(given.map(|k| (k.clone(), d[k.as_str()].clone())).collect())
    };
    let name = if users { "username" } else { "name" };
    let ids = docs.iter().map(|d| d[name].as_str().unwrap_or_default().to_string());
    let records = ids.clone().zip(docs.iter().map(of)).collect();
    let targets = crate::apikeys::in_memory(srv, "security", mapping(users), records)?;
    let body = json!({"query": q, "sort": ["_doc"], "size": docs.len(), "_source": false, "track_total_hits": true});
    let asked = crate::search::SearchReq::parse(&body, &[])?;
    let (hits, _) = crate::search::search_cached(&targets, &asked, &srv.pool, None, false)?;
    let at: std::collections::HashMap<String, usize> = ids.enumerate().map(|(i, n)| (n, i)).collect();
    let hits = hits["hits"]["hits"].as_array().into_iter().flatten();
    Ok(hits.filter_map(|h| at.get(h["_id"].as_str()?).copied()).collect())
}

/// Runs the query of the request over `docs`, which have their name under `username` or `name`.
pub(crate) fn run(srv: &Server, req: &Request, users: bool, mut docs: Vec<J>) -> EsResult<J> {
    let what = if users {
        "query_user_request_payload"
    } else {
        "query_role_request_payload"
    };
    let mut body = body_json(req)?;
    if !body.is_object() && !body.is_null() {
        return Err(EsError::x_content(format!("[{what}] Expected START_OBJECT")));
    }
    let known = ["query", "sort", "from", "size", "search_after"];
    if let Some(k) = body
        .as_object()
        .and_then(|o| o.keys().find(|k| !known.contains(&k.as_str())))
    {
        return Err(EsError::x_content(format!("[{what}] unknown field [{k}]")));
    }
    let number = |k: &str, default: usize| match body.get(k) {
        None | Some(J::Null) => Ok(default),
        Some(v) => v
            .as_u64()
            .map(|n| n as usize)
            .ok_or_else(|| EsError::illegal(format!("[{k}] must be a number that is not negative"))),
    };
    let (from, size) = (number("from", 0)?, number("size", 10)?);
    if from.saturating_add(size) > 10_000 {
        return Err(EsError::illegal(format!(
            "Result window is too large, from + size must be less than or equal to: [10000] but was [{}]",
            from.saturating_add(size)
        )));
    }
    let mut sort: Vec<(String, bool)> = Vec::new();
    let given: Vec<&J> = match body.get("sort") {
        None | Some(J::Null) => vec![],
        Some(J::Array(a)) => a.iter().collect(),
        Some(one) => vec![one],
    };
    for s in given {
        let bad = || EsError::x_content(format!("[{what}] failed to parse field [sort]"));
        let (field, how) = match s {
            J::String(f) => (f.as_str(), "asc"),
            J::Object(o) if o.len() == 1 => {
                let (f, how) = o.iter().next().ok_or_else(bad)?;
                let order = how.as_object().ok_or_else(bad)?.get("order");
                (f.as_str(), order.map_or(Some("asc"), J::as_str).ok_or_else(bad)?)
            }
            _ => return Err(bad()),
        };
        if field == "_doc" {
            continue;
        }
        allowed(users, field)?;
        if matches!(field, "description" | "metadata" | "full_name" | "email") {
            return Err(EsError::illegal(format!(
                "sorting is not supported for field [{field}]"
            )));
        }
        match how {
            "asc" | "desc" => sort.push((field.into(), how == "desc")),
            _ => return Err(bad()),
        }
    }
    if let Some(q) = body.get_mut("query").filter(|q| !q.is_null()) {
        let fields: &[&str] = match users {
            true => &["username", "roles", "full_name", "email", "enabled"],
            false => &[
                "name",
                "description",
                "metadata",
                "applications.application",
                "applications.privileges",
                "applications.resources",
            ],
        };
        crate::apikeys::check_query(q, 0, (&|f| allowed(users, f), fields))?;
        let mut here: Vec<bool> = vec![false; docs.len()];
        found(srv, q, users, &docs)?.into_iter().for_each(|i| here[i] = true);
        let mut here = here.into_iter();
        docs.retain(|_| here.next() == Some(true));
    }
    let mut rows: Vec<(Vec<Option<String>>, J)> = docs
        .into_iter()
        .map(|d| {
            // (of several values the smallest, or the greatest going down)
            let key = |(f, down): &(String, bool)| match down {
                true => values(&d, f).into_iter().max(),
                false => values(&d, f).into_iter().min(),
            };
            (sort.iter().map(key).collect(), d)
        })
        .collect();
    let order = |a: &[Option<String>], b: &[Option<String>]| {
        for ((x, y), (_, down)) in a.iter().zip(b).zip(&sort) {
            let o = match (x, y) {
                (None, None) => Ordering::Equal,
                (None, _) => return Ordering::Greater,
                (_, None) => return Ordering::Less,
                (x, y) if *down => y.cmp(x),
                (x, y) => x.cmp(y),
            };
            if o != Ordering::Equal {
                return o;
            }
        }
        Ordering::Equal
    };
    rows.sort_by(|a, b| order(&a.0, &b.0));
    let total = rows.len();
    if let Some(after) = body.get("search_after").filter(|a| !a.is_null()) {
        let after: Vec<Option<String>> = after
            .as_array()
            .filter(|a| a.len() == sort.len() && !a.is_empty())
            .ok_or_else(|| EsError::illegal("[search_after] must have a value for each field of [sort]"))?
            .iter()
            .map(text)
            .collect();
        rows.retain(|(k, _)| order(k, &after) == Ordering::Greater);
    }
    let page: Vec<J> = rows
        .into_iter()
        .skip(from)
        .take(size)
        .map(|(k, mut d)| {
            if !sort.is_empty() {
                d["_sort"] = json!(k);
            }
            d
        })
        .collect();
    Ok(json!({"total": total, "count": page.len(), if users { "users" } else { "roles" }: page}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roles_are_found_by_what_they_say() {
        let srv = crate::oracle::server();
        let role = |n: &str, reserved: bool, space: &str| {
            let metadata = if reserved {
                json!({"_reserved": true})
            } else {
                json!({"team": "x"})
            };
            json!({"name": n, "metadata": metadata, "description": "Reads Logs",
                "applications": [{"application": "kibana-.kibana", "privileges": ["all"], "resources": [space]}]})
        };
        let docs = || {
            vec![
                role("b", false, "space:one"),
                role("a", true, "*"),
                role("c", false, "space:two"),
            ]
        };
        let ask = |body: J| {
            let r = run(
                &srv,
                &crate::oracle::request("POST", "/x", &body.to_string()),
                false,
                docs(),
            )?;
            let names = r["roles"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r["name"].as_str().unwrap().to_string());
            Ok::<_, EsError>((r["total"].as_u64().unwrap(), names.collect::<Vec<_>>().join("")))
        };
        let q = |query: J| ask(json!({"query": query, "sort": ["name"]})).unwrap().1;
        assert_eq!(
            ask(json!({"sort": [{"name": {"order": "desc"}}], "from": 1, "size": 1})).unwrap(),
            (3, "b".into())
        );
        assert_eq!(
            ask(json!({"sort": ["name"], "search_after": ["a"]})).unwrap(),
            (3, "bc".into())
        );
        assert_eq!(q(json!({"term": {"metadata._reserved": true}})), "a");
        assert_eq!(
            q(json!({"bool": {"must_not": {"exists": {"field": "metadata._reserved"}}}})),
            "bc"
        );
        assert_eq!(
            q(json!({"bool": {"minimum_should_match": 1, "should": [
                {"term": {"applications.resources": "space:one"}}, {"term": {"metadata._reserved": true}}
            ]}})),
            "ab"
        );
        assert_eq!(q(json!({"match": {"description": "logs"}})), "abc");
        assert_eq!(
            q(json!({"wildcard": {"name": {"value": "B*", "case_insensitive": true}}})),
            "b"
        );
        for bad in [
            json!({"query": {"term": {"cluster": "all"}}}),
            json!({"query": {"fuzzy": {"name": "a"}}}),
            json!({"query": {"bool": {"x": []}}}),
            json!({"sort": ["description"]}),
            json!({"size": 10001}),
            json!({"x": 1}),
        ] {
            assert_eq!(ask(bad.clone()).unwrap_err().status, 400, "{bad}");
        }
    }
}
