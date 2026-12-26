//! `_security/_query/role` and `_security/_query/user`: queries over the records of roles and users.
use crate::api::body_json;
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::rights::strings;
use serde_json::{json, Value as J};
use std::cmp::Ordering;

/// The most clauses inside one another.
const DEEP: usize = 30;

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

fn words(t: &str) -> Vec<String> {
    let w = t.split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty());
    w.map(str::to_lowercase).collect()
}

struct Matcher {
    users: bool,
}

impl Matcher {
    fn all(&self, clauses: Option<&J>, doc: &J, deep: usize) -> EsResult<(usize, usize)> {
        let list: Vec<&J> = match clauses {
            None => vec![],
            Some(J::Array(a)) => a.iter().collect(),
            Some(one) => vec![one],
        };
        let mut yes = 0;
        for c in &list {
            yes += self.matches(c, doc, deep + 1)? as usize;
        }
        Ok((yes, list.len()))
    }

    /// (Every clause is looked at, also when the answer is known: a mistake in it is told.)
    fn matches(&self, q: &J, doc: &J, deep: usize) -> EsResult<bool> {
        let one = q.as_object().filter(|o| o.len() == 1).and_then(|o| o.iter().next());
        let Some((kind, body)) = one else {
            return Err(EsError::parsing("query malformed, expected one name of a query"));
        };
        if deep > DEEP {
            return Err(EsError::illegal(format!("a query of more than {DEEP} levels")));
        }
        if kind == "match_all" {
            return Ok(true);
        }
        if kind == "bool" {
            let known = ["must", "filter", "should", "must_not", "minimum_should_match", "boost"];
            if let Some(k) = body
                .as_object()
                .and_then(|o| o.keys().find(|k| !known.contains(&k.as_str())))
            {
                return Err(EsError::parsing(format!("[bool] query does not support [{k}]")));
            }
            let part = |k: &str| self.all(body.get(k), doc, deep);
            let (must, filter, should, not) = (part("must")?, part("filter")?, part("should")?, part("must_not")?);
            let least = match body.get("minimum_should_match") {
                None => (should.1 > 0 && must.1 + filter.1 == 0) as usize,
                Some(v) => {
                    let n = v.as_u64().or_else(|| v.as_str()?.parse().ok());
                    n.ok_or_else(|| EsError::unsupported("[minimum_should_match] other than a number"))? as usize
                }
            };
            return Ok(must.0 == must.1 && filter.0 == filter.1 && not.0 == 0 && should.0 >= least);
        }
        if kind == "exists" {
            let f = body["field"]
                .as_str()
                .ok_or_else(|| EsError::illegal("[exists] must be provided with a [field]"))?;
            allowed(self.users, f)?;
            return Ok(!values(doc, f).is_empty());
        }
        if kind == "ids" {
            let id = if self.users { &doc["username"] } else { &doc["name"] };
            return Ok(strings(&body["values"]).any(|v| *id == *v));
        }
        let refused = || EsError::illegal(format!("Query type [{kind}] is not supported in this API"));
        if !matches!(
            kind.as_str(),
            "term" | "terms" | "prefix" | "wildcard" | "range" | "match" | "match_phrase"
        ) {
            return Err(refused());
        }
        let named = body
            .as_object()
            .and_then(|o| o.iter().find(|(k, _)| *k != "boost" && *k != "_name"));
        let Some((field, how)) = named else {
            return Err(EsError::parsing(format!("[{kind}] query malformed, no field")));
        };
        allowed(self.users, field)?;
        let has = values(doc, field);
        let given = |k: &str| {
            let v = if how.is_object() { how.get(k)? } else { how };
            text(v)
        };
        let need = |k: &str| given(k).ok_or_else(|| EsError::illegal(format!("[{kind}] needs a value")));
        // (a description is a text: words, in small letters)
        let analyzed = field == "description" || field == "full_name" && kind.starts_with("match");
        let has_words = || has.iter().flat_map(|v| words(v)).collect::<Vec<_>>();
        let insensitive = how.get("case_insensitive") == Some(&J::Bool(true));
        let small = |s: &str| if insensitive { s.to_lowercase() } else { s.to_string() };
        let terms = if field == "description" {
            has_words()
        } else {
            has.clone()
        };
        Ok(match kind.as_str() {
            "term" => {
                let v = small(&need("value")?);
                terms.iter().any(|h| small(h) == v)
            }
            "terms" => how
                .as_array()
                .ok_or_else(|| EsError::parsing("[terms] query needs a list"))?
                .iter()
                .filter_map(text)
                .any(|v| terms.contains(&v)),
            "prefix" => {
                let v = small(&need("value")?);
                terms.iter().any(|h| small(h).starts_with(&v))
            }
            "wildcard" => {
                let v = small(&given("value").or_else(|| given("wildcard")).ok_or_else(refused)?);
                terms.iter().any(|h| crate::util::wildcard(&v, &small(h)))
            }
            "range" => {
                let bound = |k: &str| how.get(k).and_then(text);
                terms.iter().any(|h| {
                    bound("gt").is_none_or(|b| *h > b)
                        && bound("gte").is_none_or(|b| *h >= b)
                        && bound("lt").is_none_or(|b| *h < b)
                        && bound("lte").is_none_or(|b| *h <= b)
                })
            }
            _ => {
                let v = need("query")?;
                match analyzed {
                    false => has.contains(&v),
                    true => {
                        let (asked, there) = (words(&v), has_words());
                        match kind == "match_phrase" {
                            true => !asked.is_empty() && there.windows(asked.len()).any(|w| w == asked),
                            false if how["operator"].as_str().is_some_and(|o| o.eq_ignore_ascii_case("and")) => {
                                !asked.is_empty() && asked.iter().all(|a| there.contains(a))
                            }
                            false => asked.iter().any(|a| there.contains(a)),
                        }
                    }
                }
            }
        })
    }
}

/// Runs the query of the request over `docs`, which have their name under `username` or `name`.
pub(crate) fn run(req: &Request, users: bool, mut docs: Vec<J>) -> EsResult<J> {
    let what = if users {
        "query_user_request_payload"
    } else {
        "query_role_request_payload"
    };
    let body = body_json(req)?;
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
    let m = Matcher { users };
    if let Some(q) = body.get("query").filter(|q| !q.is_null()) {
        // (looked at once even where there is nothing to look in)
        m.matches(q, &J::Null, 0)?;
        let mut kept = Vec::new();
        for d in docs {
            crate::memgov::check_search("<security_query>")?;
            if m.matches(q, &d, 0)? {
                kept.push(d);
            }
        }
        docs = kept;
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
            let r = run(&crate::oracle::request("POST", "/x", &body.to_string()), false, docs())?;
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
