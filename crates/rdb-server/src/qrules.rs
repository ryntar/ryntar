//! Query rules: named lists of rules (`_query_rules`) that pin documents to the top of the results of a search, or
//! leave them out, when the metadata sent with the `rule` query match.
use crate::api::{body_json, Server};
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use serde_json::{json, Map, Value as J};

const SECTION: &str = "query_rules";
const DEFAULT_MAX_RULES: usize = 100;
/// the most documents a `pinned` query takes
const MAX_PINNED: usize = 100;
/// the most rulesets of a `rule` query
const MAX_RULESETS: usize = 10;

fn not_found(id: &str) -> EsError {
    EsError::new(404, "resource_not_found_exception", id.to_string())
}

fn max_rules(srv: &Server) -> usize {
    let settings = srv.meta("cluster_settings");
    ["transient", "persistent"]
        .iter()
        .find_map(|s| {
            let v = settings
                .get(*s)?
                .get("xpack.applications.rules.max_rules_per_ruleset")?;
            v.as_u64().or_else(|| v.as_str()?.parse().ok())
        })
        .map_or(DEFAULT_MAX_RULES, |n| n as usize)
}

/// Refuses a key of `o` that is not one of `known`.
fn only(what: &str, o: &Map<String, J>, known: &[&str]) -> EsResult<()> {
    match o.keys().find(|k| !known.contains(&k.as_str())) {
        Some(k) => Err(EsError::x_content(format!("[{{pos}}] [{what}] unknown field [{k}]")).at_key(k)),
        None => Ok(()),
    }
}

/// A criterion as it is stored: with a list of values.
fn criterion_of(c: &J) -> EsResult<J> {
    const WHAT: &str = "query_rule_criteria";
    let mut c = c
        .as_object()
        .ok_or_else(|| EsError::illegal("a criterion must be an object"))?
        .clone();
    only(WHAT, &c, &["type", "metadata", "values"])?;
    for (k, v) in &mut c {
        let kind = match v {
            J::Number(_) => "VALUE_NUMBER",
            J::Bool(_) => "VALUE_BOOLEAN",
            J::Object(_) => "START_OBJECT",
            J::Array(_) if k != "values" => "START_ARRAY",
            _ => "",
        };
        if k != "values" && !kind.is_empty() {
            return Err(
                EsError::x_content(format!("[{{pos}}] [{WHAT}] {k} doesn't support values of type: {kind}"))
                    .at_value(k),
            );
        }
        if k == "values" && !v.is_null() {
            if !v.is_array() {
                *v = json!([v.take()]);
            }
            if v.as_array()
                .into_iter()
                .flatten()
                .any(|x| x.is_object() || x.is_array())
            {
                let why = EsError::x_content(format!("[{{pos}}] [{WHAT}] failed to parse field [values]"));
                return Err(why.at_value(k));
            }
        }
    }
    Ok(J::Object(c))
}

/// A rule as it is stored, checked.
fn rule(v: &J, id: Option<&str>) -> EsResult<J> {
    let o = v
        .as_object()
        .ok_or_else(|| EsError::parsing("[query_rule] a rule must be an object"))?;
    only("query_rule", o, &["rule_id", "type", "criteria", "actions", "priority"])?;
    let id = match (id, o.get("rule_id").and_then(|x| x.as_str())) {
        (Some(id), _) | (None, Some(id)) if !id.is_empty() => id,
        _ => return Err(EsError::illegal("rule_id cannot be null or blank")),
    };
    let kind = o
        .get("type")
        .and_then(|x| x.as_str())
        .filter(|t| matches!(*t, "pinned" | "exclude"))
        .ok_or_else(|| {
            EsError::illegal(format!(
                "Invalid QueryRuleType: {}",
                o.get("type").and_then(|x| x.as_str()).unwrap_or("null")
            ))
        })?;
    let criteria: Vec<J> = match o.get("criteria") {
        Some(J::Array(a)) => a.iter().map(criterion_of).collect::<EsResult<_>>(),
        Some(one @ J::Object(_)) => criterion_of(one).map(|c| vec![c]),
        _ => Ok(vec![]),
    }
    .map_err(|e| EsError::wrapped(e, "[query_rule] failed to parse field [criteria]"))?;
    if criteria.is_empty() {
        return Err(EsError::illegal("criteria cannot be empty"));
    }
    // (every value is compared with those of every query that names the ruleset)
    let values = |c: &J| c.get("values").and_then(|v| v.as_array()).map_or(0, Vec::len);
    let n = criteria.len() + criteria.iter().map(values).sum::<usize>();
    if n > MAX_CRITERIA {
        return Err(EsError::illegal(format!(
            "a rule may have at most [{MAX_CRITERIA}] criteria and values, found [{n}]"
        )));
    }
    for c in &criteria {
        let t = c.get("type").and_then(|x| x.as_str()).unwrap_or("");
        match t {
            "always" => continue,
            "exact" | "fuzzy" | "prefix" | "suffix" | "contains" | "lt" | "lte" | "gt" | "gte" => {}
            _ => return Err(EsError::illegal(format!("Invalid QueryRuleCriteriaType: {t}"))),
        }
        if c.get("metadata").and_then(|m| m.as_str()).is_none_or(|m| m.is_empty()) {
            return Err(EsError::illegal("criteriaMetadata cannot be blank"));
        }
        let values = c.get("values").and_then(|v| v.as_array()).filter(|v| !v.is_empty());
        let values = values.ok_or_else(|| EsError::illegal("criteriaValues cannot be null or empty"))?;
        if matches!(t, "lt" | "lte" | "gt" | "gte") && values.iter().any(|v| number(v).is_none()) {
            return Err(EsError::illegal(format!(
                "Only numbers can be used with criteria type [{t}]"
            )));
        }
    }
    let actions = o
        .get("actions")
        .and_then(|a| a.as_object())
        .ok_or_else(|| EsError::illegal("actions cannot be null or empty"))?;
    only("query_rule", actions, &["ids", "docs"])?;
    for (k, v) in actions {
        let fits = match v {
            J::Null => true,
            J::Array(a) if k == "ids" => a.iter().all(|i| i.is_string() || i.is_number()),
            J::Array(a) => a.iter().all(|d| d.is_object()),
            _ => false,
        };
        if !fits {
            let what = if k == "ids" { "ids of documents" } else { "documents" };
            return Err(EsError::illegal(format!("[actions.{k}] must be a list of {what}")));
        }
    }
    let ids = actions.get("ids").and_then(|a| a.as_array()).map_or(0, |a| a.len());
    let docs = actions.get("docs").and_then(|a| a.as_array()).map_or(0, |a| a.len());
    match (ids, docs) {
        (0, 0) => return Err(EsError::illegal("Exactly one of [ids] or [docs] must be specified")),
        (1.., 1..) => return Err(EsError::illegal("Exactly one of [ids] or [docs] must be specified")),
        (n, m) if n.max(m) > MAX_PINNED => {
            return Err(EsError::illegal(format!(
                "Max documents allowed for a rule is {MAX_PINNED}, got {}",
                n.max(m)
            )))
        }
        _ => {}
    }
    for d in actions.get("docs").and_then(|d| d.as_array()).into_iter().flatten() {
        only("query_rule", d.as_object().unwrap_or(&Map::new()), &["_index", "_id"])?;
        if d.get("_id").is_none_or(|i| !i.is_string()) {
            return Err(EsError::illegal("Required [_id]"));
        }
        if d.get("_index").is_some_and(|i| !i.is_string() && !i.is_null()) {
            return Err(EsError::illegal("[_index] must be a string"));
        }
    }
    let mut out = json!({"rule_id": id, "type": kind, "criteria": criteria, "actions": actions});
    if let Some(p) = o.get("priority").filter(|p| !p.is_null()) {
        let p = p
            .as_i64()
            .filter(|p| (0..=1_000_000).contains(p))
            .ok_or_else(|| EsError::illegal("Priority was out of range"))?;
        out["priority"] = p.into();
    }
    Ok(out)
}

/// The rules of a ruleset in the order they apply: by priority, those without one last.
fn sorted(mut rules: Vec<J>) -> Vec<J> {
    rules.sort_by_key(|r| r.get("priority").and_then(|p| p.as_i64()).unwrap_or(i64::MAX));
    rules
}

fn rules_of(set: &J) -> Vec<J> {
    set.get("rules").and_then(|r| r.as_array()).cloned().unwrap_or_default()
}

fn too_many(srv: &Server, n: usize) -> EsResult<()> {
    let max = max_rules(srv);
    if n > max {
        return Err(EsError::illegal(format!(
            "The number of rules in a ruleset cannot exceed [{max}]. This maximum can be set by changing the [xpack.applications.rules.max_rules_per_ruleset] setting."
        )));
    }
    Ok(())
}

pub fn route(srv: &Server, req: &Request, rest: &[&str]) -> EsResult<Response> {
    let body = || body_json(req);
    let get = |id: &str| srv.meta_doc(SECTION, id).ok_or_else(|| not_found(id));
    let out = match (req.method.as_str(), rest) {
        ("GET", []) => list(srv, req)?,
        ("GET", [id]) => json!({"ruleset_id": id, "rules": rules_of(&*get(id)?)}),
        ("PUT", [id]) => {
            let body = body()?;
            only("query_ruleset", body.as_object().unwrap_or(&Map::new()), &["rules"])?;
            let given = match body.get("rules") {
                Some(J::Array(a)) => a.iter().collect(),
                Some(one @ J::Object(_)) => vec![one],
                _ => vec![],
            };
            if given.is_empty() {
                return Err(EsError::new(
                    400,
                    "action_request_validation_exception",
                    "Validation Failed: 1: rules cannot be null or empty;",
                ));
            }
            too_many(srv, given.len())?;
            let rules = given.into_iter().map(|r| rule(r, None)).collect::<EsResult<Vec<_>>>();
            let rules = rules.map_err(|e| EsError::wrapped(e, "[query_ruleset] failed to parse field [rules]"))?;
            // (a rule is read, changed and deleted by its id)
            let mut seen = std::collections::HashSet::new();
            if let Some(twice) = rules
                .iter()
                .filter_map(|r| r["rule_id"].as_str())
                .find(|i| !seen.insert(*i))
            {
                return Err(EsError::illegal(format!(
                    "rule_id [{twice}] is there more than once in the ruleset"
                )));
            }
            put(srv, id, rules)?
        }
        ("DELETE", [id]) => {
            if !srv.meta_delete(SECTION, id)? {
                return Err(not_found(id));
            }
            json!({"acknowledged": true})
        }
        ("POST", [id, "_test"]) => {
            let body = body()?;
            let criteria = body
                .get("match_criteria")
                .and_then(|c| c.as_object())
                .ok_or_else(|| EsError::illegal("Required [match_criteria]"))?;
            let mut matched: Vec<J> = Vec::new();
            let mut work = Work::default();
            for r in &rules_of(&*get(id)?) {
                if matches(r, criteria, &mut work)? {
                    matched.push(json!({"ruleset_id": id, "rule_id": r["rule_id"]}));
                }
            }
            json!({"total_matched_rules": matched.len(), "matched_rules": matched})
        }
        ("GET", [id, "_rule", rid]) => rules_of(&*get(id)?)
            .into_iter()
            .find(|r| r["rule_id"] == **rid)
            .ok_or_else(|| not_found(rid))?,
        ("PUT", [id, "_rule", rid]) => {
            let new = rule(&body()?, Some(rid))?;
            let created = change(srv, id, |set| {
                let mut rules = set.map(rules_of).unwrap_or_default();
                let old = rules.iter_mut().find(|r| r["rule_id"] == **rid);
                let created = old.is_none();
                match old {
                    Some(old) => *old = new.clone(),
                    None => rules.push(new.clone()),
                }
                too_many(srv, rules.len())?;
                Ok((created, rules))
            })?;
            json!({"result": if created { "created" } else { "updated" }})
        }
        ("DELETE", [id, "_rule", rid]) => {
            change(srv, id, |set| {
                let mut rules = rules_of(set.ok_or_else(|| not_found(id))?);
                let n = rules.len();
                rules.retain(|r| r["rule_id"] != **rid);
                if rules.len() == n {
                    return Err(not_found(rid));
                }
                Ok(((), rules))
            })?;
            json!({"acknowledged": true})
        }
        _ => return Ok(crate::methods::no_handler(req)),
    };
    Ok(Response::json(200, crate::util_fmt::to_vec(&out)))
}

/// Changes the rules of a ruleset: `f` makes the new ones of it, again when another request, on any node, changed it
/// meanwhile. A ruleset does not stay without rules.
fn change<T>(srv: &Server, id: &str, f: impl Fn(Option<&J>) -> EsResult<(T, Vec<J>)>) -> EsResult<T> {
    for _ in 0..50 {
        let old = srv.meta_doc(SECTION, id);
        // (also after a change of another request was found here)
        let (out, new) = crate::api::guarded_reading(|| {
            let (out, rules) = f(old.as_deref())?;
            Ok((out, (!rules.is_empty()).then(|| json!({ "rules": sorted(rules) }))))
        })?;
        if srv.meta_replace(SECTION, id, old.as_deref(), new)? {
            return Ok(out);
        }
    }
    Err(EsError::new(
        409,
        "version_conflict_engine_exception",
        format!("the ruleset [{id}] is being changed by other requests"),
    ))
}

fn put(srv: &Server, id: &str, rules: Vec<J>) -> EsResult<J> {
    let known = srv.meta_put_over(SECTION, id, json!({ "rules": sorted(rules) }))?;
    Ok(json!({"result": if known { "updated" } else { "created" }}))
}

fn list(srv: &Server, req: &Request) -> EsResult<J> {
    let num = |k: &str, d: usize| match req.param(k) {
        None => Ok(d),
        Some(v) => v
            .parse::<usize>()
            .map_err(|_| EsError::illegal(format!("Failed to parse int parameter [{k}] with value [{v}]"))),
    };
    let (from, size) = (num("from", 0)?, num("size", 100)?);
    let all = srv.meta(SECTION);
    let results: Vec<J> = all
        .iter()
        .skip(from)
        .take(size)
        .map(|(id, set)| {
            let rules = set["rules"].as_array().map(Vec::as_slice).unwrap_or_default();
            let mut criteria: BTreeMap<String, usize> = BTreeMap::new();
            let mut types: BTreeMap<String, usize> = BTreeMap::new();
            for r in rules {
                for c in r["criteria"].as_array().into_iter().flatten() {
                    *criteria.entry(c["type"].as_str().unwrap_or("").into()).or_default() += 1;
                }
                *types.entry(r["type"].as_str().unwrap_or("").into()).or_default() += 1;
            }
            json!({
                "ruleset_id": id, "rule_total_count": rules.len(),
                "rule_criteria_types_counts": criteria, "rule_type_counts": types,
            })
        })
        .collect();
    Ok(json!({"count": all.len(), "results": results}))
}

fn number(v: &J) -> Option<f64> {
    v.as_f64().or_else(|| v.as_str()?.trim().parse().ok())
}

fn text(v: &J) -> String {
    v.as_str().map_or_else(|| v.to_string(), String::from)
}

/// Whether two words are close: one minus the edit distance over the longer length is above a half.
fn close(a: &str, b: &str, work: &mut Work) -> EsResult<bool> {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let longest = a.len().max(b.len());
    if longest == 0 {
        return Ok(true);
    }
    if longest > 1000 {
        return Ok(a == b);
    }
    // (each character more is a change)
    if 1.0 - a.len().abs_diff(b.len()) as f32 / longest as f32 <= 0.5 {
        return Ok(false);
    }
    work.step(a.len() * b.len())?;
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.iter().enumerate() {
        let mut diag = std::mem::replace(&mut row[0], i + 1);
        for (j, y) in b.iter().enumerate() {
            let next = (diag + usize::from(x != y)).min(row[j] + 1).min(row[j + 1] + 1);
            diag = std::mem::replace(&mut row[j + 1], next);
        }
    }
    Ok(1.0 - row[b.len()] as f32 / longest as f32 > 0.5)
}

/// What the rules of one request may take to compare: some seconds at most.
pub struct Work(usize);

impl Default for Work {
    fn default() -> Work {
        Work(1_000_000_000)
    }
}

impl Work {
    fn step(&mut self, n: usize) -> EsResult<()> {
        self.0 = self.0.checked_sub(n).ok_or_else(|| {
            EsError::illegal("the query rules of the request have too many or too long values to compare")
        })?;
        Ok(())
    }
}

/// Whether the criterion `c` holds.
fn criterion(c: &J, given: &Map<String, J>, work: &mut Work) -> EsResult<bool> {
    work.step(16)?;
    let kind = c["type"].as_str().unwrap_or("");
    if kind == "always" {
        return Ok(true);
    }
    let Some(input) = c["metadata"].as_str().and_then(|m| given.get(m)) else {
        return Ok(false);
    };
    let values = c["values"].as_array().into_iter().flatten();
    let word = text(input);
    for v in values {
        let holds = match kind {
            "exact" | "prefix" | "suffix" | "contains" | "fuzzy" => {
                let numbers = input.is_number() || v.is_number();
                let v = text(v);
                work.step(word.len() + v.len() + 16)?;
                match kind {
                    "exact" if numbers => word.parse::<f64>().is_ok_and(|x| v.parse::<f64>() == Ok(x)),
                    "exact" => word == v,
                    "prefix" => word.starts_with(&v),
                    "suffix" => word.ends_with(&v),
                    "contains" => word.contains(&v),
                    _ => close(&word, &v, work)?,
                }
            }
            _ => {
                work.step(word.len() + v.as_str().map_or(0, str::len) + 64)?;
                match (number(input), number(v)) {
                    (Some(x), Some(y)) => match kind {
                        "lt" => x < y,
                        "lte" => x <= y,
                        "gt" => x > y,
                        "gte" => x >= y,
                        _ => false,
                    },
                    _ => false,
                }
            }
        };
        if holds {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether all criteria of a rule hold.
fn matches(rule: &J, given: &Map<String, J>, work: &mut Work) -> EsResult<bool> {
    let Some(l) = rule["criteria"].as_array().filter(|l| !l.is_empty()) else {
        return Ok(false);
    };
    for c in l {
        if !criterion(c, given, work)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Criteria and their values in one rule.
const MAX_CRITERIA: usize = 10_000;

/// A `rule` query as the queries it stands for: `organic` with the documents of the matching `pinned` rules on top
/// and without those of the matching `exclude` rules.
pub fn rewrite(srv: &Server, body: &J, work: &mut Work) -> EsResult<J> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("[rule] query malformed"))?;
    if let Some(k) = o.keys().find(|k| {
        !matches!(
            k.as_str(),
            "organic" | "ruleset_ids" | "ruleset_id" | "match_criteria" | "boost" | "_name"
        )
    }) {
        return Err(EsError::x_content(format!("[{{pos}}] [rule] unknown field [{k}]")).at_value(k));
    }
    let organic = o
        .get("organic")
        .cloned()
        .ok_or_else(|| EsError::illegal("organicQuery must not be null"))?;
    let given = o
        .get("match_criteria")
        .and_then(|c| c.as_object())
        .filter(|c| !c.is_empty())
        .ok_or_else(|| EsError::illegal("matchCriteria must not be null or empty"))?;
    let ids: Vec<&str> = match o.get("ruleset_ids").or(o.get("ruleset_id")) {
        Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str()).collect(),
        Some(J::String(s)) => vec![s],
        _ => vec![],
    };
    if ids.is_empty() || ids.iter().any(|i| i.is_empty()) {
        return Err(EsError::illegal("rulesetIds must not be null or empty"));
    }
    if ids.len() > MAX_RULESETS {
        return Err(EsError::illegal(format!(
            "rulesetIds must not contain more than {MAX_RULESETS} rulesets"
        )));
    }
    // (the documents of a set are taken once, however often it is named)
    let mut once = std::collections::HashSet::new();
    let ids: Vec<&str> = ids.into_iter().filter(|i| once.insert(*i)).collect();
    let (mut pinned, mut excluded): (Vec<J>, Vec<J>) = (vec![], vec![]);
    // (copies: the rules are matched without the lock of the catalog)
    let sets: Vec<rdb_common::sync::Arc<J>> = srv.with_meta(SECTION, |sets| {
        ids.iter()
            .map(|id| sets.and_then(|s| s.get(*id)).cloned().ok_or_else(|| not_found(id)))
            .collect::<EsResult<_>>()
    })?;
    let mut seen: std::collections::HashSet<(bool, String)> = Default::default();
    {
        for set in &sets {
            for r in set["rules"].as_array().into_iter().flatten() {
                work.step(16)?;
                if !matches(r, given, work)? {
                    continue;
                }
                let exclude = r["type"] == "exclude";
                let to = if exclude { &mut excluded } else { &mut pinned };
                let actions = &r["actions"];
                let ids = actions["ids"].as_array().into_iter().flatten().cloned();
                let docs = actions["docs"].as_array().into_iter().flatten();
                for d in ids.map(|i| json!({"_id": text(&i)})).chain(docs.cloned()) {
                    let text = d.to_string();
                    work.step(64 + text.len())?;
                    if seen.insert((exclude, text)) {
                        to.push(d);
                    }
                }
            }
        }
    }
    pinned.truncate(MAX_PINNED);
    let mut out = organic;
    if !pinned.is_empty() {
        out = json!({"pinned": {"docs": pinned, "organic": out}});
    }
    if !excluded.is_empty() {
        let not: Vec<J> = excluded
            .iter()
            .filter(|d| d.get("_index").is_some_and(|i| !i.is_null()))
            .map(|d| json!({"bool": {"filter": [{"term": {"_index": d["_index"]}}, {"ids": {"values": [d["_id"]]}}]}}))
            .chain(std::iter::once(json!({"ids": {"values": excluded
                .iter()
                .filter(|d| d.get("_index").is_none_or(J::is_null))
                .map(|d| d["_id"].clone())
                .collect::<Vec<_>>()}})))
            .collect();
        out = json!({"bool": {"must": [out], "must_not": not}});
    }
    if o.contains_key("boost") || o.contains_key("_name") {
        let mut b = Map::new();
        b.insert("must".into(), json!([out]));
        for k in ["boost", "_name"] {
            if let Some(v) = o.get(k) {
                b.insert(k.into(), v.clone());
            }
        }
        out = json!({ "bool": b });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Keys nobody reads, ids that are none and a rule twice are refused, and nothing of them is stored.
    #[test]
    fn a_ruleset_is_checked_before_it_is_stored() {
        let s = crate::oracle::server();
        let c = json!([{"type": "exact", "metadata": "m", "values": ["a"]}]);
        let with = |criteria: J, actions: J| json!({"rule_id": "r", "type": "pinned", "criteria": criteria, "actions": actions});
        let rule = |actions: J| with(c.clone(), actions);
        let good = rule(json!({"ids": ["1"]}));
        let typo = json!([{"type": "exact", "metadata": "m", "values": ["a"], "value": "x"}]);
        let number = json!([{"type": "exact", "metadata": 5, "values": ["a"]}]);
        for (body, why) in [
            (
                json!({"junk": 1, "rules": [good]}),
                "[query_ruleset] unknown field [junk]",
            ),
            (
                json!({"rules": [with(typo, json!({"ids": ["1"]}))]}),
                "[query_rule_criteria] unknown field [value]",
            ),
            (
                json!({"rules": [with(number, json!({"ids": ["1"]}))]}),
                "metadata doesn't support values of type: VALUE_NUMBER",
            ),
            (
                json!({"rules": [rule(json!({"ids": ["1"], "foo": 1}))]}),
                "unknown field [foo]",
            ),
            (json!({"rules": [rule(json!({"ids": [{"a": 1}]}))]}), "[actions.ids]"),
            (
                json!({"rules": [rule(json!({"docs": [{"_index": "a", "_id": "1", "x": 1}]}))]}),
                "unknown field [x]",
            ),
            (json!({"rules": [good, good]}), "rule_id [r] is there more than once"),
        ] {
            let (status, r) = crate::medium_tests::call(&s, "PUT /_query_rules/x", &body.to_string());
            assert!(status == 400 && r.to_string().contains(why), "{body}: {status} {r}");
        }
        assert_eq!(crate::medium_tests::call(&s, "GET /_query_rules/x", "").0, 404);
        // (a lone value is a list of one)
        let one = with(
            json!({"type": "exact", "metadata": "m", "values": "a"}),
            json!({"ids": ["1"]}),
        );
        let put = || crate::medium_tests::good(&s, "PUT /_query_rules/x", &json!({"rules": [one]}).to_string());
        assert_eq!(
            (put()["result"].clone(), put()["result"].clone()),
            (json!("created"), json!("updated"))
        );
        let got = crate::medium_tests::good(&s, "GET /_query_rules/x", "");
        assert_eq!(got["rules"][0]["criteria"], c);
    }

    /// Of many that put one new document at once, one is told that it is new.
    #[test]
    fn one_of_many_creates() {
        let s = crate::oracle::server();
        for name in ["a", "b", "c"] {
            let new = std::sync::atomic::AtomicUsize::new(0);
            rdb_common::thread::scope(|scope| {
                for i in 0..8 {
                    let (s, new) = (&s, &new);
                    scope.spawn(move || {
                        let known = s.meta_put_over("query_rules", name, json!({"rules": [i]})).unwrap();
                        new.fetch_add(usize::from(!known), std::sync::atomic::Ordering::Relaxed);
                    });
                }
            });
            assert_eq!(new.into_inner(), 1);
        }
    }

    #[test]
    fn criteria_match_as_their_type_says() {
        let given = json!({"q": "pugs", "age": 7, "n": "12"});
        let given = given.as_object().unwrap();
        for (kind, key, values, want) in [
            ("exact", "q", json!(["cats", "pugs"]), true),
            ("exact", "q", json!(["pug"]), false),
            ("prefix", "q", json!(["pu"]), true),
            ("suffix", "q", json!(["gs"]), true),
            ("contains", "q", json!(["ug"]), true),
            ("fuzzy", "q", json!(["pug"]), true),
            ("fuzzy", "q", json!(["horse"]), false),
            ("lt", "age", json!([7]), false),
            ("lte", "age", json!([7]), true),
            ("gt", "n", json!(["11"]), true),
            ("gte", "age", json!([8]), false),
            ("exact", "other", json!(["pugs"]), false),
        ] {
            let c = json!({"type": kind, "metadata": key, "values": values});
            assert_eq!(criterion(&c, given, &mut Work::default()).unwrap(), want, "{c}");
        }
        // (each criterion counts: there may be a million of them)
        assert!(criterion(&json!({"type": "always"}), given, &mut Work(16)).unwrap());
        assert!(criterion(&json!({"type": "always"}), given, &mut Work(15)).is_err());
        let c = json!({"type": "fuzzy", "metadata": "q", "values": ["x".repeat(900)]});
        let long = json!({"q": "y".repeat(900)});
        let long = long.as_object().unwrap();
        assert!(!criterion(&c, long, &mut Work(1_000_000)).unwrap());
        assert!(criterion(&c, long, &mut Work(100_000)).is_err());
    }
}
