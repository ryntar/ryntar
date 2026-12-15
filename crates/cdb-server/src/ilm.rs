//! Index lifecycle policies: `PUT/GET/DELETE _ilm/policy`. Policies are validated and stored the way
//! Elasticsearch prints them; `ilmrun` runs them.
//!
//! Policies are kept as cluster-wide documents of the section `ilm_policies`:
//! `{"version", "modified_date", "policy"}`.

use serde_json::{json, Map, Value as J};

use crate::api::Server;
use crate::error::{position, EsError, EsResult, Spot};

const SECTION: &str = "ilm_policies";

const PHASES: [&str; 5] = ["hot", "warm", "cold", "frozen", "delete"];

/// The actions a phase may have.
fn allowed(phase: &str) -> &'static [&'static str] {
    match phase {
        "hot" => &[
            "set_priority",
            "unfollow",
            "rollover",
            "readonly",
            "downsample",
            "shrink",
            "forcemerge",
            "searchable_snapshot",
        ],
        "warm" => &[
            "set_priority",
            "unfollow",
            "readonly",
            "downsample",
            "allocate",
            "migrate",
            "shrink",
            "forcemerge",
        ],
        "cold" => &[
            "set_priority",
            "unfollow",
            "readonly",
            "downsample",
            "searchable_snapshot",
            "allocate",
            "migrate",
            "freeze",
        ],
        "frozen" => &["unfollow", "searchable_snapshot"],
        "delete" => &["wait_for_snapshot", "delete"],
        _ => &[],
    }
}

const ACTIONS: [&str; 15] = [
    "set_priority",
    "unfollow",
    "rollover",
    "readonly",
    "downsample",
    "shrink",
    "forcemerge",
    "searchable_snapshot",
    "allocate",
    "migrate",
    "freeze",
    "wait_for_snapshot",
    "delete",
    "unfreeze",
    "total_shards_per_node",
];

/// `[line:col]` of a key (or its value) in the body.
fn pos(body: &[u8], key: &str, value: bool) -> String {
    position(body, key, if value { Spot::Value } else { Spot::Key })
        .map_or_else(|| "1:1".into(), |(l, c)| format!("{l}:{c}"))
}

/// The parse error Elasticsearch gives for a field deep in the request: each level of `path` (parser name,
/// field) wraps the error of the next, `leaf` is the innermost.
fn nested(at: &str, path: &[(&str, &str)], leaf: EsError) -> EsError {
    let mut cause = leaf.cause();
    for (parser, field) in path[1..].iter().rev() {
        let mut e = EsError::x_content(format!("[{at}] [{parser}] failed to parse field [{field}]")).cause();
        e.insert("caused_by".into(), J::Object(cause));
        cause = e;
    }
    let (parser, field) = path[0];
    let mut top = EsError::x_content(format!("[{at}] [{parser}] failed to parse field [{field}]"));
    let mut root = leaf;
    if path.len() > 1 {
        // (the root cause is the innermost parse error when the leaf is not one)
        if root.typ == "illegal_argument_exception" {
            let (p, f) = path[path.len() - 1];
            root = EsError::x_content(format!("[{at}] [{p}] failed to parse field [{f}]"));
        }
    }
    top.extra.push(("caused_by".into(), J::Object(cause)));
    top.inner = Some(Box::new(root));
    top
}

fn validation(msg: String) -> EsError {
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: 1: {msg};"),
    )
}

/// ES parses `min_age` as a TimeValue when the policy is put.
fn check_min_age(v: &J) -> EsResult<()> {
    let text = match v {
        J::String(s) => s.clone(),
        other => other.to_string(),
    };
    let t = text.trim();
    if t == "0" || t == "-1" || crate::util::parse_duration(t).is_some() {
        return Ok(());
    }
    Err(EsError::new(
        400,
        "illegal_argument_exception",
        format!(
            "failed to parse setting [min_age] with value [{text}] as a time value: unit is missing or unrecognized"
        ),
    ))
}

/// Checks a policy and fills the defaults Elasticsearch prints.
fn normalize(body: &J, raw: &[u8]) -> EsResult<J> {
    let unknown =
        |parser: &str, k: &str| EsError::x_content(format!("[{}] [{parser}] unknown field [{k}]", pos(raw, k, false)));
    let obj = body
        .as_object()
        .ok_or_else(|| EsError::parsing("request body is required"))?;
    if let Some(k) = obj.keys().find(|k| *k != "policy") {
        return Err(unknown("put_lifecycle_request", k));
    }
    let Some(policy) = obj.get("policy").and_then(|p| p.as_object()) else {
        return Err(EsError::illegal("Required [policy]"));
    };
    let mut out = Map::new();
    let mut phases_out = Map::new();
    for (k, v) in policy {
        match k.as_str() {
            "_meta" => {
                out.insert(k.clone(), v.clone());
            }
            "phases" => {
                for (name, phase) in v.as_object().into_iter().flatten() {
                    let po = phase.as_object().cloned().unwrap_or_default();
                    let mut ph = Map::new();
                    let min_age = po.get("min_age").cloned().unwrap_or_else(|| json!("0ms"));
                    check_min_age(&min_age)?;
                    ph.insert("min_age".into(), min_age);
                    let Some(actions) = po.get("actions").and_then(|a| a.as_object()) else {
                        // (reported where the phase object ends)
                        let at = end_of(raw, name);
                        return Err(nested(
                            &at,
                            &[
                                ("put_lifecycle_request", "policy"),
                                ("lifecycle_policy", "phases"),
                                ("phases", name),
                            ],
                            EsError::illegal("Required [actions]"),
                        ));
                    };
                    let mut acts = Map::new();
                    for (a, params) in actions {
                        if !ACTIONS.contains(&a.as_str()) {
                            let at = pos(raw, a, false);
                            let leaf = EsError::new(
                                400,
                                "named_object_not_found_exception",
                                format!("[{at}] unknown field [{a}]"),
                            );
                            return Err(nested(
                                &at,
                                &[
                                    ("put_lifecycle_request", "policy"),
                                    ("lifecycle_policy", "phases"),
                                    ("phases", name),
                                    ("phase", "actions"),
                                    ("actions", a),
                                ],
                                leaf,
                            ));
                        }
                        let mut p = params.clone();
                        if a == "delete" {
                            if let J::Object(m) = &mut p {
                                m.entry("delete_searchable_snapshot").or_insert(J::Bool(true));
                            }
                        }
                        acts.insert(a.clone(), p);
                    }
                    if let Some(k) = po.keys().find(|k| *k != "min_age" && *k != "actions") {
                        return Err(unknown("phase", k));
                    }
                    if !PHASES.contains(&name.as_str()) {
                        return Err(validation(format!(
                            "Timeseries lifecycle does not support phase [{name}]"
                        )));
                    }
                    if let Some(a) = acts.keys().find(|a| !allowed(name).contains(&a.as_str())) {
                        return Err(validation(format!("invalid action [{a}] defined in phase [{name}]")));
                    }
                    if name == "hot" && !acts.contains_key("rollover") {
                        let need: Vec<&str> = ["forcemerge", "shrink", "searchable_snapshot", "downsample"]
                            .into_iter()
                            .filter(|a| acts.contains_key(*a))
                            .collect();
                        if !need.is_empty() {
                            return Err(validation(format!(
                                "the [{}] action(s) may not be used in the [hot] phase without an accompanying [rollover] action",
                                need.join(", ")
                            )));
                        }
                    }
                    ph.insert("actions".into(), J::Object(acts));
                    phases_out.insert(name.clone(), J::Object(ph));
                }
            }
            _ => {
                // (the outer parser reports where it stopped: at the value of the unknown field)
                let leaf = unknown("lifecycle_policy", k);
                let mut top = EsError::x_content(format!(
                    "[{}] [put_lifecycle_request] failed to parse field [policy]",
                    pos(raw, k, true)
                ));
                top.extra.push(("caused_by".into(), J::Object(leaf.cause())));
                top.inner = Some(Box::new(leaf));
                return Err(top);
            }
        }
    }
    // (phases print in their order of execution)
    let mut ordered = Map::new();
    for p in PHASES {
        if let Some(v) = phases_out.remove(p) {
            ordered.insert(p.into(), v);
        }
    }
    let mut policy = Map::new();
    policy.insert("phases".into(), J::Object(ordered));
    policy.extend(out);
    Ok(J::Object(policy))
}

/// `line:col` just past the object that is the value of `key`.
fn end_of(raw: &[u8], key: &str) -> String {
    let Some((line, col)) = position(raw, key, Spot::Value) else {
        return "1:1".into();
    };
    // offset of the value start
    let mut off = 0;
    for _ in 1..line {
        off += raw[off..].iter().position(|b| *b == b'\n').map_or(0, |p| p + 1);
    }
    off += col - 1;
    let (mut depth, mut in_str, mut esc) = (0i32, false, false);
    for (i, &b) in raw.iter().enumerate().skip(off) {
        if in_str {
            match (esc, b) {
                (true, _) => esc = false,
                (false, b'\\') => esc = true,
                (false, b'"') => in_str = false,
                _ => {}
            }
            continue;
        }
        match b {
            b'"' => in_str = true,
            b'{' | b'[' => depth += 1,
            b'}' | b']' => {
                depth -= 1;
                if depth == 0 {
                    let before = &raw[..i];
                    let l = 1 + before.iter().filter(|b| **b == b'\n').count();
                    let c = 1 + i - before.iter().rposition(|b| *b == b'\n').map_or(0, |p| p + 1);
                    return format!("{l}:{c}");
                }
            }
            _ => {}
        }
    }
    format!("{line}:{col}")
}

fn not_found(name: &str) -> EsError {
    EsError::new(
        404,
        "resource_not_found_exception",
        format!("Lifecycle policy not found: {name}"),
    )
}

/// `PUT _ilm/policy/<name>`.
pub fn put(srv: &Server, name: &str, raw: &[u8]) -> EsResult<J> {
    let body: J = serde_json::from_slice(raw).map_err(|e| EsError::parsing(e.to_string()))?;
    let policy = normalize(&body, raw)?;
    let version = srv
        .meta(SECTION)
        .get(name)
        .and_then(|p| p["version"].as_u64())
        .unwrap_or(0)
        + 1;
    let date = crate::util::now_ms();
    srv.meta_put(
        SECTION,
        name,
        json!({"version": version, "modified_date": date, "policy": policy}),
    )?;
    Ok(json!({"acknowledged": true}))
}

/// `GET _ilm/policy[/<names>]`.
pub fn get(srv: &Server, names: Option<&str>) -> EsResult<J> {
    let all = srv.meta(SECTION);
    let mut out = Map::new();
    let wanted: Vec<&str> = names.map(|n| n.split(',').collect()).unwrap_or_default();
    for w in &wanted {
        if !w.contains('*') && !all.contains_key(*w) {
            return Err(not_found(w));
        }
    }
    for (n, p) in &all {
        if !wanted.is_empty() && !wanted.iter().any(|w| crate::util::wildcard(w, n)) {
            continue;
        }
        let date = p["modified_date"].as_u64().unwrap_or(0);
        out.insert(
            n.clone(),
            json!({
                "version": p["version"],
                "modified_date": crate::util_fmt::date_string(date as i64),
                "policy": p["policy"],
                "in_use_by": {
                    "indices": crate::ilmrun::users(srv, n),
                    "data_streams": crate::ilmrun::template_users(srv, n).1,
                    "composable_templates": crate::ilmrun::template_users(srv, n).0
                }
            }),
        );
    }
    Ok(J::Object(out))
}

/// `DELETE _ilm/policy/<name>`.
pub fn delete(srv: &Server, name: &str) -> EsResult<J> {
    let mut users = crate::ilmrun::users(srv, name);
    users.sort();
    if !users.is_empty() {
        return Err(EsError::illegal(format!(
            "Cannot delete policy [{name}]. It is in use by one or more indices: [{}]",
            users.join(", ")
        )));
    }
    if !srv.meta_delete(SECTION, name)? {
        return Err(not_found(name));
    }
    Ok(json!({"acknowledged": true}))
}

#[cfg(test)]
mod min_age_tests {
    use super::*;
    #[test]
    fn rejects_bad_min_age() {
        assert!(check_min_age(&json!("30d")).is_ok());
        assert!(check_min_age(&json!("0")).is_ok());
        assert!(check_min_age(&json!("30 days")).is_err());
        assert!(check_min_age(&json!(30)).is_err());
    }
}
