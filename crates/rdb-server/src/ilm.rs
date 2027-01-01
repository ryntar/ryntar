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
fn check_min_age(v: &J, at: &str) -> EsResult<()> {
    match v {
        J::String(s) => crate::util::time_value("min_age", s).map(drop),
        other => {
            let token = crate::docapi::token_name(other);
            Err(EsError::illegal(format!("Expected text at {at} but found {token}")))
        }
    }
}

/// What the value of a parameter of an action is read as.
#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Int,
    Long,
    IntOrNull,
    Bool,
    Text,
    Age,
    Size,
    /// Attributes of nodes and their values
    Words,
}

/// The name of the parser of an action in Elasticsearch, and its parameters.
fn parameters(action: &str) -> Option<(&str, &'static [(&'static str, Kind)])> {
    use Kind::*;
    Some(match action {
        "rollover" => (
            "rollover_conditions",
            &[
                ("max_age", Age),
                ("max_docs", Long),
                ("max_size", Size),
                ("max_primary_shard_size", Size),
                ("max_primary_shard_docs", Long),
                ("min_age", Age),
                ("min_docs", Long),
                ("min_size", Size),
                ("min_primary_shard_size", Size),
                ("min_primary_shard_docs", Long),
            ],
        ),
        "set_priority" => (action, &[("priority", IntOrNull)]),
        "forcemerge" => (action, &[("max_num_segments", Int), ("index_codec", Text)]),
        "allocate" => (
            action,
            &[
                ("number_of_replicas", Int),
                ("total_shards_per_node", Int),
                ("include", Words),
                ("exclude", Words),
                ("require", Words),
            ],
        ),
        "shrink" => (
            action,
            &[
                ("number_of_shards", Int),
                ("max_primary_shard_size", Size),
                ("allow_write_after_shrink", Bool),
            ],
        ),
        "wait_for_snapshot" => (action, &[("policy", Text)]),
        "migrate" => (action, &[("enabled", Bool)]),
        "searchable_snapshot" => (
            action,
            &[
                ("snapshot_repository", Text),
                ("force_merge_index", Bool),
                ("total_shards_per_node", Int),
                ("replicate_for", Age),
                ("force_merge_on_clone", Bool),
            ],
        ),
        "downsample" => (
            action,
            &[
                ("fixed_interval", Text),
                ("wait_timeout", Age),
                ("force_merge_index", Bool),
                ("sampling_method", Text),
            ],
        ),
        "delete" => (action, &[("delete_searchable_snapshot", Bool)]),
        "readonly" | "unfollow" | "freeze" | "unfreeze" => (action, &[]),
        _ => return None,
    })
}

/// Refuses parameters of an action that Elasticsearch refuses when the policy is put, and not when an index comes to the
/// action: with the error of the parser of the action, and where it stops. `path`: where the action is in the body.
/// (Places are looked for when there is an error: each search reads the body from its beginning.)
fn check_action(action: &str, params: &J, raw: &[u8], path: &str) -> Result<(), Box<(String, EsError)>> {
    let Some((parser, known)) = parameters(action) else {
        return Ok(());
    };
    let Some(given) = params.as_object() else {
        let at = pos(raw, path, true);
        let token = crate::docapi::token_name(params);
        let e = format!("[{at}] [{parser}] Expected START_OBJECT but was: {token}");
        return Err(Box::new((at, EsError::x_content(e))));
    };
    for (k, v) in given {
        let of = format!("{path}\0{k}");
        let Some((_, kind)) = known.iter().find(|(name, _)| name == k) else {
            let names: Vec<&str> = known.iter().map(|(name, _)| *name).collect();
            let hint = crate::query::did_you_mean(k, &names);
            let e = format!("[{}] [{parser}] unknown field [{k}]{hint}", pos(raw, &of, false));
            return Err(Box::new((pos(raw, &of, true), EsError::x_content(e))));
        };
        let whole = |least: i64, most: i64| {
            let n = v.as_i64().or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()));
            n.is_some_and(|n| (least..=most).contains(&n))
        };
        let text = v.as_str().map(str::trim);
        let fits = match kind {
            Kind::IntOrNull if v.is_null() => true,
            Kind::Int | Kind::IntOrNull => whole(i32::MIN.into(), i32::MAX.into()),
            Kind::Long => whole(i64::MIN, i64::MAX),
            Kind::Bool => v.is_boolean() || matches!(text, Some("true" | "false")),
            Kind::Text => v.is_string(),
            Kind::Words => v
                .as_object()
                .is_some_and(|o| o.values().all(|x| !x.is_object() && !x.is_array())),
            Kind::Age | Kind::Size => {
                let size = matches!(kind, Kind::Size);
                text.is_some_and(|t| crate::datastream::limit_of(t, size).is_some())
            }
        };
        let method = v.as_str().filter(|_| k == "sampling_method");
        let method = method.map_or(Ok(()), |m| crate::downsample::Method::of(m).map(drop));
        if fits && method.is_ok() {
            continue;
        }
        let at = pos(raw, &of, true);
        let mut e = EsError::x_content(format!("[{at}] [{parser}] failed to parse field [{k}]"));
        if let Err(why) = method {
            e.extra.push(("caused_by".into(), J::Object(why.cause())));
            return Err(Box::new((at, e)));
        }
        let what = match kind {
            Kind::Age => "a time value",
            Kind::Size => "a size in bytes",
            _ => return Err(Box::new((at, e))),
        };
        if let Some(text) = v.as_str() {
            let why =
                format!("failed to parse setting [{k}] with value [{text}] as {what}: unit is missing or unrecognized");
            e.extra
                .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
        }
        return Err(Box::new((at, e)));
    }
    // the values together, as the constructor of the action has them
    let at = || end_of(raw, path);
    let get = |k: &str| given.get(k).filter(|v| !v.is_null());
    let int = |k: &str| get(k).and_then(|v| v.as_i64().or_else(|| v.as_str()?.trim().parse().ok()));
    let missing = |k: &str| (!given.contains_key(k)).then(|| format!("Required [{k}]"));
    let absent = match action {
        "rollover" if !given.keys().any(|k| k.starts_with("max_")) => {
            Some("At least one max_* rollover condition must be set.".to_string())
        }
        "set_priority" => missing("priority"),
        "forcemerge" => missing("max_num_segments"),
        "wait_for_snapshot" => missing("policy"),
        "searchable_snapshot" => missing("snapshot_repository"),
        "downsample" => missing("fixed_interval"),
        _ => None,
    };
    if let Some(why) = absent {
        return Err(Box::new((at(), EsError::illegal(why))));
    }
    let bad = match action {
        "set_priority" if int("priority").is_some_and(|n| n < 0) => "[priority] must be 0 or greater".to_string(),
        "forcemerge" if int("max_num_segments").is_some_and(|n| n < 1) => {
            "[max_num_segments] must be a positive integer".into()
        }
        "forcemerge" => match get("index_codec").and_then(|c| c.as_str()) {
            Some(codec) if codec != "best_compression" => format!("unknown index codec: [{codec}]"),
            _ => return Ok(()),
        },
        "allocate" => {
            let words = ["include", "exclude", "require"];
            let named = words
                .iter()
                .any(|k| get(k).and_then(|o| o.as_object()).is_some_and(|o| !o.is_empty()));
            if !named && int("number_of_replicas").is_none() && int("total_shards_per_node").is_none() {
                "At least one of include, exclude, require, number_of_replicas or total_shards_per_node must contain attributes for action allocate".into()
            } else if int("number_of_replicas").is_some_and(|n| n < 0) {
                "[number_of_replicas] must be >= 0".into()
            } else if int("total_shards_per_node").is_some_and(|n| n < -1) {
                "[total_shards_per_node] must be >= -1".into()
            } else {
                return Ok(());
            }
        }
        "shrink" => match (
            int("number_of_shards"),
            get("max_primary_shard_size").and_then(|s| s.as_str()),
        ) {
            (Some(_), Some(_)) => "Cannot set both [number_of_shards] and [max_primary_shard_size]".into(),
            (None, None) => "Either [number_of_shards] or [max_primary_shard_size] must be set".into(),
            (Some(n), _) if n < 1 => "[number_of_shards] must be greater than 0".into(),
            (_, Some(s)) if crate::datastream::byte_size(s).is_none_or(|n| n == 0) => {
                "[max_primary_shard_size] must be greater than 0".into()
            }
            _ => return Ok(()),
        },
        "wait_for_snapshot" if get("policy").is_some_and(|p| p == "") => "policy name must be specified".into(),
        "searchable_snapshot" => {
            if get("snapshot_repository").is_some_and(|r| r == "") {
                "the snapshot repository must be specified".into()
            } else if int("total_shards_per_node").is_some_and(|n| n < 1) {
                "[total_shards_per_node] must be >= 1".into()
            } else {
                return Ok(());
            }
        }
        _ => return Ok(()),
    };
    let mut e = EsError::x_content(format!("Failed to build [{action}] after last required field arrived"));
    e.extra
        .push(("caused_by".into(), J::Object(EsError::illegal(bad).cause())));
    Err(Box::new((at(), e)))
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
    // (a value of another kind than its field has, as the parser of the object above tells it)
    let other = |parser: &str, path: &str, v: &J| {
        let (at, k) = (pos(raw, path, true), path.rsplit('\0').next().unwrap_or(path));
        let token = crate::docapi::token_name(v);
        (
            at.clone(),
            EsError::x_content(format!("[{at}] [{parser}] {k} doesn't support values of type: {token}")),
        )
    };
    let policy = match obj.get("policy") {
        Some(J::Object(p)) => p,
        Some(v) => return Err(other("put_lifecycle_request", "policy", v).1),
        None => return Err(EsError::illegal("Required [policy]")),
    };
    const POLICY: (&str, &str) = ("put_lifecycle_request", "policy");
    for k in ["phases", "_meta"] {
        match policy.get(k) {
            Some(J::Object(_)) => {}
            None if k == "_meta" => {}
            None => {
                return Err(nested(
                    &end_of(raw, "policy"),
                    &[POLICY],
                    EsError::illegal("Required [phases]"),
                ))
            }
            Some(v) => {
                let (at, leaf) = other("lifecycle_policy", &format!("policy\0{k}"), v);
                return Err(nested(&at, &[POLICY], leaf));
            }
        }
    }
    let mut out = Map::new();
    let mut phases_out = Map::new();
    for (k, v) in policy {
        match k.as_str() {
            "_meta" => {
                out.insert(k.clone(), v.clone());
            }
            "phases" => {
                for (name, phase) in v.as_object().into_iter().flatten() {
                    let here = format!("policy\0phases\0{name}");
                    let of_phase = [POLICY, ("lifecycle_policy", "phases"), ("phases", name.as_str())];
                    let Some(po) = phase.as_object() else {
                        let at = pos(raw, &here, true);
                        let token = crate::docapi::token_name(phase);
                        let e = EsError::x_content(format!("[{at}] [phase] Expected START_OBJECT but was: {token}"));
                        return Err(nested(&at, &of_phase, e));
                    };
                    let mut ph = Map::new();
                    let min_age = po.get("min_age").cloned().unwrap_or_else(|| json!("0ms"));
                    let age_at = || pos(raw, &format!("{here}\0min_age"), true);
                    if check_min_age(&min_age, "").is_err() {
                        let at = age_at();
                        let of_age = [of_phase[0], of_phase[1], of_phase[2], ("phase", "min_age")];
                        check_min_age(&min_age, &at).map_err(|e| nested(&at, &of_age, e))?;
                    }
                    ph.insert("min_age".into(), min_age);
                    let actions = match po.get("actions") {
                        Some(J::Object(a)) => a,
                        Some(v) => {
                            let (at, leaf) = other("phase", &format!("{here}\0actions"), v);
                            return Err(nested(&at, &of_phase, leaf));
                        }
                        // (reported where the phase object ends)
                        None => {
                            let why = EsError::illegal("Required [actions]");
                            return Err(nested(&end_of(raw, &here), &of_phase, why));
                        }
                    };
                    let mut acts = Map::new();
                    for (a, params) in actions {
                        let there = format!("{here}\0actions\0{a}");
                        if !ACTIONS.contains(&a.as_str()) {
                            let at = pos(raw, &there, false);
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
                        check_action(a, params, raw, &there).map_err(|e| {
                            let (at, leaf) = *e;
                            let path = [
                                ("put_lifecycle_request", "policy"),
                                ("lifecycle_policy", "phases"),
                                ("phases", name.as_str()),
                                ("phase", "actions"),
                                ("actions", a.as_str()),
                            ];
                            nested(&at, &path, leaf)
                        })?;
                        let mut p = params.clone();
                        if a == "delete" {
                            if let J::Object(m) = &mut p {
                                m.entry("delete_searchable_snapshot").or_insert(J::Bool(true));
                            }
                        }
                        if a == "downsample" {
                            if let J::Object(m) = &mut p {
                                m.entry("wait_timeout").or_insert_with(|| json!("1d"));
                            }
                        }
                        acts.insert(a.clone(), p);
                    }
                    if let Some(k) = po.keys().find(|k| *k != "min_age" && *k != "actions") {
                        let key = format!("{here}\0{k}");
                        let e = EsError::x_content(format!("[{}] [phase] unknown field [{k}]", pos(raw, &key, false)));
                        return Err(nested(&pos(raw, &key, true), &of_phase, e));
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
                        let need: Vec<&str> = ["readonly", "forcemerge", "shrink", "searchable_snapshot", "downsample"]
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
    check_downsampling(&ordered)?;
    let mut policy = Map::new();
    policy.insert("phases".into(), J::Object(ordered));
    policy.extend(out);
    Ok(J::Object(policy))
}

/// An index that has been downsampled in one phase can only be made coarser in the next.
fn check_downsampling(phases: &Map<String, J>) -> EsResult<()> {
    use crate::downsample::{Config, Method};
    let mut last: Option<(&str, Config)> = None;
    for (name, phase) in phases {
        let p = &phase["actions"]["downsample"];
        let method = Method::of(p["sampling_method"].as_str().unwrap_or("aggregate"))?;
        // (an interval that is none is found when an index comes to it)
        let Some(now) = p["fixed_interval"].as_str().and_then(|i| Config::new(i, method).ok()) else {
            continue;
        };
        if let Some((before, was)) = &last {
            let must = match now.about() {
                n if n <= was.about() => "greater than",
                n if n % was.about() != 0 => "a multiple of",
                _ => "",
            };
            if !must.is_empty() {
                return Err(validation(format!(
                    "Downsampling interval [{}] for phase [{name}] must be {must} the interval [{}] for phase [{before}]",
                    now.interval, was.interval
                )));
            }
            if method.name() != was.method.name() {
                return Err(validation(format!(
                    "Downsampling method [{}] for phase [{name}] must be compatible with the method [{}] for phase [{before}]",
                    method.name(),
                    was.method.name()
                )));
            }
        }
        last = Some((name, now));
    }
    Ok(())
}

/// `line:col` just past the object that is the value of `key`.
pub(crate) fn end_of(raw: &[u8], key: &str) -> String {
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

/// The names Elasticsearch takes for a policy.
fn check_name(name: &str) -> EsResult<()> {
    let wrong = match name {
        _ if name.contains(',') => "must not contain ','".to_string(),
        _ if name.contains(' ') => "must not contain spaces".into(),
        _ if name.starts_with('_') => "must not start with '_'".into(),
        _ if name.len() > 255 => format!("name is too long, ({} > 255)", name.len()),
        _ => return Ok(()),
    };
    Err(EsError::illegal(format!("invalid policy name [{name}]: {wrong}")))
}

/// `PUT _ilm/policy/<name>`.
pub fn put(srv: &Server, name: &str, raw: &[u8]) -> EsResult<J> {
    check_name(name)?;
    let body: J = crate::jsonin::from_slice(raw).map_err(|e| EsError::parsing(e.to_string()))?;
    let policy = normalize(&body, raw)?;
    for (phase, def) in policy["phases"].as_object().into_iter().flatten() {
        let saved_by = def["actions"]["wait_for_snapshot"]["policy"].as_str();
        if let Some(of) = saved_by.filter(|of| srv.meta_doc(crate::slm::POLICIES, of).is_none()) {
            return Err(EsError::illegal(format!(
                "no such snapshot lifecycle policy [{of}], the snapshot lifecycle policy referenced by the \
                 [wait_for_snapshot] action in the [{phase}] phase must exist before it can be referenced by an ILM policy"
            )));
        }
    }
    let stored = std::cell::RefCell::new(None);
    // (each change has a version of its own, and the same policy again is no change)
    crate::rights::changed(srv, SECTION, name, |old| {
        stored.take();
        if let Some(same) = old.filter(|o| o["policy"] == policy) {
            return Ok(Some(same.clone()));
        }
        let version = old.and_then(|p| p["version"].as_u64()).unwrap_or(0) + 1;
        let new = json!({"version": version, "modified_date": crate::util::now_ms(), "policy": policy});
        *stored.borrow_mut() = Some(new.clone());
        Ok(Some(new))
    })?;
    if let Some(new) = stored.take() {
        crate::ilmrun::renew_phases(srv, name, &new)?;
    }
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
    let used = crate::ilmrun::users_of_all(srv);
    for (n, p) in &all {
        if !wanted.is_empty() && !wanted.iter().any(|w| crate::util::named(w, n)) {
            continue;
        }
        let used = used.get(n).cloned().unwrap_or_default();
        let date = p["modified_date"].as_u64().unwrap_or(0);
        out.insert(
            n.clone(),
            json!({
                "version": p["version"],
                "modified_date": crate::util_fmt::date_string(date as i64),
                "policy": p["policy"],
                "in_use_by": {
                    "indices": used.indices, "data_streams": used.streams, "composable_templates": used.templates
                }
            }),
        );
    }
    Ok(J::Object(out))
}

/// `DELETE _ilm/policy/<name>`.
pub fn delete(srv: &Server, name: &str) -> EsResult<J> {
    let unused = || {
        let mut users = crate::ilmrun::users(srv, name);
        users.sort();
        match users.is_empty() {
            true => Ok(()),
            false => Err(EsError::illegal(format!(
                "Cannot delete policy [{name}]. It is in use by one or more indices: [{}]",
                users.join(", ")
            ))),
        }
    };
    unused()?;
    let old = srv.meta_doc(SECTION, name);
    if !srv.meta_delete(SECTION, name)? {
        return Err(not_found(name));
    }
    // (an index may have come under it meanwhile: it is put back, if nobody has put another one)
    if let (Err(e), Some(old)) = (unused(), old) {
        srv.meta_replace(SECTION, name, None, Some((*old).clone()))?;
        return Err(e);
    }
    Ok(json!({"acknowledged": true}))
}

#[cfg(test)]
mod min_age_tests {
    use super::*;

    /// What Elasticsearch 9.5.7 takes and refuses, recorded from it.
    #[test]
    fn parameters_of_actions_are_checked_when_the_policy_is_put() {
        let put = |phase: &str, actions: &J| {
            let body = json!({"policy": {"phases": {phase: {"actions": actions}}}});
            normalize(&body, body.to_string().as_bytes()).map(|_| ())
        };
        let with = |action: &str, p: &J| match action {
            "forcemerge" | "shrink" | "searchable_snapshot" | "downsample" | "readonly" => {
                json!({"rollover": {"max_docs": 1}, action: p})
            }
            _ => json!({action: p}),
        };
        let taken = [
            ("hot", "rollover", json!({"max_docs": 0})),
            ("hot", "rollover", json!({"max_docs": "5"})),
            ("hot", "rollover", json!({"max_docs": -1})),
            ("hot", "rollover", json!({"max_size": "-1b"})),
            (
                "hot",
                "rollover",
                json!({"max_size": "5gb", "min_age": "1h", "min_size": "1b", "min_primary_shard_docs": 1,
                "min_primary_shard_size": "1kb", "max_primary_shard_size": "1gb", "max_primary_shard_docs": 4}),
            ),
            ("hot", "set_priority", json!({"priority": null})),
            ("hot", "set_priority", json!({"priority": "5"})),
            (
                "hot",
                "forcemerge",
                json!({"max_num_segments": "2", "index_codec": "best_compression"}),
            ),
            (
                "hot",
                "shrink",
                json!({"number_of_shards": 1, "allow_write_after_shrink": true}),
            ),
            ("warm", "allocate", json!({"number_of_replicas": 1})),
            ("warm", "allocate", json!({"include": {"a": 1}})),
            ("warm", "migrate", json!({})),
            ("warm", "migrate", json!({"enabled": false})),
            ("delete", "delete", json!({})),
            ("delete", "delete", json!({"delete_searchable_snapshot": true})),
        ];
        for (phase, action, p) in &taken {
            assert!(put(phase, &with(action, p)).is_ok(), "{action} {p}");
        }
        let refused = [
            (
                "hot",
                "rollover",
                json!({}),
                "[actions] failed to parse field [rollover]",
            ),
            (
                "hot",
                "rollover",
                json!({"max_agee": "1d"}),
                "[rollover_conditions] unknown field [max_agee] did you mean any of [max_age, max_size, min_age]?",
            ),
            (
                "hot",
                "rollover",
                json!({"max_age": "1x"}),
                "[rollover_conditions] failed to parse field [max_age]",
            ),
            (
                "hot",
                "rollover",
                json!({"min_docs": 1}),
                "[actions] failed to parse field [rollover]",
            ),
            (
                "hot",
                "rollover",
                json!({"max_docs": 1, "foo": 2}),
                "[rollover_conditions] unknown field [foo]",
            ),
            ("hot", "rollover", json!({"max_size": "5"}), "max_size"),
            ("hot", "rollover", json!({"max_docs": null}), "max_docs"),
            (
                "hot",
                "rollover",
                J::Null,
                "[rollover_conditions] Expected START_OBJECT but was: VALUE_NULL",
            ),
            (
                "hot",
                "set_priority",
                json!({}),
                "[actions] failed to parse field [set_priority]",
            ),
            (
                "hot",
                "set_priority",
                json!({"priority": -1}),
                "Failed to build [set_priority] after last required field arrived",
            ),
            (
                "hot",
                "set_priority",
                json!({"priority": 5, "x": 1}),
                "[set_priority] unknown field [x]",
            ),
            ("hot", "readonly", json!({"x": 1}), "[readonly] unknown field [x]"),
            (
                "hot",
                "readonly",
                json!(5),
                "[readonly] Expected START_OBJECT but was: VALUE_NUMBER",
            ),
            ("hot", "unfollow", json!({"a": 1}), "[unfollow] unknown field [a]"),
            (
                "hot",
                "forcemerge",
                json!({}),
                "[actions] failed to parse field [forcemerge]",
            ),
            (
                "hot",
                "forcemerge",
                json!({"max_num_segments": 0}),
                "Failed to build [forcemerge]",
            ),
            (
                "hot",
                "forcemerge",
                json!({"max_num_segments": 1, "index_codec": "foo"}),
                "Failed to build [forcemerge]",
            ),
            ("hot", "shrink", json!({}), "Failed to build [shrink]"),
            (
                "hot",
                "shrink",
                json!({"number_of_shards": 0}),
                "Failed to build [shrink]",
            ),
            (
                "hot",
                "shrink",
                json!({"number_of_shards": 1, "max_primary_shard_size": "1gb"}),
                "Failed to build [shrink]",
            ),
            (
                "hot",
                "searchable_snapshot",
                json!({}),
                "[actions] failed to parse field [searchable_snapshot]",
            ),
            (
                "hot",
                "downsample",
                json!({}),
                "[actions] failed to parse field [downsample]",
            ),
            ("warm", "allocate", json!({}), "Failed to build [allocate]"),
            (
                "warm",
                "allocate",
                json!({"number_of_replicas": -1}),
                "Failed to build [allocate]",
            ),
            (
                "warm",
                "allocate",
                json!({"total_shards_per_node": -2}),
                "Failed to build [allocate]",
            ),
            (
                "warm",
                "allocate",
                json!({"include": {"a": "b"}, "foo": 1}),
                "[allocate] unknown field [foo]",
            ),
            (
                "warm",
                "migrate",
                json!({"enabled": "x"}),
                "[migrate] failed to parse field [enabled]",
            ),
            (
                "warm",
                "forcemerge",
                json!({"max_num_segments": -1}),
                "Failed to build [forcemerge]",
            ),
            (
                "delete",
                "delete",
                json!({"delete_searchable_snapshot": "x"}),
                "[delete] failed to parse field",
            ),
            ("delete", "delete", json!({"x": true}), "[delete] unknown field [x]"),
            (
                "delete",
                "wait_for_snapshot",
                json!({}),
                "[actions] failed to parse field [wait_for_snapshot]",
            ),
            (
                "delete",
                "wait_for_snapshot",
                json!({"policy": ""}),
                "Failed to build [wait_for_snapshot]",
            ),
        ];
        for (phase, action, p, why) in &refused {
            let actions = if *phase == "hot" {
                with(action, p)
            } else {
                json!({*action: p})
            };
            let e = put(phase, &actions).expect_err(why);
            assert_eq!(
                (e.status, e.typ.as_str()),
                (400, "x_content_parse_exception"),
                "{action} {p}"
            );
            let root = e.inner.as_ref().map(|r| r.reason.clone()).unwrap_or_default();
            assert!(root.contains(why), "{action} {p}: {root}");
        }
    }

    #[test]
    fn rejects_bad_min_age() {
        for fine in ["30d", "0", "-1", "30D", "30 d"] {
            assert!(check_min_age(&json!(fine), "").is_ok(), "{fine}");
        }
        for bad in [json!("30 days"), json!("30M"), json!("-2d"), json!(30), J::Null] {
            assert!(check_min_age(&bad, "").is_err(), "{bad}");
        }
    }
}
