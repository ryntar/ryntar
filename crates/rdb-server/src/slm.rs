//! Snapshot lifecycle policies: the API `_slm/*`. Policies are checked and printed as Elasticsearch does it; `slmrun`
//! runs them.
//!
//! Policies are cluster-wide documents of the section `slm_policies`: `{"version", "modified_date", "policy"}`. What they
//! did is apart from them ([`crate::slmrun::STATE`]).

use serde_json::{json, Map, Value as J};

use crate::api::{ok, Server};
use crate::error::{position, EsError, EsResult, Spot};
use crate::http::{Request, Response};
use crate::slmrun;
use crate::util_fmt::date_string;

pub(crate) const POLICIES: &str = "slm_policies";

/// Snapshots may hold so many bytes of metadata, the name of the policy among them.
const METADATA: usize = 1024;

pub(crate) fn route(srv: &Server, req: &Request, parts: &[&str]) -> Option<EsResult<Response>> {
    let parts = parts.get(1..)?;
    let known = matches!(
        (req.method.as_str(), parts),
        ("GET", ["policy"] | ["policy", _] | ["stats"] | ["status"])
            | ("PUT" | "DELETE", ["policy", _])
            | ("PUT" | "POST", ["policy", _, "_execute"])
            | ("POST", ["_execute_retention"] | ["start"] | ["stop"])
    );
    known.then(|| {
        check_parameters(req)?;
        if req.method != "GET" {
            // (a leader of a version before would not run them)
            srv.masters_know(6, "snapshot lifecycle management")?;
        }
        let human = req.flag("human");
        ok(match (req.method.as_str(), parts) {
            ("GET", ["policy"]) => get(srv, None, human)?,
            ("GET", ["policy", names]) => get(srv, Some(names), human)?,
            ("GET", ["stats"]) => slmrun::stats(srv),
            ("GET", ["status"]) => json!({"operation_mode": slmrun::mode(srv)}),
            ("PUT", ["policy", id]) => put(srv, id, &req.body)?,
            ("DELETE", ["policy", id]) => delete(srv, id)?,
            (_, ["policy", id, "_execute"]) => json!({"snapshot_name": slmrun::execute(srv, id)?}),
            (_, ["_execute_retention"]) => {
                slmrun::retain_now(srv)?;
                json!({"acknowledged": true})
            }
            (_, ["start"]) => slmrun::set_mode(srv, true)?,
            (_, ["stop"]) => slmrun::set_mode(srv, false)?,
            _ => return Err(EsError::new(500, "exception", "not a path of _slm")),
        })
    })
}

fn check_parameters(req: &Request) -> EsResult<()> {
    const KNOWN: [&str; 7] = [
        "timeout",
        "master_timeout",
        "pretty",
        "human",
        "error_trace",
        "filter_path",
        "format",
    ];
    for (k, v) in &req.query {
        if !KNOWN.contains(&k.as_str()) {
            let why = format!("request [{}] contains unrecognized parameter: [{k}]", req.path);
            return Err(EsError::illegal(why));
        }
        if k.ends_with("timeout") {
            crate::util::time_value(k, v)?;
        }
    }
    Ok(())
}

// ------------------------------------------------------------------ schedules

/// When a policy makes its snapshots.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Schedule {
    Cron(Box<crate::cron::Cron>),
    /// so many milliseconds, counted from the last change of the policy
    Every(i64),
}

impl Schedule {
    pub(crate) fn parse(text: &str) -> Option<Schedule> {
        if let Some(every) = interval(text) {
            return (every > 0).then_some(Schedule::Every(every));
        }
        crate::cron::Cron::parse(text).map(|c| Schedule::Cron(c.into()))
    }

    /// The first time after `after`, for a policy that was changed last at `modified`.
    pub(crate) fn next(&self, modified: i64, after: i64) -> Option<i64> {
        match self {
            Schedule::Cron(c) => c.next_after(after),
            Schedule::Every(ms) => {
                let gone = after.saturating_sub(modified).max(0) / ms;
                modified.checked_add(gone.checked_add(1)?.checked_mul(*ms)?)
            }
        }
    }

    /// The time between its next two snapshots; `None`: there are no two.
    fn distance(&self, now: i64) -> Option<i64> {
        match self {
            Schedule::Every(ms) => Some(*ms),
            Schedule::Cron(c) => {
                let first = c.next_after(now)?;
                Some(c.next_after(first)? - first)
            }
        }
    }
}

/// A schedule that is a time; -1 and what is less than a millisecond are 0.
fn interval(text: &str) -> Option<i64> {
    let time = crate::util::time_value("schedule", text).ok()?;
    Some(time.map_or(0, |t| i64::try_from(t.as_millis()).unwrap_or(i64::MAX)))
}

// ------------------------------------------------------------------ the body of a policy

fn at(raw: &[u8], key: &str) -> String {
    position(raw, key, Spot::Value).map_or_else(|| "1:1".into(), |(l, c)| format!("{l}:{c}"))
}

fn caused(mut e: EsError, by: EsError) -> EsError {
    e.extra.push(("caused_by".into(), J::Object(by.cause())));
    e
}

fn not_of_type(at: &str, parser: &str, key: &str, v: &J) -> EsError {
    let token = crate::docapi::token_name(v);
    EsError::x_content(format!(
        "[{at}] [{parser}] {key} doesn't support values of type: {token}"
    ))
}

/// A time as it was given, in the one way each can be written.
fn time_text(text: &str) -> String {
    let t = text.trim().to_ascii_lowercase();
    let digits = t.trim_start_matches('-').bytes().take_while(u8::is_ascii_digit).count();
    let (number, unit) = t.split_at(digits + usize::from(t.starts_with('-')));
    let number: i64 = number.parse().unwrap_or(0);
    match unit.trim() {
        "" if number == 0 => "0ms".into(),
        unit => format!("{number}{unit}"),
    }
}

/// A count as Elasticsearch takes it: a number, or text that is one.
fn count(raw: &[u8], key: &str, v: &J) -> EsResult<i64> {
    const PARSER: &str = "snapshot_retention";
    let at = at(raw, key);
    let wrong = |cause: EsError| {
        caused(
            EsError::x_content(format!("[{at}] [{PARSER}] failed to parse field [{key}]")),
            cause,
        )
    };
    let n = match v {
        J::Number(n) => n.as_f64().unwrap_or(f64::MAX).trunc(),
        J::String(s) => s.trim().parse::<f64>().ok().filter(|f| f.is_finite()).ok_or_else(|| {
            let mut e = EsError::illegal(format!("For input string: \"{s}\""));
            e.typ = "number_format_exception".into();
            wrong(e)
        })?,
        other => return Err(not_of_type(&at, PARSER, key, other)),
    };
    if n < f64::from(i32::MIN) || n > f64::from(i32::MAX) {
        return Err(wrong(EsError::x_content(format!(
            "Numeric value ({v}) out of range of int ({} - {})",
            i32::MIN,
            i32::MAX
        ))));
    }
    Ok(n as i64)
}

/// The part `retention`, as it is printed.
fn retention(raw: &[u8], v: &Map<String, J>) -> EsResult<J> {
    let outer = |at: String, cause: EsError| {
        let e = EsError::x_content(format!("[{at}] [snapshot_lifecycle] failed to parse field [retention]"));
        // (the root cause is the innermost error of the parser, not what that was caused by)
        let root = cause.clone();
        let mut e = caused(e, cause);
        e.inner = Some(Box::new(root));
        e
    };
    let (mut expire, mut min, mut max) = (None, None, None);
    for (k, v) in v {
        match (k.as_str(), v) {
            ("expire_after", J::String(s)) => expire = Some(s),
            ("expire_after", other) => {
                let at = at(raw, k);
                let e = not_of_type(&at, "snapshot_retention", k, other);
                return Err(outer(at, e));
            }
            ("min_count", v) => min = Some(count(raw, k, v).map_err(|e| outer(at(raw, k), e))?),
            ("max_count", v) => max = Some(count(raw, k, v).map_err(|e| outer(at(raw, k), e))?),
            // (Elasticsearch takes other names, and does not say that it knows nothing of them)
            _ => {}
        }
    }
    let built = || -> EsResult<J> {
        let mut out = Map::new();
        if let Some(s) = expire {
            crate::util::time_value("expire_after", s)?;
            out.insert("expire_after".into(), json!(time_text(s)));
        }
        for (what, key, n) in [("minimum", "min_count", min), ("maximum", "max_count", max)] {
            let Some(n) = n else { continue };
            if n < 1 {
                let why = format!("{what} snapshot count must be at least 1, but was: {n}");
                return Err(EsError::illegal(why));
            }
            out.insert(key.into(), json!(n));
        }
        if let (Some(min), Some(max)) = (min, max) {
            if min > max {
                let why = format!("minimum snapshot count {min} cannot be larger than maximum snapshot count {max}");
                return Err(EsError::illegal(why));
            }
        }
        Ok(J::Object(out))
    };
    built().map_err(|e| {
        let of = EsError::x_content("Failed to build [snapshot_retention] after last required field arrived");
        outer(crate::ilm::end_of(raw, "retention"), caused(of, e))
    })
}

/// A value as Java prints it within a message.
fn java_text(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Array(a) => format!("[{}]", a.iter().map(java_text).collect::<Vec<_>>().join(", ")),
        other => other.to_string(),
    }
}

/// Reads a policy: as it is printed, with its schedule.
fn parse(raw: &[u8]) -> EsResult<Map<String, J>> {
    const PARSER: &str = "snapshot_lifecycle";
    if raw.iter().all(u8::is_ascii_whitespace) {
        return Err(EsError::new(400, "parse_exception", "request body is required"));
    }
    let body: J = crate::jsonin::from_slice(raw).map_err(|e| EsError::parsing(e.to_string()))?;
    let Some(o) = body.as_object() else {
        let token = crate::docapi::token_name(&body);
        return Err(EsError::x_content(format!(
            "[1:1] [{PARSER}] Expected START_OBJECT but was: {token}"
        )));
    };
    let mut read = Map::new();
    for (k, v) in o {
        let kind = match k.as_str() {
            "name" | "schedule" | "repository" | "unhealthy_if_no_snapshot_within" => v.is_string(),
            "config" | "retention" => v.is_object(),
            _ => continue,
        };
        if !kind {
            return Err(not_of_type(&at(raw, k), PARSER, k, v));
        }
        let v = match (k.as_str(), v) {
            ("retention", J::Object(r)) => retention(raw, r)?,
            ("unhealthy_if_no_snapshot_within", J::String(s)) => {
                let time = crate::util::time_value(k, s).map_err(|e| {
                    let of = format!("[{}] [{PARSER}] failed to parse field [{k}]", at(raw, k));
                    caused(EsError::x_content(of), e)
                })?;
                json!(time.map_or("-1".into(), |t| crate::ilmrun::human(t.as_millis() as u64)))
            }
            _ => v.clone(),
        };
        read.insert(k.clone(), v);
    }
    let absent: Vec<&str> = ["name", "schedule", "repository"]
        .into_iter()
        .filter(|k| !read.contains_key(*k))
        .collect();
    if !absent.is_empty() {
        return Err(EsError::illegal(format!("Required [{}]", absent.join(", "))));
    }
    // (in the order it is printed)
    let order = [
        "name",
        "schedule",
        "repository",
        "config",
        "retention",
        "unhealthy_if_no_snapshot_within",
    ];
    Ok(order
        .into_iter()
        .filter_map(|k| Some((k.to_string(), read.remove(k)?)))
        .collect())
}

fn text<'a>(policy: &'a Map<String, J>, key: &str) -> &'a str {
    policy.get(key).and_then(J::as_str).unwrap_or_default()
}

/// What is wrong with a policy that can be read, all of it at once.
fn check(id: &str, policy: &Map<String, J>, now: i64) -> EsResult<Schedule> {
    use crate::snapshot::{INVALID_FILENAME_CHARS as CHARS, INVALID_FILENAME_TEXT as CHARS_TEXT};
    let mut wrong: Vec<String> = Vec::new();
    // the id
    if id.contains(CHARS) {
        let why = format!("invalid policy id [{id}]: must not contain the following characters {CHARS_TEXT}");
        wrong.push(why);
    }
    if id.starts_with('_') {
        wrong.push(format!("invalid policy id [{id}]: must not start with '_'"));
    }
    if id.len() > 255 {
        let long = id.len();
        wrong.push(format!(
            "invalid policy id [{id}]: name is too long, ({long} > 255 bytes)"
        ));
    }
    // the name of the snapshots
    let name = text(policy, "name");
    let resolved = crate::dmname::resolve_at(name, now)?;
    let mut of_name = |why: &str| wrong.push(format!("invalid snapshot name [{name}]: {why}"));
    if resolved.is_empty() {
        of_name("cannot be empty");
    }
    if resolved.contains('#') {
        of_name("must not contain '#'");
    }
    if resolved.starts_with('_') {
        of_name("must not start with '_'");
    }
    if resolved.to_lowercase() != resolved {
        of_name("must be lowercase");
    }
    if resolved.contains(CHARS) {
        of_name(&format!(
            "must not contain contain the following characters {CHARS_TEXT}"
        ));
    }
    // the schedule
    let when = text(policy, "schedule");
    let schedule = Schedule::parse(when);
    if when.trim().is_empty() {
        wrong.push(format!("invalid schedule [{when}]: must not be empty"));
    } else if schedule.is_none() {
        let why = match interval(when) {
            Some(_) => "time unit must be at least 1 millisecond",
            None => "must be a valid cron expression or time unit",
        };
        wrong.push(format!("invalid schedule [{when}]: {why}"));
    }
    let distance = schedule.as_ref().and_then(|s| s.distance(now));
    let within = text(policy, "unhealthy_if_no_snapshot_within");
    if let (false, Some(distance)) = (within.is_empty(), distance) {
        if slmrun::millis(within) < distance {
            let distance = crate::ilmrun::human(distance as u64);
            wrong.push(format!(
                "invalid unhealthy_if_no_snapshot_within [{within}]: time is too short, expecting at least more than the \
                 interval between snapshots [{distance}] for schedule [{when}]"
            ));
        }
    }
    // the metadata
    match policy.get("config").and_then(|c| c.get("metadata")) {
        None => {}
        Some(J::Object(m)) if m.contains_key("policy") => wrong.push(
            "invalid configuration.metadata: field name [policy] is reserved and will be added automatically".into(),
        ),
        Some(m @ J::Object(_)) => {
            let most = METADATA.saturating_sub(id.len() + 12);
            let size = m.to_string().len();
            if size > most {
                wrong.push(format!(
                    "invalid configuration.metadata: must be smaller than [{most}] bytes, but is [{size}] bytes"
                ));
            }
        }
        Some(other) => wrong.push(format!(
            "invalid configuration.metadata [{}]: must be an object if present",
            java_text(other)
        )),
    }
    if text(policy, "repository").is_empty() {
        wrong.push("invalid repository name []: cannot be empty".into());
    }
    match schedule.filter(|_| wrong.is_empty()) {
        Some(schedule) => Ok(schedule),
        None => {
            let all = wrong.iter().enumerate();
            let all: String = all.map(|(i, w)| format!("{}: {w};", i + 1)).collect();
            Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: {all}"),
            ))
        }
    }
}

// ------------------------------------------------------------------ the API

fn put(srv: &Server, id: &str, raw: &[u8]) -> EsResult<J> {
    let now = crate::util::now_ms() as i64;
    let policy = parse(raw)?;
    let schedule = check(id, &policy, now)?;
    let least = slmrun::setting_ms(srv, slmrun::MINIMUM_INTERVAL);
    if schedule.distance(now).is_some_and(|d| d < least) {
        return Err(EsError::illegal(format!(
            "invalid schedule [{}]: schedule would be too frequent, executing more than every [{}]",
            text(&policy, "schedule"),
            crate::ilmrun::human(least as u64)
        )));
    }
    let repository = text(&policy, "repository");
    if !crate::snapshot::has_repo(srv, repository) {
        return Err(EsError::illegal(format!("no such repository [{repository}]")));
    }
    slmrun::ensure_owner(srv)?;
    if srv.meta_doc(POLICIES, id).is_none() {
        // (of a policy that had the name before)
        slmrun::forget(srv, id)?;
    }
    srv.meta_change(POLICIES, id, |old| {
        let version = old.and_then(|p| p["version"].as_u64()).unwrap_or(0) + 1;
        Ok(json!({"version": version, "modified_date": crate::util::now_ms() as u64, "policy": policy}))
    })?;
    Ok(json!({"acknowledged": true}))
}

fn delete(srv: &Server, id: &str) -> EsResult<J> {
    let state = srv.meta_doc(slmrun::STATE, id);
    if !srv.meta_delete(POLICIES, id)? {
        let why = format!("snapshot lifecycle policy not found: {id}");
        return Err(EsError::new(404, "resource_not_found_exception", why));
    }
    // (if it was changed since, a run has ended or another policy has the name: the loop looks after what is left)
    if let Some(state) = state {
        srv.meta_replace(slmrun::STATE, id, Some(&state), None)?;
    }
    Ok(json!({"acknowledged": true}))
}

fn get(srv: &Server, names: Option<&str>, human: bool) -> EsResult<J> {
    let all = srv.meta(POLICIES);
    let wanted: Option<Vec<&str>> = names.map(|n| n.split(',').collect());
    let now = crate::util::now_ms() as i64;
    let states = srv.meta(slmrun::STATE);
    let mut out = Map::new();
    for (id, stored) in &all {
        if wanted.as_ref().is_none_or(|w| w.contains(&id.as_str())) {
            let state = states.get(id).map_or(&J::Null, |s| &**s);
            out.insert(id.clone(), shown(srv, id, stored, state, human, now));
        }
    }
    if let (true, Some(wanted)) = (out.is_empty(), wanted) {
        let none = if all.is_empty() {
            ", no policies are configured"
        } else {
            ""
        };
        return Err(EsError::new(
            404,
            "resource_not_found_exception",
            format!(
                "snapshot lifecycle policy or policies [{}] not found{none}",
                wanted.join(", ")
            ),
        ));
    }
    Ok(J::Object(out))
}

/// A policy as `GET` shows it, with what it did.
fn shown(srv: &Server, id: &str, stored: &J, state: &J, human: bool, now: i64) -> J {
    let mut out = Map::new();
    let time = |o: &mut Map<String, J>, text: &str, key: &str, ms: i64| {
        if human && ms >= 0 {
            o.insert(text.into(), json!(date_string(ms)));
        }
        o.insert(key.into(), json!(ms));
    };
    out.insert("version".into(), stored["version"].clone());
    let modified = stored["modified_date"].as_i64().unwrap_or(0);
    time(&mut out, "modified_date", "modified_date_millis", modified);
    out.insert("policy".into(), stored["policy"].clone());
    for what in ["last_success", "last_failure"] {
        let of = &state[what];
        if of.is_null() {
            continue;
        }
        let mut o = Map::new();
        o.insert("snapshot_name".into(), of["snapshot_name"].clone());
        if let (Some(ms), "last_success") = (of["start_time"].as_i64(), what) {
            time(&mut o, "start_time_string", "start_time", ms);
        }
        time(&mut o, "time_string", "time", of["time"].as_i64().unwrap_or(0));
        if let J::String(why) = &of["details"] {
            o.insert("details".into(), json!(why));
        }
        out.insert(what.into(), J::Object(o));
    }
    let next = slmrun::next_time(stored, now).unwrap_or(-1);
    time(&mut out, "next_execution", "next_execution_millis", next);
    if let Some((uuid, run)) = slmrun::in_progress(srv, state) {
        let mut o = Map::new();
        o.insert("name".into(), run["name"].clone());
        o.insert("uuid".into(), json!(uuid));
        o.insert("state".into(), json!("STARTED"));
        let start = run["start"].as_i64().unwrap_or(0);
        time(&mut o, "start_time", "start_time_millis", start);
        out.insert("in_progress".into(), J::Object(o));
    }
    out.insert("stats".into(), slmrun::stats_of(id, state));
    J::Object(out)
}
