//! User profiles (`_security/profile`): what an application, Kibana for one, keeps of a user that signed in through it.
//! A profile is made or brought up to date when the application activates it with the name and the password of the user.
use crate::api::{body_json, Server};
use crate::auth;
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::rights::{self, strings, validation};
use serde_json::{json, Map, Value as J};
use sha2::{Digest, Sha256};

const SECTION: &str = "security_profiles";
/// The most bytes of labels and data of a profile: they are a part of the cluster state.
const MOST: usize = 1 << 20;

fn missing(uid: &str) -> EsError {
    EsError::new(
        404,
        "document_missing_exception",
        format!("[profile_{uid}]: document missing"),
    )
}

fn only(body: &J, what: &str, known: &[&str]) -> EsResult<()> {
    match body {
        J::Object(o) => match o.keys().find(|k| !known.contains(&k.as_str())) {
            Some(k) => Err(EsError::x_content(format!("[{what}] unknown field [{k}]"))),
            None => Ok(()),
        },
        J::Null => Ok(()),
        _ => Err(EsError::x_content(format!("[{what}] Expected START_OBJECT"))),
    }
}

/// `uid` for a name of a realm: always the same, so that a profile is found again.
fn uid_of(name: &str, realm: &str) -> String {
    use base64::Engine;
    let of = Sha256::digest(format!("{realm}\0{name}"));
    let id = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(of);
    format!("u_{id}_0")
}

/// The uid of a user that has a profile.
pub(crate) fn uid_of_user(srv: &Server, name: &str) -> Option<String> {
    let uid = uid_of(name, rights::realm(name));
    srv.with_meta(SECTION, |m| m.is_some_and(|m| m.contains_key(&uid)))
        .then_some(uid)
}

/// Those parts of the data the request asks for (`kibana.avatar`, `kibana.*`, `*`); nothing without a request.
fn data_of(p: &J, asked: Option<&str>) -> EsResult<J> {
    let list: Vec<String> = asked
        .into_iter()
        .flat_map(|a| a.split(','))
        .filter(|a| !a.is_empty())
        .map(String::from)
        .collect();
    if list.is_empty() {
        return Ok(json!({}));
    }
    let filter = crate::search::SourceFilter::of(list, Vec::new())?;
    Ok(crate::search::filter_source(&p["data"], &filter).unwrap_or_else(|| json!({})))
}

fn shown(uid: &str, p: &J, data: Option<&str>) -> EsResult<J> {
    Ok(json!({
        "uid": uid, "enabled": p["enabled"], "last_synchronized": p["last_synchronized"], "user": p["user"],
        "labels": p["labels"], "data": data_of(p, data)?, "_doc": {"_primary_term": 1, "_seq_no": p["seq"]},
    }))
}

fn next_seq(old: Option<&J>) -> u64 {
    old.and_then(|p| p["seq"].as_u64()).map_or(0, |s| s + 1)
}

pub(crate) fn activate(srv: &Server, req: &Request) -> EsResult<J> {
    let body = body_json(req)?;
    if body.is_null() {
        return Err(EsError::new(400, "parse_exception", "request body is required"));
    }
    let fields = [
        "grant_type",
        "username",
        "password",
        "access_token",
        "client_authentication",
    ];
    only(&body, "activate_profile_request", &fields)?;
    let text = |k: &str| body[k].as_str();
    match text("grant_type") {
        None => return Err(validation("[grant_type] is required")),
        Some("password") => {}
        Some("access_token") => return Err(crate::appprivs::turned_off("oauth2")),
        Some(other) => return Err(validation(&format!("grant_type [{other}] is not supported"))),
    }
    let need = |k: &str| text(k).ok_or_else(|| validation(&format!("[{k}] is required for grant_type [password]")));
    let (name, password) = (need("username")?, need("password")?);
    if auth::signed_in(name.as_bytes(), password.as_bytes(), srv).is_none() {
        let why =
            format!("unable to authenticate user [{name}] for action [cluster:admin/xpack/security/profile/activate]");
        return Err(auth::unauthenticated(&why));
    }
    let realm = rights::realm(name);
    let uid = uid_of(name, realm);
    let of = rights::user_of(srv, name);
    let mut user = json!({"username": name, "roles": of["roles"], "realm_name": realm});
    for k in ["email", "full_name"] {
        if of[k].is_string() {
            user[k] = of[k].clone();
        }
    }
    let mut out = J::Null;
    rights::changed(srv, SECTION, &uid, |old| {
        let kept = |k: &str| old.map_or_else(|| json!({}), |p| p[k].clone());
        let p = json!({
            "enabled": true, "last_synchronized": crate::util::now_ms() as u64, "user": user, "seq": next_seq(old),
            "labels": kept("labels"), "data": kept("data"),
        });
        out = shown(&uid, &p, None)?;
        Ok(Some(p))
    })?;
    Ok(out)
}

/// `errors` of the profiles that are not there.
fn errors<'a>(gone: impl Iterator<Item = &'a str>) -> Option<J> {
    let why = json!({"type": "resource_not_found_exception", "reason": "profile document not found"});
    let of: Map<String, J> = gone.map(|u| (u.to_string(), why.clone())).collect();
    (!of.is_empty()).then(|| json!({"count": of.len(), "details": of}))
}

pub(crate) fn get(srv: &Server, uids: &str, data: Option<&str>) -> EsResult<J> {
    let (mut found, mut gone) = (Vec::new(), Vec::new());
    let mut seen = std::collections::HashSet::new();
    for uid in uids.split(',').filter(|u| !u.is_empty() && seen.insert(*u)) {
        match srv.meta_doc(SECTION, uid) {
            Some(p) => found.push(shown(uid, &p, data)?),
            None => gone.push(uid),
        }
    }
    let mut out = json!({"profiles": found});
    if let Some(e) = errors(gone.into_iter()) {
        out["errors"] = e;
    }
    Ok(out)
}

pub(crate) fn enable(srv: &Server, uid: &str, enabled: bool) -> EsResult<J> {
    rights::changed(srv, SECTION, uid, |old| {
        let mut p = old.cloned().ok_or_else(|| missing(uid))?;
        p["enabled"] = enabled.into();
        p["seq"] = next_seq(old).into();
        Ok(Some(p))
    })?;
    Ok(json!({"acknowledged": true}))
}

fn merge(into: &mut J, new: &J) {
    match (into, new) {
        (J::Object(a), J::Object(b)) => {
            for (k, v) in b {
                merge(a.entry(k.clone()).or_insert(J::Null), v);
            }
        }
        (a, b) => *a = b.clone(),
    }
}

pub(crate) fn update(srv: &Server, req: &Request, uid: &str) -> EsResult<J> {
    let body = body_json(req)?;
    only(&body, "update_profile_data_request_payload", &["data", "labels"])?;
    let mut any = false;
    for k in ["labels", "data"] {
        let o = match body.get(k) {
            None | Some(J::Null) => continue,
            Some(J::Object(o)) => o,
            Some(_) => {
                return Err(EsError::x_content(format!(
                    "[update_profile_data_request_payload] {k} doesn't support values of this type"
                )))
            }
        };
        any |= !o.is_empty();
        for name in o.keys() {
            let why = match name {
                n if n.contains('.') => "must not contain dot",
                n if n.starts_with('_') => "must not start with underscore",
                _ => continue,
            };
            return Err(validation(&format!("application name {why}, but found [{name}]")));
        }
    }
    if !any {
        return Err(validation("update request is empty"));
    }
    let number = |k: &str| -> EsResult<Option<u64>> {
        let wrong = |v: &str| EsError::illegal(format!("Failed to parse long parameter [{k}] with value [{v}]"));
        req.param(k).map(|v| v.parse().map_err(|_| wrong(v))).transpose()
    };
    let (seq, term) = (number("if_seq_no")?, number("if_primary_term")?);
    rights::changed(srv, SECTION, uid, |old| {
        let mut p = old.cloned().ok_or_else(|| missing(uid))?;
        let is = p["seq"].as_u64().unwrap_or(0);
        if seq.is_some_and(|s| s != is) || term.is_some_and(|t| t != 1) {
            let why = format!(
                "[profile_{uid}]: version conflict, required seqNo [{}], primary term [{}]. current document has seqNo [{is}] and primary term [1]",
                seq.unwrap_or(is), term.unwrap_or(1)
            );
            return Err(EsError::new(409, "version_conflict_engine_exception", why));
        }
        for k in ["labels", "data"] {
            if let Some(new) = body.get(k).filter(|n| n.is_object()) {
                merge(&mut p[k], new);
            }
        }
        let len = crate::util_fmt::to_vec(&json!([p["labels"], p["data"]])).len();
        if len > MOST {
            return Err(EsError::illegal(format!(
                "the labels and the data of a profile take [{len}] bytes, the limit is [{MOST}]"
            )));
        }
        p["seq"] = next_seq(old).into();
        Ok(Some(p))
    })?;
    Ok(json!({"acknowledged": true}))
}

fn words(text: &str) -> Vec<String> {
    let split = text.split(|c: char| !c.is_alphanumeric());
    split.filter(|w| !w.is_empty()).map(str::to_lowercase).collect()
}

/// `_security/profile/_suggest`: enabled profiles with a word of the name, the last one being only begun.
pub(crate) fn suggest(srv: &Server, req: &Request) -> EsResult<J> {
    let t0 = std::time::Instant::now();
    let body = body_json(req)?;
    only(
        &body,
        "suggest_profile_request_payload",
        &["name", "size", "data", "hint"],
    )?;
    only(&body["hint"], "hint", &["uids", "labels"])?;
    let size = match body.get("size") {
        None | Some(J::Null) => 10,
        Some(v) => v
            .as_i64()
            .ok_or_else(|| EsError::x_content("[suggest_profile_request_payload] failed to parse field [size]"))?,
    };
    if size < 0 {
        return Err(validation(&format!(
            "[size] parameter cannot be negative but was [{size}]"
        )));
    }
    let asked = words(body["name"].as_str().unwrap_or(""));
    let given = body["name"].as_str().is_some_and(|n| !n.trim().is_empty());
    let data = body["data"].as_str().or(req.param("data"));
    let hinted: std::collections::HashSet<&str> = strings(&body["hint"]["uids"]).collect();
    let labels = body["hint"]["labels"].as_object();
    let mut found = Vec::new();
    for (uid, p) in srv.meta(SECTION).iter() {
        crate::util::paced(1 + asked.len() / 4);
        let user = &p["user"];
        let has: Vec<String> = ["username", "full_name", "email"]
            .iter()
            .filter_map(|k| user[*k].as_str())
            .flat_map(words)
            .collect();
        // (how many of the words are there)
        let score = asked
            .iter()
            .enumerate()
            .filter(|(i, w)| match i + 1 == asked.len() {
                true => has.iter().any(|h| h.starts_with(w.as_str())),
                false => has.contains(w),
            })
            .count();
        if p["enabled"] != J::Bool(true) || given && score == 0 {
            continue;
        }
        let near = hinted.contains(uid.as_str())
            || labels.is_some_and(|l| {
                let all = |(k, v): (&String, &J)| {
                    let is = k.split('.').fold(&p["labels"], |at, k| &at[k]);
                    strings(v).any(|v| strings(is).any(|i| i == v))
                };
                !l.is_empty() && l.iter().any(all)
            });
        let at = p["last_synchronized"].as_u64().unwrap_or(0);
        found.push((
            (!near, std::cmp::Reverse(score), std::cmp::Reverse(at)),
            uid.clone(),
            p.clone(),
        ));
    }
    found.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    let total = found.len();
    let profiles = found
        .iter()
        .take(size as usize)
        .map(|(_, uid, p)| Ok(json!({"uid": uid, "user": p["user"], "labels": p["labels"], "data": data_of(p, data)?})))
        .collect::<EsResult<Vec<J>>>()?;
    Ok(json!({
        "took": t0.elapsed().as_millis() as u64, "total": {"value": total, "relation": "eq"}, "profiles": profiles,
    }))
}

/// `_security/profile/_has_privileges`: which of the users have all that is asked.
pub(crate) fn has_privileges(srv: &Server, req: &Request) -> EsResult<J> {
    let body = body_json(req)?;
    only(&body, "profile_has_privileges_request", &["uids", "privileges"])?;
    for k in ["uids", "privileges"] {
        if body.get(k).is_none_or(J::is_null) {
            return Err(EsError::illegal(format!("Required [{k}]")));
        }
    }
    let mut seen = std::collections::HashSet::new();
    let uids: Vec<&str> = strings(&body["uids"]).filter(|u| seen.insert(*u)).collect();
    if uids.is_empty() {
        return Err(validation("profile uids list must not be empty"));
    }
    let (mut has, mut gone) = (Vec::new(), Vec::new());
    for uid in uids {
        crate::memgov::check_search("<has_privileges>")?;
        let Some(p) = srv.meta_doc(SECTION, uid) else {
            gone.push(uid);
            continue;
        };
        let name = p["user"]["username"].as_str().unwrap_or("");
        let roles = rights::roles_of_name(srv, name);
        if rights::answer_privileges(srv, name, &roles, &body["privileges"])?["has_all_requested"] == J::Bool(true) {
            has.push(uid);
        }
    }
    let mut out = json!({"has_privilege_uids": has});
    if let Some(e) = errors(gone.into_iter()) {
        out["errors"] = e;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asked(path: &str, body: J) -> Request {
        crate::oracle::request("POST", path, &body.to_string())
    }

    #[test]
    fn a_profile_keeps_its_data_over_sign_ins() {
        let s = crate::oracle::server();
        let user = json!({"password": "secret1", "roles": ["r"], "full_name": "Ann A"});
        rights::put_user(&s, "ann", &user).unwrap();
        let sign = |password: &str| {
            let body = json!({"grant_type": "password", "username": "ann", "password": password});
            activate(&s, &asked("/_security/profile/_activate", body))
        };
        assert_eq!(sign("wrong-one").unwrap_err().status, 401);
        let first = sign("secret1").unwrap();
        let uid = first["uid"].as_str().unwrap();
        let put = |body: J| update(&s, &asked("/_security/profile/x/_data", body), uid);
        put(json!({"data": {"kibana": {"avatar": {"color": "red"}, "x": [1, 2]}}})).unwrap();
        put(json!({"data": {"kibana": {"avatar": {"initials": "A"}}}, "labels": {"d": "n"}})).unwrap();
        enable(&s, uid, false).unwrap();
        let named = |name: &str| suggest(&s, &asked("/_security/profile/_suggest", json!({ "name": name }))).unwrap();
        assert_eq!(named("ann")["total"]["value"], 0);
        assert_eq!(sign("secret1").unwrap()["uid"], uid);
        assert_eq!(
            (&named("an")["total"]["value"], &named("bo")["total"]["value"]),
            (&json!(1), &json!(0))
        );
        let of = |data: Option<&str>| get(&s, uid, data).unwrap()["profiles"][0].clone();
        assert_eq!(of(None)["data"], json!({}));
        assert_eq!(
            of(Some("kibana.avatar"))["data"],
            json!({"kibana": {"avatar": {"color": "red", "initials": "A"}}})
        );
        assert_eq!(
            (&of(None)["enabled"], &of(None)["labels"]),
            (&json!(true), &json!({"d": "n"}))
        );
        assert_eq!(get(&s, "u_nope_0", None).unwrap()["errors"]["count"], 1);
        assert_eq!(
            update(&s, &asked("/x", json!({"data": {"a": 1}})), "u_nope_0")
                .unwrap_err()
                .status,
            404
        );
        let long = "x".repeat(MOST);
        assert_eq!(put(json!({"data": {"kibana": {"x": long}}})).unwrap_err().status, 400);
    }
}
