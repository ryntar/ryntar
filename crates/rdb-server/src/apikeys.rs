//! API keys (`_security/api_key`, `_security/_query/api_key`): credentials a user makes for a program, with the rights of
//! the user or less.
//!
//! A key is a record of the cluster state with the hash of its secret, the rights it was given (`role_descriptors`) and
//! those its owner had when it was made or changed last (`limited_by`). A request that comes with it may do what both
//! allow. As in Elasticsearch it works on when the owner is disabled or gone, until it expires or is invalidated.
use crate::api::{body_json, Server};
use crate::auth::{self, Caller, Credential};
use crate::docapi::token_name;
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::rights::{self, changed, strings, validation};
use rdb_common::sync::{Mutex, OnceLock};
use serde_json::{json, Map, Value as J};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;

const SECTION: &str = "security_api_keys";
/// The realm of the keys, and of who makes a key by a key.
const REALM: &str = "_es_api_key";
/// How long a key that is of no use any more can still be looked up: `xpack.security.authc.api_key.delete.retention_period`.
const KEPT_MS: i64 = 7 * 86_400_000;
/// The most bytes of one key and of all: they are a part of the cluster state.
const MOST: usize = 1 << 20;
const MOST_OF_ALL: usize = 64 << 20;
/// The callers that are kept made.
const MADE: usize = 10_000;

const NEVER: &str = "the record of the key is damaged";

fn now() -> i64 {
    crate::util::now_ms() as i64
}

/// Whether a path is one of this module, which decides itself what the caller may do.
pub(crate) fn is_path(parts: &[&str]) -> bool {
    matches!(
        parts,
        ["_security", "api_key"]
            | ["_security", "api_key", _]
            | ["_security", "api_key", _, "_clear_cache"]
            | ["_security", "_query", "api_key"]
    )
}

// ---- signing in

pub(crate) fn hash(salt: &str, secret: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(salt.as_bytes());
    h.update(b"\0");
    h.update(secret);
    crate::s3::hex(&h.finalize())
}

/// `n` bytes nobody can guess.
pub(crate) fn random(n: usize) -> EsResult<Vec<u8>> {
    let mut b = vec![0; n];
    let source = rustls::crypto::ring::default_provider().secure_random;
    let failed = |_| EsError::new(500, "exception", "the system gives no random bytes");
    source.fill(&mut b).map_err(failed)?;
    Ok(b)
}

pub(crate) fn text(b: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
}

/// The record of a key with this secret; the error: why the key is not taken.
fn authenticated(srv: &Server, id: &str, secret: &[u8]) -> Result<Arc<J>, String> {
    let key = srv
        .meta_doc(SECTION, id)
        .ok_or_else(|| format!("unable to find apikey with id {id}"))?;
    if key["invalidated"] != J::Bool(false) {
        return Err(format!("api key [{id}] has been invalidated"));
    }
    let salt = key["salt"].as_str().ok_or(NEVER)?;
    let want = key["hash"].as_str().ok_or(NEVER)?;
    // (the secret is as long as the hash: nothing is won by deriving it slowly, as from a password)
    if !auth::ct_eq(hash(salt, secret).as_bytes(), want.as_bytes()) {
        return Err(format!("invalid credentials for API key [{id}]"));
    }
    match expired(&key, now()) {
        true => Err("api key is expired".into()),
        false => Ok(key),
    }
}

fn expired(key: &J, at: i64) -> bool {
    key["expiration"].as_i64().is_some_and(|e| e <= at)
}

/// Who asks with the key `id`.
pub(crate) fn sign_in(srv: &Server, id: &str, secret: &[u8]) -> Result<Arc<Caller>, String> {
    let key = authenticated(srv, id, secret)?;
    // (what was made of the record is kept: it does not change but with its stamp)
    type Made = HashMap<String, (J, Arc<Caller>)>;
    static KNOWN: OnceLock<Mutex<Made>> = OnceLock::new();
    let known = KNOWN.get_or_init(Default::default);
    let lock = || known.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, c)) = lock().get(id).filter(|(stamp, _)| *stamp == key["stamp"]) {
        return Ok(c.clone());
    }
    let caller = Arc::new(caller_of(id, &key));
    let mut known = lock();
    if known.len() >= MADE {
        known.clear();
    }
    known.insert(id.to_string(), (key["stamp"].clone(), caller.clone()));
    Ok(caller)
}

fn caller_of(id: &str, key: &J) -> Caller {
    let of = |k: &str| key[k].as_str().unwrap_or_default();
    let roles = |k: &str| key[k].as_object().into_iter().flat_map(|m| m.values());
    let name = of("username");
    let owner = match key["file_roles"].as_str() {
        Some(t) => Credential::of_roles(name, t),
        None => rights::rights_of(name, roles("limited_by")),
    };
    match roles("role_descriptors").next() {
        None => Caller::with_key(id, of("name"), owner, None),
        Some(_) => Caller::with_key(
            id,
            of("name"),
            rights::rights_of(name, roles("role_descriptors")),
            Some(owner),
        ),
    }
}

/// Who asks, to be kept with something that goes on in their name: [`kept_caller`]. Of a user the rights as they are now;
/// of a key which one it is.
pub(crate) fn keep_caller(srv: &Server) -> J {
    let Some(c) = crate::scope::caller() else {
        return J::Null;
    };
    if let Some(k) = &c.key {
        return json!({"key": k.id, "name": k.name});
    }
    let mut out = json!({});
    put_owner(srv, &mut out, &c.name, c.service.is_some());
    let mut kept =
        json!({"username": out["username"], "limited_by": out["limited_by"], "file_roles": out["file_roles"]});
    if c.service.is_some() {
        kept["service"] = true.into();
    }
    kept
}

/// The caller that was kept; `None`: there was no authentication. A key that is not valid any more is an error.
pub(crate) fn kept_caller(srv: &Server, kept: &J) -> EsResult<Option<Arc<Caller>>> {
    if let Some(id) = kept["key"].as_str() {
        let no = |why: String| EsError::new(401, "security_exception", why);
        let key = srv.meta_doc(SECTION, id);
        let key = key.ok_or_else(|| no(format!("unable to find apikey with id {id}")))?;
        if key["invalidated"] != J::Bool(false) {
            return Err(no(format!("api key [{id}] has been invalidated")));
        }
        if expired(&key, now()) {
            return Err(no("api key is expired".into()));
        }
        return Ok(Some(Arc::new(caller_of(id, &key))));
    }
    let Some(name) = kept["username"].as_str() else {
        return Ok(None);
    };
    if kept["service"] == true {
        let gone = || {
            EsError::new(
                401,
                "security_exception",
                format!("service account [{name}] does not exist"),
            )
        };
        return crate::service::account(name).map(Some).ok_or_else(gone);
    }
    let rights = match kept["file_roles"].as_str() {
        Some(t) => Credential::of_roles(name, t),
        None => rights::rights_of(
            name,
            kept["limited_by"].as_object().into_iter().flat_map(|m| m.values()),
        ),
    };
    Ok(Some(Arc::new(Caller::user(rights))))
}

/// What was kept, as `authorization` shows it.
pub(crate) fn kept_shown(kept: &J) -> Option<J> {
    if kept["key"].is_string() {
        return Some(json!({"api_key": {"id": kept["key"], "name": kept["name"]}}));
    }
    if kept["service"] == true {
        return Some(json!({"service_account": kept["username"]}));
    }
    let roles = kept["limited_by"].as_object()?;
    Some(json!({"roles": roles.keys().collect::<Vec<_>>()}))
}

/// The roles a key has its rights from: it may do what each of the lists allows.
pub(crate) fn roles(srv: &Server, id: &str) -> Vec<Vec<J>> {
    let Some(key) = srv.meta_doc(SECTION, id) else {
        return vec![Vec::new()];
    };
    let of = |k: &str| -> Vec<J> {
        key[k]
            .as_object()
            .into_iter()
            .flat_map(|m| m.values().cloned())
            .collect()
    };
    let own = of("role_descriptors");
    match own.is_empty() {
        true => vec![of("limited_by")],
        false => vec![own, of("limited_by")],
    }
}

/// The user a key belongs to, as it was when the key was made: `full_name`, `email`, `metadata`.
pub(crate) fn creator(srv: &Server, id: &str) -> J {
    let mut of = srv.meta_doc(SECTION, id).map_or(J::Null, |k| k["creator"].clone());
    of.as_object_mut().and_then(|o| o.shift_remove("service"));
    of
}

// ---- who may do what

/// Which keys a caller may see or change.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum May {
    None,
    Own,
    All,
}

/// What the cluster privileges of the caller allow for an action `cluster:admin/xpack/security/api_key/..`.
fn may(srv: &Server, action: &str) -> May {
    let action = format!("cluster:admin/xpack/security/api_key/{action}");
    // (the privilege names its actions one by one: no pattern of them)
    let reads = action.ends_with("/get") || action.ends_with("/query");
    let all =
        |roles: &Vec<J>| rights::cluster_gives(roles, &action) || reads && rights::has_cluster(roles, "read_security");
    let of = |roles: &Vec<J>| match all(roles) {
        true => May::All,
        false if rights::has_cluster(roles, "manage_own_api_key") => May::Own,
        false => May::None,
    };
    let sides = rights::sides_of_caller(srv);
    sides.iter().map(of).min().unwrap_or(May::None)
}

/// The caller may do the action to every key, or `own`: to the keys it is about. `Err`: refused.
fn allowed(srv: &Server, action: &str, own: bool) -> EsResult<May> {
    let may = may(srv, action);
    if may == May::All || own && may == May::Own {
        return Ok(may);
    }
    let by = match action {
        "get" | "query" => "read_security,manage_api_key,manage_security,all",
        "grant" => "grant_api_key,manage_api_key,manage_security,all",
        "clone" => "clone_api_key,manage_api_key,manage_security,all",
        _ => "manage_api_key,manage_security,all",
    };
    let by = if own {
        format!("manage_own_api_key,{by}")
    } else {
        by.to_string()
    };
    Err(refused(&format!("cluster:admin/xpack/security/api_key/{action}"), &by))
}

fn refused(action: &str, by: &str) -> EsError {
    match crate::scope::current() {
        Some(c) => crate::scope::denied(&c, (action, by), &[]),
        None => EsError::new(403, "security_exception", format!("action [{action}] is unauthorized")),
    }
}

/// Who asks, as the owner of keys.
struct Me {
    name: String,
    realm: String,
    /// the key it asks with
    key: Option<String>,
    /// it is a service account, or a key of one
    service: bool,
}

fn me(srv: &Server) -> Me {
    let Some(c) = crate::scope::current() else {
        return Me {
            name: "_anonymous".into(),
            realm: rights::realm("_anonymous").into(),
            key: None,
            service: false,
        };
    };
    let key = c.key.as_ref().map(|k| k.id.clone());
    let of_key = key.as_ref().and_then(|k| srv.meta_doc(SECTION, k));
    let realm = of_key.as_ref().and_then(|k| k["realm"].as_str().map(String::from));
    // (a key of a key has the realm of keys: its own record tells whose it is)
    let of_service = |k: &Arc<J>| k["realm"] == crate::service::REALM || k["creator"]["service"] == true;
    let service = c.service.is_some() || of_key.as_ref().is_some_and(of_service);
    let own = match service {
        true => crate::service::REALM,
        false => rights::realm(&c.name),
    };
    Me {
        service,
        realm: realm.unwrap_or_else(|| own.into()),
        name: c.name.clone(),
        key,
    }
}

impl Me {
    fn owns(&self, key: &J) -> bool {
        key["username"] == *self.name && key["realm"] == *self.realm
    }
}

// ---- what a request says

/// Checks the fields of a body: those there may be, and of which type (`s`tring, `o`bject, `a`rray, `b`oolean).
fn fields(body: &J, what: &str, known: &[(&str, char)]) -> EsResult<()> {
    let o = match body {
        J::Object(o) => o,
        J::Null => return Err(EsError::new(400, "parse_exception", "request body is required")),
        v => {
            let found = token_name(v);
            return Err(EsError::x_content(format!(
                "[{what}] Expected START_OBJECT but was: {found}"
            )));
        }
    };
    for (k, v) in o {
        let Some((_, kind)) = known.iter().find(|(n, _)| n == k) else {
            return Err(EsError::x_content(format!("[{what}] unknown field [{k}]")));
        };
        if *kind == 'o' && v.is_array() && k == "role_descriptors" {
            let e = EsError::illegal(format!(
                "[{k}] doesn't support arrays. Use a single object with multiple fields."
            ));
            let why = format!("[{what}] failed to parse field [{k}]");
            return Err(because(400, "x_content_parse_exception", why, e, false));
        }
        let fits = match kind {
            's' => v.is_string(),
            'o' => v.is_object(),
            'b' => v.is_boolean(),
            // (one text stands for a list of one)
            _ => v.is_string() || v.as_array().is_some_and(|a| a.iter().all(J::is_string)),
        };
        if !fits {
            return Err(EsError::x_content(format!(
                "[{what}] {k} doesn't support values of type: {}",
                token_name(v)
            )));
        }
    }
    Ok(())
}

/// `e` as the reason why something larger failed; `root`: it is told as the root of it.
pub(crate) fn because(status: u16, typ: &'static str, why: String, e: EsError, root: bool) -> EsError {
    let mut out = EsError::because(status, typ, why, e);
    match root {
        true => out.wrap = true,
        false => out.inner = None,
    }
    out
}

/// What a key is made or changed with.
struct Asked {
    name: Option<String>,
    metadata: Option<J>,
    roles: Option<Map<String, J>>,
    /// milliseconds from now
    expires_in: Option<i64>,
}

/// A time as Elasticsearch reads it, in milliseconds. It may be over already.
fn millis(text: &str) -> EsResult<i64> {
    let (front, back) = match text.trim().strip_prefix('-') {
        Some(t) => (-1, t),
        None => (1, text),
    };
    let ms = crate::util::parse_duration(&back.to_lowercase()).and_then(|d| i64::try_from(d.as_millis()).ok());
    ms.map(|m| m * front).ok_or_else(|| {
        EsError::illegal(format!(
            "failed to parse setting [expiration] with value [{text}] as a time value: unit is missing or unrecognized"
        ))
    })
}

impl Asked {
    fn of(body: &J, what: &str) -> EsResult<Asked> {
        let text = |k: &str| body.get(k).and_then(J::as_str);
        let expires_in = text("expiration").map(millis).transpose().map_err(|e| {
            let why = format!("Failed to build [{what}] after last required field arrived");
            because(400, "x_content_parse_exception", why, e, false)
        })?;
        let mut wrong = Vec::new();
        let metadata = body.get("metadata").cloned();
        if let Some(name) = text("name").filter(|n| !n.is_empty()) {
            if name.chars().count() > 256 {
                wrong.push("api key name may not be more than 256 characters long".to_string());
            }
            if name.trim() != name {
                wrong.push("api key name may not begin or end with whitespace".to_string());
            }
            if name.starts_with('_') {
                wrong.push("api key name may not begin with an underscore".to_string());
            }
        } else if body.get("name").is_some() {
            wrong.push("api key name is required".to_string());
        }
        if metadata
            .as_ref()
            .and_then(J::as_object)
            .is_some_and(|m| m.keys().any(|k| k.starts_with('_')))
        {
            wrong.push("API key metadata keys may not start with [_]".to_string());
        }
        // (they are searched as a flattened field: what that would not take breaks the search for all keys)
        if let Some(why) = metadata.as_ref().and_then(|m| unsearchable(m, 0, 0)) {
            wrong.push(why);
        }
        let mut roles = None;
        if let Some(given) = body.get("role_descriptors").and_then(J::as_object) {
            let mut out = Map::new();
            for (name, role) in given {
                match descriptor(name, role, &mut wrong) {
                    Ok(r) => {
                        out.insert(name.clone(), r);
                    }
                    Err(e) if e.reason.starts_with("not supported") => return Err(e),
                    Err(e) => {
                        let e = because(
                            400,
                            "x_content_parse_exception",
                            format!("[role_descriptors] failed to parse field [{name}]"),
                            e,
                            true,
                        );
                        let why = format!("[{what}] failed to parse field [role_descriptors]");
                        return Err(because(400, "x_content_parse_exception", why, e, true));
                    }
                }
            }
            roles = Some(out);
        }
        if !wrong.is_empty() {
            return Err(together(&wrong));
        }
        Ok(Asked {
            name: text("name").map(String::from),
            metadata,
            roles,
            expires_in,
        })
    }
}

/// Several mistakes in one error.
pub(crate) fn together(wrong: &[String]) -> EsError {
    let list: String = wrong
        .iter()
        .enumerate()
        .map(|(i, w)| format!("{}: {w};", i + 1))
        .collect();
    EsError::new(
        400,
        "action_request_validation_exception",
        format!("Validation Failed: {list}"),
    )
}

fn descriptor(name: &str, role: &J, bad: &mut Vec<String>) -> EsResult<J> {
    let empty = |k: &str| {
        role.get(k)
            .is_none_or(|v| v.is_null() || v.as_array().is_some_and(Vec::is_empty))
    };
    if let Some(k) = ["restriction", "remote_indices", "remote_cluster", "global"]
        .into_iter()
        .find(|k| !empty(k))
    {
        // (they would make the key weaker or stronger than it is here: it must not be taken without them)
        return Err(EsError::unsupported(format!("[{k}] of a role")));
    }
    let mut role = role.clone();
    if let Some(o) = role.as_object_mut() {
        o.retain(|k, _| {
            !matches!(
                k.as_str(),
                "restriction" | "remote_indices" | "remote_cluster" | "global"
            )
        });
    }
    rights::role_read(name, &role, bad)
}

/// Whether a role gives anything at all.
fn gives_nothing(role: &J) -> bool {
    ["cluster", "indices", "applications", "run_as"]
        .iter()
        .all(|k| role[*k].as_array().is_none_or(Vec::is_empty))
}

// ---- making and changing keys

/// Whose a key is, and the rights it can give at most. `service`: the service account of that name, no user.
fn put_owner(srv: &Server, key: &mut J, name: &str, service: bool) {
    key["username"] = name.into();
    if service {
        key["realm"] = crate::service::REALM.into();
        key["realm_type"] = crate::service::REALM.into();
        let role = crate::service::role(name).map(|r| (name.to_string(), r.clone()));
        key["limited_by"] = J::Object(role.into_iter().collect());
        key["file_roles"] = J::Null;
        let of = crate::service::user(name);
        key["creator"] =
            json!({"full_name": of["full_name"], "email": J::Null, "metadata": of["metadata"], "service": true});
        return;
    }
    key["realm"] = rights::realm(name).into();
    key["realm_type"] = rights::realm_type(name).into();
    key["limited_by"] = J::Object(rights::named_roles(srv, name));
    // (the roles of the auth file are not written in privileges: those there are would give a little less)
    key["file_roles"] = auth::of_file(name).map_or(J::Null, |c| c.roles_text().into());
    let of = rights::user_of(srv, name);
    key["creator"] = json!({"full_name": of["full_name"], "email": of["email"], "metadata": of["metadata"]});
}

/// Stores a new key; `owner`: the fields that say whose it is.
fn store(srv: &Server, asked: Asked, owner: J) -> EsResult<J> {
    let (id, salt) = (text(&random(15)?), text(&random(16)?));
    let secret = text(&random(16)?);
    let made = now();
    let name = asked.name.unwrap_or_default();
    let mut key = owner;
    key["name"] = name.as_str().into();
    key["type"] = "rest".into();
    key["creation"] = made.into();
    key["invalidated"] = false.into();
    key["metadata"] = asked.metadata.unwrap_or_else(|| json!({}));
    key["role_descriptors"] = J::Object(asked.roles.unwrap_or_default());
    key["hash"] = hash(&salt, secret.as_bytes()).into();
    key["salt"] = salt.into();
    key["stamp"] = crate::util::uuid().into();
    let mut out = json!({"id": id, "name": name});
    if let Some(ms) = asked.expires_in {
        key["expiration"] = made.saturating_add(ms).into();
        out["expiration"] = key["expiration"].clone();
    }
    let size = sized(&mut key)?;
    let old = srv.with_meta(SECTION, |m| {
        let keys = m.into_iter().flat_map(|m| m.iter());
        let old = keys.filter(|(_, k)| is_old(k, made)).take(20);
        old.map(|(id, k)| (id.to_string(), k.clone())).collect::<Vec<_>>()
    });
    for (id, k) in old {
        srv.meta_replace(SECTION, &id, Some(&k), None)?;
    }
    // (those that nobody can use any more make room, the oldest first)
    let of_user = |k: &J| k["username"] == key["username"] && k["realm"] == key["realm"];
    let mine = || {
        srv.with_meta(SECTION, |m| {
            let keys = m.into_iter().flat_map(|m| m.iter()).map(|(_, k)| k);
            let keys = keys.filter(|k| of_user(k));
            keys.map(|k| k["size"].as_u64().unwrap_or(0) as usize).sum::<usize>()
        })
    };
    let share = most_of_all() / 4 * 3;
    loop {
        let full = has_room(srv, size).is_err();
        if !full && mine() + size <= share {
            break;
        }
        let last = |k: &J| {
            let over = |f: &str| k[f].as_i64().filter(|t| *t <= made);
            over("invalidation").or_else(|| over("expiration"))
        };
        let gone = srv.with_meta(SECTION, |m| {
            let keys = m.into_iter().flat_map(|m| m.iter());
            // (those of others are not in the way of the share)
            let keys = keys.filter(|(_, k)| full || of_user(k));
            let gone = keys.filter_map(|(id, k)| Some((last(k)?, id, k)));
            gone.min_by_key(|(t, id, _)| (*t, id.to_string()))
                .map(|(_, id, k)| (id.to_string(), k.clone()))
        });
        let Some((id, k)) = gone else { break };
        srv.meta_replace(SECTION, &id, Some(&k), None)?;
    }
    has_room(srv, size)?;
    let mine = mine();
    if mine + size > share {
        return Err(EsError::illegal(format!(
            "the API keys of this user take [{mine}] bytes, the limit is [{share}]: invalidate those that are not used"
        )));
    }
    srv.meta_put(SECTION, &id, key)?;
    out["encoded"] = auth::base64_encode(format!("{id}:{secret}").as_bytes()).into();
    out["api_key"] = secret.into();
    Ok(out)
}

/// Writes into the record how many bytes it takes.
fn sized(key: &mut J) -> EsResult<usize> {
    let text = crate::util_fmt::to_vec(key).len();
    // (many small values take many times their text)
    let tree = crate::util::json_heap(key);
    let size = text.max(tree);
    if text > MOST || tree > 8 * MOST {
        return Err(EsError::illegal(format!(
            "the API key takes [{size}] bytes, the limit is [{MOST}]"
        )));
    }
    key["size"] = size.into();
    Ok(size)
}

/// What all keys may take together.
fn most_of_all() -> usize {
    match crate::memgov::GOV.ceiling() {
        0 => MOST_OF_ALL,
        c => MOST_OF_ALL.min(c / 10),
    }
}

/// Whether the keys may take `more` bytes than they do.
fn has_room(srv: &Server, more: usize) -> EsResult<()> {
    let most = most_of_all();
    let all: usize = srv.with_meta(SECTION, |m| {
        let keys = m.into_iter().flat_map(|m| m.iter());
        keys.map(|(_, k)| k["size"].as_u64().unwrap_or(0) as usize).sum()
    });
    if all + more > most {
        return Err(EsError::illegal(format!(
            "the API keys take [{all}] bytes, the limit is [{most}]: invalidate those that are not used"
        )));
    }
    Ok(())
}

/// Whether nobody has to know the key any more.
fn is_old(key: &J, now: i64) -> bool {
    let over = |k: &str| key[k].as_i64().is_some_and(|t| t.saturating_add(KEPT_MS) < now);
    over("invalidation") || over("expiration")
}

const KEY: &[(&str, char)] = &[
    ("name", 's'),
    ("expiration", 's'),
    ("role_descriptors", 'o'),
    ("metadata", 'o'),
];

fn create(srv: &Server, req: &Request) -> EsResult<J> {
    allowed(srv, "create", true)?;
    let body = body_json(req)?;
    fields(&body, "api_key_request", KEY)?;
    if body.get("name").is_none() {
        return Err(EsError::illegal("Required [name]"));
    }
    let asked = Asked::of(&body, "api_key_request")?;
    let me = me(srv);
    let mut owner = json!({});
    if me.key.is_none() {
        put_owner(srv, &mut owner, &me.name, me.service);
    } else {
        // (a key made by a key could outlive it: it may do nothing)
        if !asked
            .roles
            .as_ref()
            .is_some_and(|r| !r.is_empty() && r.values().all(gives_nothing))
        {
            return Err(EsError::illegal(
                "creating derived api keys requires an explicit role descriptor that is empty (has no privileges)",
            ));
        }
        put_owner(srv, &mut owner, &me.name, me.service);
        owner["realm"] = REALM.into();
        owner["realm_type"] = REALM.into();
        owner["limited_by"] = json!({});
        owner["file_roles"] = J::Null;
    }
    store(srv, asked, owner)
}

/// `_security/api_key/grant`: a key for the user whose password the request has.
fn grant(srv: &Server, req: &Request) -> EsResult<J> {
    allowed(srv, "grant", false)?;
    let body = body_json(req)?;
    let known = [
        ("grant_type", 's'),
        ("username", 's'),
        ("password", 's'),
        ("access_token", 's'),
        ("run_as", 's'),
        ("api_key", 'o'),
        ("client_authentication", 'o'),
    ];
    fields(&body, "grant_api_key_request", &known)?;
    let none = json!({});
    let key = body.get("api_key").unwrap_or(&none);
    let inside = |e| {
        let why = "[grant_api_key_request] failed to parse field [api_key]".to_string();
        because(400, "x_content_parse_exception", why, e, true)
    };
    fields(key, "api_key_request", KEY).map_err(inside)?;
    if body.get("api_key").is_some() && key.get("name").is_none() {
        let why = "[grant_api_key_request] failed to parse field [api_key]".to_string();
        let e = EsError::illegal("Required [name]");
        return Err(because(400, "x_content_parse_exception", why, e, false));
    }
    let asked = Asked::of(key, "api_key_request")?;
    let text = |k: &str| body.get(k).and_then(J::as_str);
    let mut wrong = Vec::new();
    if asked.name.is_none() {
        wrong.push("api key name is required".to_string());
    }
    let need = match text("grant_type") {
        None => {
            wrong.push("[grant_type] is required".to_string());
            &[][..]
        }
        Some("password") => &["username", "password"][..],
        Some("access_token") => &["access_token"][..],
        Some(other) => {
            wrong.push(format!("grant_type [{other}] is not supported"));
            &[][..]
        }
    };
    for k in need.iter().filter(|k| text(k).is_none()) {
        let of = text("grant_type").unwrap_or_default();
        wrong.push(format!("[{k}] is required for grant_type [{of}]"));
    }
    if !wrong.is_empty() {
        return Err(together(&wrong));
    }
    let failed = |e| {
        let why = "Failed to authenticate api key grant".to_string();
        because(403, "security_exception", why, e, true)
    };
    const ACTION: &str = "cluster:admin/xpack/security/api_key/grant";
    if text("grant_type") == Some("access_token") {
        let why = format!("unable to authenticate user [_bearer_token] for action [{ACTION}]");
        return Err(failed(auth::refused_credentials(
            &why,
            Some("oauth2 token: invalid token"),
        )));
    }
    let (name, password) = (
        text("username").unwrap_or_default(),
        text("password").unwrap_or_default(),
    );
    if auth::signed_in(name.as_bytes(), password.as_bytes(), srv).is_none() {
        let why = format!("unable to authenticate user [{name}] for action [{ACTION}]");
        return Err(failed(auth::unauthenticated(&why)));
    }
    if text("run_as").is_some() {
        return Err(EsError::unsupported("[run_as] of a grant"));
    }
    let mut owner = json!({});
    put_owner(srv, &mut owner, name, false);
    store(srv, asked, owner)
}

/// `_security/api_key/clone`: another key with the rights of the one whose secret the request has.
fn clone(srv: &Server, req: &Request) -> EsResult<J> {
    allowed(srv, "clone", false)?;
    let body = body_json(req)?;
    let known = [("api_key", 's'), ("name", 's'), ("expiration", 's'), ("metadata", 'o')];
    fields(&body, "clone_api_key_request", &known)?;
    let asked = Asked::of(&body, "clone_api_key_request")?;
    let given = body.get("api_key").and_then(J::as_str).filter(|k| !k.is_empty());
    let mut wrong = Vec::new();
    if given.is_none() {
        wrong.push("api key credential is required".to_string());
    }
    if asked.name.is_none() {
        wrong.push("api key name is required".to_string());
    }
    if !wrong.is_empty() {
        return Err(together(&wrong));
    }
    let (id, secret) = auth::api_key(given.unwrap_or_default())
        .ok_or_else(|| EsError::new(400, "status_exception", "invalid API key credential"))?;
    let source = authenticated(srv, &id, &secret).map_err(|why| {
        let e = EsError::new(403, "security_exception", why);
        because(403, "security_exception", "Failed to clone API key".into(), e, true)
    })?;
    let mut owner = json!({});
    for k in ["username", "realm", "realm_type", "limited_by", "file_roles", "creator"] {
        owner[k] = source[k].clone();
    }
    let mut metadata = asked.metadata.unwrap_or_else(|| source["metadata"].clone());
    metadata["_cloned_from"] = id.into();
    let left = source["expiration"].as_i64();
    let inherits = asked.expires_in.is_none();
    let asked = Asked {
        metadata: Some(metadata),
        roles: source["role_descriptors"].as_object().cloned(),
        ..asked
    };
    if let Some(at) = left.filter(|_| inherits) {
        owner["expiration"] = at.into();
    }
    let mut out = store(srv, asked, owner)?;
    if let Some(at) = left.filter(|_| inherits) {
        out["expiration"] = at.into();
    }
    Ok(out)
}

/// Changes a key of the caller. `false`: there is nothing to change.
fn update(srv: &Server, me: &Me, id: &str, asked: &Asked) -> EsResult<bool> {
    let mut owner = json!({});
    put_owner(srv, &mut owner, &me.name, me.service);
    let updated = std::cell::Cell::new(false);
    changed(srv, SECTION, id, |old| {
        let old = old.filter(|k| me.owns(k)).ok_or_else(|| {
            EsError::new(
                404,
                "resource_not_found_exception",
                format!("no API key owned by requesting user found for ID [{id}]"),
            )
        })?;
        if old["invalidated"] != J::Bool(false) {
            return Err(EsError::illegal(format!("cannot update invalidated API key [{id}]")));
        }
        if expired(old, now()) {
            return Err(EsError::illegal(format!("cannot update expired API key [{id}]")));
        }
        let mut key = old.clone();
        // (what the owner may do is taken anew)
        for (k, v) in owner.as_object().into_iter().flatten() {
            key[k] = v.clone();
        }
        if let Some(m) = &asked.metadata {
            key["metadata"] = m.clone();
        }
        if let Some(r) = &asked.roles {
            key["role_descriptors"] = J::Object(r.clone());
        }
        if let Some(ms) = asked.expires_in {
            key["expiration"] = now().saturating_add(ms).into();
        }
        updated.set(key != *old);
        if updated.get() {
            key["stamp"] = crate::util::uuid().into();
            let size = sized(&mut key)?;
            let had = old["size"].as_u64().unwrap_or(0) as usize;
            if size > had {
                has_room(srv, size - had)?;
            }
        }
        Ok(Some(key))
    })?;
    Ok(updated.get())
}

/// Who changes keys: a user, no key.
fn updater(srv: &Server, action: &str) -> EsResult<Me> {
    allowed(srv, action, true)?;
    let me = me(srv);
    match me.key {
        None => Ok(me),
        Some(_) => Err(EsError::illegal(
            "authentication via API key not supported: only the owner user can update an API key",
        )),
    }
}

fn update_one(srv: &Server, req: &Request, id: &str) -> EsResult<J> {
    let me = updater(srv, "update")?;
    let body = body_json(req)?;
    let asked = match body.is_null() {
        true => json!({}),
        false => body,
    };
    const WHAT: &str = "update_api_key_request_payload";
    fields(&asked, WHAT, &KEY[1..])?;
    let asked = Asked::of(&asked, WHAT)?;
    Ok(json!({"updated": update(srv, &me, id, &asked)?}))
}

fn update_many(srv: &Server, req: &Request) -> EsResult<J> {
    let me = updater(srv, "bulk_update")?;
    let body = body_json(req)?;
    const WHAT: &str = "bulk_update_api_key_request";
    let mut known = KEY[1..].to_vec();
    known.push(("ids", 'a'));
    fields(&body, WHAT, &known)?;
    let ids = body.get("ids").ok_or_else(|| EsError::illegal("Required [ids]"))?;
    let asked = Asked::of(&body, WHAT)?;
    let ids: Vec<&str> = strings(ids).collect();
    if ids.is_empty() {
        return Err(validation("Field [ids] cannot be empty"));
    }
    let (mut updated, mut noops, mut errors) = (Vec::new(), Vec::new(), Map::new());
    let mut seen = std::collections::HashSet::new();
    for id in ids.into_iter().filter(|i| seen.insert(*i)) {
        match update(srv, &me, id, &asked) {
            Ok(true) => updated.push(id),
            Ok(false) => noops.push(id),
            Err(e) if e.status < 500 => {
                errors.insert(id.into(), json!({"type": e.typ, "reason": e.reason}));
            }
            Err(e) => return Err(e),
        }
    }
    let mut out = json!({"updated": updated, "noops": noops});
    if !errors.is_empty() {
        out["errors"] = json!({"count": errors.len(), "details": errors});
    }
    Ok(out)
}

// ---- finding keys

/// Which keys a request is about.
#[derive(Default)]
struct Which {
    ids: Option<Vec<String>>,
    name: Option<String>,
    username: Option<String>,
    realm: Option<String>,
    owner: bool,
}

impl Which {
    /// Whether these are keys of the caller only: for them `manage_own_api_key` is enough.
    fn own(&self, me: &Me) -> bool {
        let by_name = || self.username.as_ref() == Some(&me.name) && self.realm.as_ref() == Some(&me.realm);
        // (whose keys those of a user are, a key does not say: it asks for those of its `owner`)
        self.owner || self.itself(me) || me.key.is_none() && by_name()
    }

    /// Whether a key asks for itself alone.
    fn itself(&self, me: &Me) -> bool {
        let ids = self.ids.as_ref().zip(me.key.as_ref());
        ids.is_some_and(|(ids, k)| ids.iter().all(|i| i == k))
    }

    fn keys(&self, srv: &Server, me: &Me) -> Vec<(String, Arc<J>)> {
        let is = |want: &Option<String>, k: &J| want.as_ref().is_none_or(|w| *k == **w);
        let named = |k: &J| match (&self.name, k["name"].as_str()) {
            (None, _) => true,
            // (only at the end it stands for more)
            (Some(want), Some(n)) => match want.strip_suffix('*') {
                Some(front) => n.starts_with(front),
                None => n == want,
            },
            _ => false,
        };
        let fits = |k: &J| {
            named(k)
                && is(&self.username, &k["username"])
                && is(&self.realm, &k["realm"])
                && (!self.owner || me.owns(k))
        };
        let mut out: Vec<(String, Arc<J>)> = srv.with_meta(SECTION, |m| match (m, &self.ids) {
            (None, _) => Vec::new(),
            (Some(m), Some(ids)) => ids
                .iter()
                .filter_map(|i| Some((i.clone(), m.get(i)?.clone())))
                .collect(),
            (Some(m), None) => m.iter().map(|(i, k)| (i.to_string(), k.clone())).collect(),
        });
        out.retain(|(_, k)| fits(k));
        out.sort_by(|a, b| (a.1["creation"].as_i64(), &a.0).cmp(&(b.1["creation"].as_i64(), &b.0)));
        out.dedup_by(|a, b| a.0 == b.0);
        out
    }
}

/// How keys are shown.
struct Shown {
    limits: bool,
    profiles: bool,
}

impl Shown {
    fn of(req: &Request) -> Shown {
        Shown {
            limits: req.flag("with_limited_by"),
            profiles: req.flag("with_profile_uid"),
        }
    }

    fn key(&self, srv: &Server, id: &str, key: &J) -> J {
        let mut out = json!({"id": id});
        for k in [
            "name",
            "type",
            "creation",
            "expiration",
            "invalidated",
            "invalidation",
            "username",
            "realm",
            "realm_type",
            "metadata",
            "role_descriptors",
        ] {
            if !key[k].is_null() {
                out[k] = key[k].clone();
            }
        }
        if self.limits {
            out["limited_by"] = json!([key["limited_by"]]);
        }
        if self.profiles {
            // (a service account has none, whatever users are named)
            let uid = key["username"]
                .as_str()
                .filter(|_| key["realm"] != crate::service::REALM)
                .and_then(|n| crate::profiles::uid_of_user(srv, n));
            if let Some(uid) = uid {
                out["profile_uid"] = uid.into();
            }
        }
        out
    }
}

fn get(srv: &Server, req: &Request) -> EsResult<(u16, J)> {
    let text = |k: &str| req.param(k).filter(|v| !v.is_empty()).map(String::from);
    let which = Which {
        ids: text("id").map(|i| vec![i]),
        name: text("name"),
        username: text("username"),
        realm: text("realm_name"),
        owner: req.flag("owner"),
    };
    let user = which.username.is_some() || which.realm.is_some();
    let one = which.ids.is_some() || which.name.is_some();
    let mut wrong = Vec::new();
    if one && user {
        wrong.push(
            "username or realm name must not be specified when the api key id or api key name is specified".to_string(),
        );
    }
    if which.owner && user {
        wrong.push("neither username nor realm-name may be specified when retrieving owned API keys".to_string());
    }
    if which.ids.is_some() && which.name.is_some() {
        wrong.push("only one of [api key id, api key name] can be specified".to_string());
    }
    if !wrong.is_empty() {
        return Err(together(&wrong));
    }
    let me = me(srv);
    // (a key may always ask for itself, but not for the rights of its owner)
    let limits = me.key.is_some() && req.flag("with_limited_by");
    if limits || !which.itself(&me) {
        allowed(srv, "get", which.own(&me) && !limits)?;
    }
    let mut keys = which.keys(srv, &me);
    if req.flag("active_only") {
        let now = now();
        keys.retain(|(_, k)| k["invalidated"] == J::Bool(false) && !expired(k, now));
    }
    let shown = Shown::of(req);
    let list: Vec<J> = keys.iter().map(|(id, k)| shown.key(srv, id, k)).collect();
    let status = if list.is_empty() && which.ids.is_some() {
        404
    } else {
        200
    };
    Ok((status, json!({"api_keys": list})))
}

/// The record of a live key as it is once it is invalidated.
fn ended(key: &J) -> J {
    let mut k = key.clone();
    k["invalidated"] = true.into();
    k["invalidation"] = now().into();
    k["stamp"] = crate::util::uuid().into();
    k
}

fn invalidate(srv: &Server, req: &Request) -> EsResult<J> {
    let body = body_json(req)?;
    let known = [
        ("ids", 'a'),
        ("name", 's'),
        ("username", 's'),
        ("realm_name", 's'),
        ("owner", 'b'),
    ];
    const WHAT: &str = "invalidate_api_key";
    if body.get("id").is_some() {
        return Err(EsError::x_content(format!(
            "[{WHAT}] unknown field [id] did you mean [ids]?"
        )));
    }
    fields(&body, WHAT, &known)?;
    let text = |k: &str| body[k].as_str().filter(|v| !v.is_empty()).map(String::from);
    let ids = body
        .get("ids")
        .map(|i| strings(i).map(String::from).collect::<Vec<_>>());
    if let Some(ids) = &ids {
        let blank = ids.iter().position(|i| i.trim().is_empty());
        let why = match blank {
            _ if ids.is_empty() => Some("Field [ids] cannot be an empty array".to_string()),
            Some(at) => Some(format!(
                "Field [ids] must not contain blank id, but got blank id at index position: [{at}]"
            )),
            None => None,
        };
        if let Some(why) = why {
            let e = validation(&why);
            let why = format!("Failed to build [{WHAT}] after last required field arrived");
            return Err(because(400, "x_content_parse_exception", why, e, false));
        }
    }
    let which = Which {
        ids,
        name: text("name"),
        username: text("username"),
        realm: text("realm_name"),
        owner: body["owner"] == J::Bool(true),
    };
    let user = which.username.is_some() || which.realm.is_some();
    let one = which.ids.is_some() || which.name.is_some();
    let mut wrong = Vec::new();
    if !one && !user && !which.owner {
        wrong.push(
            "One of [api key id(s), api key name, username, realm name] must be specified if [owner] flag is false"
                .to_string(),
        );
    }
    if one && user {
        wrong.push(
            "username or realm name must not be specified when the api key id(s) or api key name are specified"
                .to_string(),
        );
    }
    if which.owner && user {
        wrong.push("neither username nor realm-name may be specified when invalidating owned API keys".to_string());
    }
    if which.ids.is_some() && which.name.is_some() {
        wrong.push("only one of [api key id(s), api key name] can be specified".to_string());
    }
    if !wrong.is_empty() {
        return Err(together(&wrong));
    }
    let me = me(srv);
    allowed(srv, "invalidate", which.own(&me))?;
    let mut done = Vec::new();
    let keys = which.keys(srv, &me);
    let live = keys.iter().filter(|(_, k)| k["invalidated"] == J::Bool(false));
    let mut live: Vec<&str> = live.map(|(id, _)| id.as_str()).collect();
    // (many in one step: each step copies the names of all keys there are)
    const AT_ONCE: usize = 500;
    while live.len() > 1 {
        crate::search::check_time("the keys from here on were not invalidated")?;
        let some = &live[..live.len().min(AT_ONCE)];
        let mine = std::cell::RefCell::new(vec![false; some.len()]);
        let all = srv.meta_change_all(SECTION, some, |at, old| {
            let old = old.ok_or_else(|| EsError::new(404, "resource_not_found_exception", "a key has gone"))?;
            let live = old["invalidated"] == J::Bool(false);
            mine.borrow_mut()[at] = live;
            Ok(if live { ended(old) } else { old.clone() })
        });
        match all {
            Ok(()) => {
                done.extend(
                    some.iter()
                        .zip(mine.take())
                        .filter(|(_, mine)| *mine)
                        .map(|(id, _)| *id),
                );
                live.drain(..live.len().min(AT_ONCE));
            }
            // (one was removed meanwhile: each for itself)
            Err(e) if e.status == 404 => break,
            Err(e) => return Err(e),
        }
    }
    for id in live {
        crate::search::check_time("the keys from here on were not invalidated")?;
        let mine = std::cell::Cell::new(false);
        changed(srv, SECTION, id, |old| {
            // (another request may have been faster)
            let live = old.filter(|k| k["invalidated"] == J::Bool(false));
            mine.set(live.is_some());
            Ok(live.map(ended).or_else(|| old.cloned()))
        })?;
        if mine.get() {
            done.push(id);
        }
    }
    Ok(json!({"invalidated_api_keys": done, "previously_invalidated_api_keys": [], "error_count": 0}))
}

// ---- queries

const FIELDS: [&str; 9] = [
    "name",
    "type",
    "username",
    "realm_name",
    "creation",
    "expiration",
    "invalidation",
    "invalidated",
    "metadata",
];

fn field(f: &str) -> EsResult<()> {
    match FIELDS.contains(&f) || f.starts_with("metadata.") {
        true => Ok(()),
        false => Err(EsError::illegal(format!(
            "Field [{f}] is not allowed for querying or aggregation"
        ))),
    }
}

/// How deep queries and aggregations may stand in one another.
const DEEP: usize = 30;

pub(crate) type Fields<'a> = (&'a dyn Fn(&str) -> EsResult<()>, &'a [&'a str]);

const KEYS: Fields<'static> = (&field, &FIELDS);

/// Refuses what may not be asked about keys: other fields and other kinds of queries than those of Elasticsearch.
/// `allowed`: whether a field may be asked for, and the fields a query that names none looks in.
pub(crate) fn check_query(q: &mut J, deep: usize, allowed: Fields<'_>) -> EsResult<()> {
    let field = allowed.0;
    if deep > DEEP {
        return Err(EsError::illegal(format!("a query of more than {DEEP} levels")));
    }
    let Some((kind, body)) = q
        .as_object_mut()
        .filter(|o| o.len() == 1)
        .and_then(|o| o.iter_mut().next())
    else {
        // (its own error comes from the parser of queries)
        return Ok(());
    };
    match kind.as_str() {
        "match_all" | "ids" => {}
        "bool" => {
            for k in ["must", "filter", "should", "must_not"] {
                match body.get_mut(k) {
                    Some(J::Array(a)) => a.iter_mut().try_for_each(|c| check_query(c, deep + 1, allowed))?,
                    Some(c) => check_query(c, deep + 1, allowed)?,
                    None => {}
                }
            }
        }
        "exists" => {
            if let Some(f) = body["field"].as_str() {
                field(f)?;
            }
        }
        "term" | "terms" | "match" | "match_phrase" | "prefix" | "wildcard" | "range" => {
            let names = body.as_object().into_iter().flat_map(|o| o.keys());
            names
                .filter(|k| !matches!(k.as_str(), "boost" | "_name"))
                .try_for_each(|k| field(k))?;
        }
        "simple_query_string" => match body.get("fields") {
            Some(given) => {
                for f in strings(given).map(|f| f.split('^').next().unwrap_or(f)) {
                    match f.contains('*') {
                        true => return Err(EsError::unsupported("a pattern among [fields] of a query for keys")),
                        false => field(f)?,
                    }
                }
            }
            None => {
                if let Some(o) = body.as_object_mut() {
                    o.insert("fields".into(), json!(allowed.1));
                    o.insert("lenient".into(), true.into());
                }
            }
        },
        other => {
            return Err(EsError::illegal(format!(
                "Query type [{other}] is not currently supported in this context"
            )))
        }
    }
    Ok(())
}

fn check_aggs(aggs: &mut J, deep: usize) -> EsResult<()> {
    if deep > DEEP {
        return Err(EsError::illegal(format!("aggregations of more than {DEEP} levels")));
    }
    for (name, agg) in aggs.as_object_mut().into_iter().flatten() {
        for (kind, body) in agg.as_object_mut().into_iter().flatten() {
            match kind.as_str() {
                "meta" => {}
                "aggs" | "aggregations" => check_aggs(body, deep + 1)?,
                "filter" => check_query(body, 0, KEYS)?,
                "filters" => match body.get_mut("filters") {
                    Some(J::Array(a)) => a.iter_mut().try_for_each(|q| check_query(q, 0, KEYS))?,
                    Some(J::Object(o)) => o.values_mut().try_for_each(|q| check_query(q, 0, KEYS))?,
                    _ => {}
                },
                "terms" | "range" | "date_range" | "missing" | "cardinality" | "value_count" => {
                    if body.get("script").is_some() {
                        return Err(EsError::illegal(format!(
                            "Unsupported script value source for [{name}] agg"
                        )));
                    }
                    if let Some(f) = body["field"].as_str() {
                        field(f)?;
                    }
                }
                "composite" => {
                    let sources = body["sources"].as_array().into_iter().flatten();
                    let sources = sources.filter_map(J::as_object).flat_map(|o| o.values());
                    for s in sources.filter_map(J::as_object).flat_map(|o| o.values()) {
                        if s.get("script").is_some() {
                            return Err(EsError::illegal(format!(
                                "Unsupported script value source for [{name}] agg"
                            )));
                        }
                        if let Some(f) = s["field"].as_str() {
                            field(f)?;
                        }
                    }
                }
                other => {
                    return Err(EsError::illegal(format!(
                        "Unsupported API Keys agg [{name}] of type [{other}]"
                    )))
                }
            }
        }
    }
    Ok(())
}

/// Why the metadata of a key cannot be searched, if so.
fn unsearchable(v: &J, depth: usize, path: usize) -> Option<String> {
    const LONGEST: usize = 32_000;
    if depth > 20 {
        return Some("API key metadata may not be deeper than 20 objects".to_string());
    }
    let long = |n: usize| {
        (n > LONGEST).then(|| format!("API key metadata may have no key or value longer than {LONGEST} bytes"))
    };
    match v {
        J::Object(o) => o.iter().find_map(|(k, v)| {
            let path = path + k.len() + 1;
            long(path).or_else(|| unsearchable(v, depth + 1, path))
        }),
        J::Array(a) => a.iter().find_map(|v| unsearchable(v, depth, path)),
        J::String(s) => long(path + s.len()),
        _ => None,
    }
}

/// The documents a query for keys looks in: an index of this request alone, in memory, that no other request can name.
fn searched(srv: &Server, keys: &[(String, Arc<J>)]) -> EsResult<Vec<crate::search::Target>> {
    let date = json!({"type": "date", "format": "epoch_millis"});
    let word = json!({"type": "keyword"});
    let mapping = json!({"dynamic": false, "properties": {
        "name": word, "type": word, "username": word, "realm_name": word, "invalidated": {"type": "boolean"},
        "creation": date, "expiration": date, "invalidation": date, "metadata": {"type": "flattened"},
    }});
    let doc = |k: &J| {
        let mut doc = json!({"realm_name": k["realm"]});
        for f in FIELDS.iter().filter(|f| **f != "realm_name" && !k[**f].is_null()) {
            doc[*f] = k[*f].clone();
        }
        doc
    };
    let docs = keys.iter().map(|(id, k)| (id.clone(), doc(k))).collect();
    in_memory(srv, "api_keys", mapping, docs)
}

/// An index of one request alone, in memory, that no other request can name.
pub(crate) fn in_memory(
    srv: &Server,
    name: &str,
    mapping: J,
    records: Vec<(String, J)>,
) -> EsResult<Vec<crate::search::Target>> {
    use crate::index::{Index, NewDoc};
    use crate::mapping::Settings;
    use rdb_format::BlockCache;
    let mapping = crate::mapping::Mapping::from_json(&mapping)?;
    let settings = json!({"index": {"number_of_shards": 1, "number_of_replicas": 0}});
    let settings = Settings::parse(&settings, crate::util::uuid(), crate::util::now_ms())?;
    let storage = Arc::new(rdb_format::storage::MemStorage::new());
    let cache = BlockCache::new(1 << 20, srv.budget.clone());
    let index = Index::new(name, settings, mapping, storage, cache)?.into_shared();
    let mut docs = Vec::with_capacity(records.len());
    for (id, mut doc) in records {
        crate::memgov::check_search("<security_query>")?;
        crate::util::in_time();
        // (the words of texts are read from it)
        let source = Arc::from(doc.to_string().into_bytes());
        docs.push(NewDoc {
            id,
            doc: match index.parse_doc(&doc) {
                Ok(d) => d,
                // (one of before there were limits for it: it is found by all but that)
                Err(_) => {
                    doc.as_object_mut().and_then(|o| o.shift_remove("metadata"));
                    index.parse_doc(&doc)?
                }
            },
            source,
            create: true,
            if_seq: None,
            auto_id: false,
        });
    }
    // (nobody else has the index: the request still only reads)
    crate::memgov::apart(|| index.index_docs(docs).into_iter().collect::<EsResult<Vec<_>>>())?;
    crate::memgov::apart(|| index.refresh())?;
    let targets = index.shards.iter().map(|s| crate::search::Target {
        index: index.clone(),
        shard: s.id,
        snap: s.snapshot(),
    });
    Ok(targets.collect())
}

fn query(srv: &Server, req: &Request) -> EsResult<J> {
    let may = allowed(srv, "query", !(me(srv).key.is_some() && req.flag("with_limited_by")))?;
    let mut body = body_json(req)?;
    if body.is_null() {
        body = json!({});
    }
    const WHAT: &str = "query_api_key_request_payload";
    let o = body
        .as_object_mut()
        .ok_or_else(|| EsError::x_content(format!("[{WHAT}] Expected START_OBJECT")))?;
    for (k, v) in o.iter() {
        let fits = match k.as_str() {
            "query" | "aggs" | "aggregations" => v.is_object(),
            "from" | "size" => v.is_number() || v.is_string(),
            "sort" | "search_after" => v.is_array(),
            _ => return Err(EsError::x_content(format!("[{WHAT}] unknown field [{k}]"))),
        };
        if !fits {
            return Err(EsError::x_content(format!(
                "[{WHAT}] {k} doesn't support values of type: {}",
                token_name(v)
            )));
        }
    }
    if let Some(q) = o.get_mut("query") {
        check_query(q, 0, KEYS)?;
    }
    for k in ["aggs", "aggregations"] {
        if let Some(a) = o.get_mut(k) {
            check_aggs(a, 0)?;
        }
    }
    let sort = o.get("sort").and_then(J::as_array).into_iter().flatten();
    let options = sort.clone().filter_map(J::as_object).flat_map(|o| o.values());
    if let Some(v) = options.clone().find(|v| !v.is_object()) {
        let e = EsError::x_content(format!("[field_sort] Expected START_OBJECT but was: {}", token_name(v)));
        let why = format!("[{WHAT}] failed to parse field [sort]");
        return Err(because(400, "x_content_parse_exception", why, e, true));
    }
    for f in sort.flat_map(|s| match s {
        J::String(f) => vec![f.as_str()],
        J::Object(o) => o.keys().map(String::as_str).collect(),
        _ => vec![],
    }) {
        if f != "_doc" {
            field(f)?;
        }
    }
    let sorted = o.contains_key("sort");
    o.insert("_source".into(), false.into());
    o.insert("track_total_hits".into(), true.into());
    let me = me(srv);
    // (who may see its own keys only is asked about those)
    let which = match (may, &me.key) {
        (May::All, _) => Which::default(),
        (_, Some(k)) => Which {
            ids: Some(vec![k.clone()]),
            ..Which::default()
        },
        _ => Which {
            owner: true,
            ..Which::default()
        },
    };
    let sreq = crate::search::SearchReq::parse(&body, &[])?;
    if sreq.from.saturating_add(sreq.size) > 10_000 {
        let e = EsError::illegal(format!(
            "Result window is too large, from + size must be less than or equal to: [10000] but was [{}]. See the scroll api for a more efficient way to request large data sets. This limit can be set by changing the [index.max_result_window] index level setting.",
            sreq.from + sreq.size
        ));
        let why = "all shards failed".to_string();
        return Err(because(400, "search_phase_execution_exception", why, e, false));
    }
    // (all keys are indexed for it: only for a request that can be answered)
    let keys = which.keys(srv, &me);
    let targets = searched(srv, &keys)?;
    let (mut found, _) = crate::search::search_cached(&targets, &sreq, &srv.pool, None, false)?;
    let by_id: HashMap<&str, &Arc<J>> = keys.iter().map(|(i, k)| (i.as_str(), k)).collect();
    let shown = Shown::of(req);
    let mut list = Vec::new();
    for h in found["hits"]["hits"].as_array_mut().into_iter().flatten() {
        let Some((id, k)) = h["_id"].as_str().and_then(|i| by_id.get_key_value(i)) else {
            continue;
        };
        let mut key = shown.key(srv, id, k);
        if sorted {
            key["_sort"] = h["sort"].take();
        }
        list.push(key);
    }
    let mut out = json!({"total": found["hits"]["total"]["value"], "count": list.len(), "api_keys": list});
    if let Some(a) = found.get_mut("aggregations") {
        if crate::typedkeys::wanted(&req.query) {
            let whole = |f: &str| matches!(f, "creation" | "expiration" | "invalidation" | "invalidated");
            crate::typedkeys::put_as(
                body.get("aggs").or(body.get("aggregations")).unwrap_or(&J::Null),
                &whole,
                a,
            );
        }
        out["aggregations"] = a.take();
    }
    Ok(out)
}

/// The nodes of the cluster by their ids, and how many were asked, as the answers of `_clear_cache` begin.
pub(crate) fn nodes(srv: &Server) -> J {
    let of = {
        // (the names of the nodes need another right)
        let _own = crate::scope::enter(None);
        srv.call("GET", "/_nodes/http", vec![], &J::Null).1
    };
    let nodes = of["nodes"].as_object().into_iter().flatten();
    let nodes: Map<String, J> = nodes.map(|(id, n)| (id.clone(), json!({"name": n["name"]}))).collect();
    json!({"_nodes": of["_nodes"], "cluster_name": of["cluster_name"], "nodes": nodes})
}

/// `_clear_cache`: nothing is kept that a changed key does not take away. The answer names the nodes.
fn clear_cache(srv: &Server) -> EsResult<J> {
    let sides = rights::sides_of_caller(srv);
    const ACTION: &str = "cluster:admin/xpack/security/cache/clear";
    if !sides.iter().all(|r| rights::cluster_gives(r, ACTION)) {
        return Err(refused(ACTION, "manage_security,all"));
    }
    Ok(nodes(srv))
}

/// The endpoints of [`is_path`]. `None`: not one of them.
pub(crate) fn route(srv: &Server, req: &Request, rest: &[&str]) -> Option<EsResult<Response>> {
    let run = |r: EsResult<J>| r.map(|v| Response::json(200, crate::util_fmt::to_vec(&v)));
    Some(match (req.method.as_str(), rest) {
        ("PUT" | "POST", ["api_key"]) => run(create(srv, req)),
        ("GET", ["api_key"]) => get(srv, req).map(|(status, v)| Response::json(status, crate::util_fmt::to_vec(&v))),
        ("DELETE", ["api_key"]) => run(invalidate(srv, req)),
        ("POST" | "PUT", ["api_key", "grant"]) => run(grant(srv, req)),
        ("POST", ["api_key", "clone"]) => run(clone(srv, req)),
        ("POST", ["api_key", "_bulk_update"]) => run(update_many(srv, req)),
        ("PUT", ["api_key", id]) => run(update_one(srv, req, id)),
        ("POST", ["api_key", _, "_clear_cache"]) => run(clear_cache(srv)),
        ("GET" | "POST", ["_query", "api_key"]) => run(query(srv, req)),
        (_, ["cross_cluster", "api_key", ..]) => {
            let feature = "advanced-remote-cluster-security";
            let mut e = EsError::new(
                403,
                "security_exception",
                format!("current license is non-compliant for [{feature}]"),
            );
            e.extra = vec![("license.expired.feature".into(), feature.into())];
            Err(e)
        }
        (m, ["api_key", ..]) if is_path(&[&["_security"], rest].concat()) => {
            let allowed = match rest {
                ["api_key"] => "GET, PUT, POST, DELETE",
                ["api_key", "grant"] => "PUT, POST",
                ["api_key", "clone" | "_bulk_update"] | ["api_key", _, _] => "POST",
                _ => "PUT",
            };
            let why = format!(
                "Incorrect HTTP method for uri [{}] and method [{m}], allowed: [{allowed}]",
                req.path
            );
            let body = json!({"error": why, "status": 405});
            let mut r = Response::json(405, crate::util_fmt::to_vec(&body));
            r.headers.push(("Allow".into(), allowed.replace(", ", ",")));
            Ok(r)
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Accounts, Role};
    use crate::scope;

    type Who = Option<Arc<Caller>>;

    fn call(s: &Server, who: &Who, line: &str, body: J) -> (u16, J) {
        let _as = scope::enter(who.clone());
        let (method, path) = line.split_once(' ').unwrap();
        let (path, q) = path.split_once('?').unwrap_or((path, ""));
        let q = q.split('&').filter_map(|kv| kv.split_once('='));
        let req = Request {
            method: method.into(),
            path: path.into(),
            query: q.map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            headers: Vec::new(),
            body: if body.is_null() {
                Vec::new()
            } else {
                body.to_string().into_bytes()
            },
        };
        let parts: Vec<&str> = path.split('/').skip(2).collect();
        // (the server of a unit test has no users of its own: the endpoints would be off)
        match rights::routed(s, &req, &parts).unwrap() {
            Ok(r) => (r.status, crate::jsonin::from_slice(&r.body).unwrap()),
            Err(e) => (e.status, e.to_json()),
        }
    }

    fn good(s: &Server, who: &Who, line: &str, body: J) -> J {
        let (status, r) = call(s, who, line, body);
        assert_eq!(status, 200, "{line}: {r}");
        r
    }

    /// The answer grew with names times privileges, for every signed-in caller.
    #[test]
    fn privileges_to_check_are_counted() {
        let s = crate::oracle::server();
        let who = user(&s, "asks", &["monitor"]);
        let list = |n: usize| (0..n).map(|i| format!("a{i}")).collect::<Vec<_>>();
        let ask = |n: usize| {
            let body = json!({"application": [{"application": "app", "privileges": list(n), "resources": list(n)}]});
            call(&s, &who, "POST /_security/user/_has_privileges", body)
        };
        let (status, r) = ask(400);
        assert_eq!(status, 400, "{r}");
        assert!(r.to_string().contains("too many privileges to check: [160000]"), "{r}");
        assert_eq!(ask(4).0, 200);
    }

    /// Makes a user with these cluster privileges, who may read and write `mine-*`.
    fn user(s: &Server, name: &str, cluster: &[&str]) -> Who {
        let role = json!({"cluster": cluster, "indices": [{"names": ["mine-*"], "privileges": ["read", "write"]}]});
        good(s, &None, &format!("PUT /_security/role/{name}"), role);
        let u = json!({"password": "secret1", "roles": [name]});
        good(s, &None, &format!("PUT /_security/user/{name}"), u);
        Some(s.user(name.as_bytes(), b"secret1").unwrap())
    }

    fn key(s: &Server, who: &Who, body: J) -> (String, String) {
        let r = good(s, who, "POST /_security/api_key", body);
        let (id, secret) = auth::api_key(r["encoded"].as_str().unwrap()).unwrap();
        assert_eq!(
            (json!(id), secret.as_slice()),
            (r["id"].clone(), r["api_key"].as_str().unwrap().as_bytes())
        );
        (id, String::from_utf8(secret).unwrap())
    }

    fn signed(s: &Server, k: &(String, String)) -> Who {
        Some(s.key(&k.0, k.1.as_bytes()).unwrap())
    }

    fn why_not(s: &Server, k: &(String, String)) -> String {
        s.key(&k.0, k.1.as_bytes()).err().unwrap()
    }

    /// Whose keys those of a user are a key does not say: it asks for those of its `owner`, or for itself.
    #[test]
    fn a_key_asks_for_its_own() {
        let s = crate::oracle::server();
        let ann = user(&s, "ann", &["manage_own_api_key"]);
        let k = key(&s, &ann, json!({"name": "k"}));
        let who = signed(&s, &k);
        for (q, status) in [
            (format!("id={}", k.0), 200),
            ("owner=true".into(), 200),
            (format!("id={}&with_limited_by=true", k.0), 403),
            ("username=ann&realm_name=native".into(), 403),
            (String::new(), 403),
        ] {
            let (st, r) = call(&s, &who, &format!("GET /_security/api_key?{q}"), J::Null);
            assert_eq!(st, status, "{q}: {r}");
        }
        // (the numbers are judged before the keys are indexed)
        let much = json!({"from": u64::MAX, "size": 1});
        assert_eq!(call(&s, &None, "POST /_security/_query/api_key", much).0, 400);
    }

    /// Many keys go in few steps, and each is told of once.
    #[test]
    fn many_keys_are_invalidated_together() {
        let s = crate::oracle::server();
        let ids: Vec<J> = (0..5).map(|_| key(&s, &None, json!({"name": "k"})).0.into()).collect();
        good(&s, &None, "DELETE /_security/api_key", json!({"ids": [ids[0]]}));
        let r = good(&s, &None, "DELETE /_security/api_key", json!({"name": "k"}));
        let sorted = |v: &[J]| {
            let mut v: Vec<String> = v.iter().map(J::to_string).collect();
            v.sort();
            v
        };
        let of = |k: &str| sorted(r[k].as_array().unwrap());
        assert_eq!(of("invalidated_api_keys"), sorted(&ids[1..]), "{r}");
    }

    /// A key gives what both it and its owner have, as the owner was when it was made.
    #[test]
    fn a_key_gives_no_more_than_its_owner_has() {
        let s = crate::oracle::server();
        let ann = user(&s, "ann", &["manage_own_api_key", "monitor"]);
        let all = json!({"r": {"cluster": ["all"], "indices": [{"names": ["*"], "privileges": ["all"]}]}});
        let wide = signed(&s, &key(&s, &ann, json!({"name": "wide", "role_descriptors": all})));
        let c = wide.as_ref().unwrap();
        assert_eq!(c.role, Role::Monitor);
        assert_eq!((c.role_on("mine-1"), c.role_on("other")), (Role::Write, Role::Monitor));
        let some = json!({"r": {"indices": [{"names": ["mine-1", "other"], "privileges": ["read"]}]}});
        let narrow = signed(&s, &key(&s, &ann, json!({"name": "narrow", "role_descriptors": some})));
        let c = narrow.as_ref().unwrap();
        assert_eq!(
            ["mine-1", "mine-2", "other"].map(|i| c.role_on(i)),
            // (the owner may monitor everything: so may the key where it reads)
            [Role::Read, Role::None, Role::Monitor]
        );
        let asked = json!({"cluster": ["monitor", "manage"], "index": [{"names": ["mine-1"], "privileges": ["read", "write"]}]});
        let has = good(&s, &narrow, "POST /_security/user/_has_privileges", asked.clone());
        assert_eq!(has["index"]["mine-1"], json!({"read": true, "write": false}));
        assert_eq!(
            (&has["cluster"]["monitor"], &has["has_all_requested"]),
            (&json!(false), &json!(false))
        );
        let has = good(&s, &wide, "POST /_security/user/_has_privileges", asked);
        assert_eq!(has["cluster"], json!({"monitor": true, "manage": false}));

        // the key of nobody in particular: what the owner has, also when the owner is gone
        let same = key(&s, &ann, json!({"name": "same"}));
        good(&s, &None, "DELETE /_security/user/ann", J::Null);
        good(&s, &None, "DELETE /_security/role/ann", J::Null);
        assert_eq!(signed(&s, &same).unwrap().role_on("mine-1"), Role::Write);
        let me = good(&s, &signed(&s, &same), "GET /_security/_authenticate", J::Null);
        assert_eq!(
            (&me["username"], &me["api_key"]["name"]),
            (&json!("ann"), &json!("same"))
        );

        // a key does not make another that outlives it with rights, nor changes one
        let (status, r) = call(&s, &wide, "POST /_security/api_key", json!({"name": "more"}));
        assert_eq!(status, 400, "{r}");
        let empty = json!({"name": "more", "role_descriptors": {"none": {}}});
        let c = signed(&s, &key(&s, &wide, empty)).unwrap();
        assert_eq!((c.role, c.role_on("mine-1")), (Role::None, Role::None));
        assert_eq!(
            call(&s, &wide, &format!("PUT /_security/api_key/{}", same.0), json!({})).0,
            400
        );
        let password = json!({"password": "secret2"});
        assert_eq!(call(&s, &wide, "PUT /_security/user/_password", password).0, 403);
    }

    #[test]
    fn keys_end() {
        let s = crate::oracle::server();
        let k = key(&s, &None, json!({"name": "k", "expiration": "1h"}));
        signed(&s, &k);
        let wrong = (k.0.clone(), "x".repeat(22));
        assert_eq!(
            why_not(&s, &wrong),
            format!("invalid credentials for API key [{}]", k.0)
        );
        assert_eq!(
            why_not(&s, &("no".into(), k.1.clone())),
            "unable to find apikey with id no"
        );
        // (what was made of the key before does not outlive a change of it)
        good(
            &s,
            &None,
            &format!("PUT /_security/api_key/{}", k.0),
            json!({"expiration": "0ms"}),
        );
        assert_eq!(why_not(&s, &k), "api key is expired");
        let k = key(&s, &None, json!({"name": "k"}));
        signed(&s, &k);
        let body = json!({"ids": [k.0, "no"]});
        let r = good(&s, &None, "DELETE /_security/api_key", body.clone());
        assert_eq!(
            (&r["invalidated_api_keys"], &r["error_count"]),
            (&json!([k.0]), &json!(0))
        );
        assert_eq!(why_not(&s, &k), format!("api key [{}] has been invalidated", k.0));
        let r = good(&s, &None, "DELETE /_security/api_key", body);
        assert_eq!(r["invalidated_api_keys"], json!([]));

        // those that ended long ago are removed when others are made
        let old = |f: &str| {
            let mut key = (*s.meta_doc(SECTION, &k.0).unwrap()).clone();
            key[f] = (now() - KEPT_MS - 1).into();
            s.meta_put(SECTION, &k.0, key).unwrap();
            super::tests::key(&s, &None, json!({"name": "next"}));
            s.meta_doc(SECTION, &k.0).is_none()
        };
        assert!(!old("creation"));
        assert!(old("invalidation"));
        let r = s.call("GET", "/_cluster/state", vec![], &J::Null).1.to_string();
        assert!(!r.contains(SECTION) && !r.contains("next"), "{r}");
    }

    /// Who may only manage its own keys sees and changes no others, and a key only itself.
    #[test]
    fn the_keys_of_others_are_theirs() {
        let s = crate::oracle::server();
        let (ann, bob) = (
            user(&s, "ann", &["manage_own_api_key"]),
            user(&s, "bob", &["manage_own_api_key"]),
        );
        let none = user(&s, "none", &["monitor"]);
        let a = key(&s, &ann, json!({"name": "a", "metadata": {"team": "x"}}));
        let b = key(&s, &bob, json!({"name": "b"}));
        let one = |k: &(String, String)| format!("GET /_security/api_key?id={}", k.0);
        let get = |who: &Who, line: &str| {
            let (status, r) = call(&s, who, line, J::Null);
            (status, r["api_keys"].as_array().map_or(0, Vec::len))
        };
        assert_eq!(get(&ann, &one(&a)).0, 403);
        assert_eq!(get(&ann, "GET /_security/api_key?owner=true"), (200, 1));
        assert_eq!(get(&None, "GET /_security/api_key?name=*"), (200, 2));
        assert_eq!(get(&signed(&s, &a), &one(&a)), (200, 1));
        assert_eq!(get(&signed(&s, &a), &one(&b)).0, 403);
        let found = |who: &Who| good(&s, who, "POST /_security/_query/api_key", J::Null)["total"].clone();
        assert_eq!(
            [&ann, &None, &signed(&s, &b)].map(found),
            [json!(1), json!(2), json!(1)]
        );
        for (who, line, body, want) in [
            (
                &ann,
                "DELETE /_security/api_key".to_string(),
                json!({"ids": [b.0]}),
                403,
            ),
            (
                &signed(&s, &a),
                "DELETE /_security/api_key".to_string(),
                json!({"ids": [b.0]}),
                403,
            ),
            (
                &ann,
                format!("PUT /_security/api_key/{}", b.0),
                json!({"metadata": {}}),
                404,
            ),
            (&none, "POST /_security/api_key".to_string(), json!({"name": "n"}), 403),
            (&none, "POST /_security/_query/api_key".to_string(), J::Null, 403),
            (&ann, "POST /_security/api_key/grant".to_string(), json!({}), 403),
            (&ann, "POST /_security/api_key/clone".to_string(), json!({}), 403),
        ] {
            assert_eq!(call(&s, who, &line, body).0, want, "{line}");
        }
        let r = good(
            &s,
            &ann,
            "DELETE /_security/api_key",
            json!({"ids": [a.0, b.0], "owner": true}),
        );
        assert_eq!(r["invalidated_api_keys"], json!([a.0]));
        signed(&s, &b);
    }

    #[test]
    fn queries_find_keys() {
        let s = crate::oracle::server();
        for (n, team) in [("k1", "x"), ("k2", "y"), ("k3", "x")] {
            key(&s, &None, json!({"name": n, "metadata": {"team": team, "n": 5}}));
        }
        let ask = |body: J| call(&s, &None, "POST /_security/_query/api_key", body);
        let names = |body: J| {
            let (status, r) = ask(body);
            assert_eq!(status, 200, "{r}");
            let l = r["api_keys"].as_array().unwrap();
            assert_eq!(r["count"], l.len());
            assert!(l.iter().all(|k| k.get("hash").or(k.get("salt")).is_none()));
            l.iter()
                .map(|k| k["name"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        };
        let team = json!({"term": {"metadata.team": "x"}});
        assert_eq!(
            names(json!({"query": team, "sort": [{"name": {"order": "desc"}}]})),
            ["k3", "k1"]
        );
        assert_eq!(
            names(json!({"sort": ["name"], "search_after": ["k1"], "size": 1})),
            ["k2"]
        );
        let any = json!({"simple_query_string": {"query": "k2"}});
        assert_eq!(names(json!({"query": any})), ["k2"]);
        let r = ask(json!({"size": 0, "aggs": {"t": {"terms": {"field": "metadata.team"}}}})).1;
        assert_eq!(
            r["aggregations"]["t"]["buckets"][0],
            json!({"key": "x", "doc_count": 2})
        );
        for wrong in [
            json!({"query": {"term": {"hash": "x"}}}),
            json!({"query": {"bool": {"must_not": [{"exists": {"field": "salt"}}]}}}),
            json!({"query": {"script": {"script": "true"}}}),
            json!({"sort": ["realm"]}),
            json!({"aggs": {"t": {"terms": {"field": "id"}}}}),
            json!({"aggs": {"t": {"terms": {"script": "1"}}}}),
            json!({"aggs": {"t": {"top_hits": {}}}}),
            json!({"_source": true}),
            json!({"size": 10_001}),
        ] {
            let (status, r) = ask(wrong.clone());
            assert_eq!(status, 400, "{wrong}: {r}");
        }
    }
}
