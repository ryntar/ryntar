//! Privileges of applications (`_security/privilege`): an application, Kibana for one, stores what its privileges are
//! made of, roles name them, and `_has_privileges` tells whether a user has them. They say nothing about this server.
use crate::api::Server;
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::rights::{covers, strings, validation, Matcher};
use rdb_common::sync::Mutex;
use serde_json::{json, Map, Value as J};
use std::collections::HashSet;
use std::sync::Arc;

/// One document for each application: `{name: {"actions": [..], "metadata": {..}}}`.
const SECTION: &str = "security_privileges";

fn malformed(why: impl Into<String>) -> EsError {
    EsError::new(400, "parse_exception", why)
}

/// Whether this is an action (or a pattern of them) and not the name of a privilege.
fn is_action(p: &str) -> bool {
    p.contains(['/', '*', ':'])
}

/// What is wrong with the name of an application, or a pattern of them (`pattern`: a role has one).
fn application_fault(name: &str, pattern: bool) -> Option<String> {
    let bad = |why: String| Some(why);
    let mut plain = name;
    if pattern {
        if let Some(front) = name.strip_suffix('*') {
            if front.is_empty() {
                return None;
            }
            plain = front;
        }
    }
    if plain.contains('*') {
        return bad(format!("Application names may not contain '*' (found '{name}')"));
    }
    if name.contains(char::is_whitespace) {
        return bad(format!("Application names may not contain whitespace (found '{name}')"));
    }
    let prefix = plain.split(['-', '_']).next().unwrap_or("");
    let whole = plain.len() == name.len() || prefix.len() < plain.len();
    if whole && prefix.len() < 3 {
        return bad(format!(
            "An application name prefix must be at least 3 characters long (found '{prefix}')"
        ));
    }
    if !prefix.starts_with(|c: char| c.is_ascii_lowercase()) || !prefix.chars().all(|c| c.is_ascii_alphanumeric()) {
        return bad(format!(
            "An application name prefix must match the pattern ^[a-z][A-Za-z0-9]*$ (found '{prefix}')"
        ));
    }
    if plain.contains(['\\', '/', '?', '"', '<', '>', '|', ',']) {
        return bad(format!(
            "An application name suffix may not contain any of the characters '\\/*?\"<>|,' (found '{name}')"
        ));
    }
    None
}

/// The name of an application, or a pattern of them, is one that can be.
pub(crate) fn check_application(name: &str, pattern: bool) -> EsResult<()> {
    application_fault(name, pattern).map_or(Ok(()), |why| Err(validation(&why)))
}

fn check_name(name: &str) -> EsResult<()> {
    let ok = name.starts_with(|c: char| c.is_ascii_lowercase())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c));
    match ok {
        true => Ok(()),
        false => Err(validation(&format!(
            "Application privilege names must match the pattern ^[a-z][a-zA-Z0-9_.-]*$ (found '{name}')"
        ))),
    }
}

/// The rights on applications of a role: `applications` as it is stored. What can be read and is not taken is put to
/// `bad`.
pub(crate) fn of_role(given: Option<&J>, bad: &mut Vec<String>) -> EsResult<J> {
    let wrong = |what: &str| malformed(format!("failed to parse application privileges. {what}"));
    let groups = match given {
        None | Some(J::Null) => return Ok(json!([])),
        Some(J::Array(a)) => a,
        Some(_) => return Err(wrong("expected field [applications] value to be an array")),
    };
    let mut out = Vec::with_capacity(groups.len());
    for g in groups {
        let (app, privileges, resources) = group(g)?;
        bad.extend(application_fault(app, true));
        for p in &privileges {
            if p.is_empty() || !p.chars().all(|c| c.is_ascii_graphic()) {
                bad.push(format!(
                    "Application privilege names and actions must match the pattern ^\\p{{Graph}}*$ (found '{p}')"
                ));
            }
        }
        out.push(json!({"application": app, "privileges": privileges, "resources": resources}));
    }
    Ok(out.into())
}

/// The application, the privileges and the resources of one group of a role or a question.
pub(crate) fn group(g: &J) -> EsResult<(&str, Vec<&str>, Vec<&str>)> {
    let o = g
        .as_object()
        .ok_or_else(|| malformed("failed to parse application privileges. expected a list of objects"))?;
    if let Some(k) = o
        .keys()
        .find(|k| !matches!(k.as_str(), "application" | "privileges" | "resources"))
    {
        return Err(EsError::x_content(format!("[application] unknown field [{k}]")));
    }
    let list = |k: &str| -> EsResult<Vec<&str>> {
        let wrong = |why: String| malformed(format!("failed to parse application privileges. {why}"));
        match o.get(k) {
            None => Err(wrong(format!("missing required [{k}] field"))),
            Some(J::Array(a)) if a.iter().all(J::is_string) => Ok(strings(&o[k]).collect()),
            Some(J::String(s)) => Ok(vec![s]),
            Some(_) => Err(wrong(format!("[{k}] must be a list of strings"))),
        }
    };
    let app = match o.get("application") {
        Some(J::String(s)) => s.as_str(),
        _ => return Err(EsError::illegal("application privileges must have an application name")),
    };
    let (privileges, resources) = (list("privileges")?, list("resources")?);
    if privileges.is_empty() {
        return Err(EsError::illegal(
            "application privileges must define at least one privilege",
        ));
    }
    if resources.is_empty() {
        return Err(EsError::illegal(
            "application privileges must refer to at least one resource",
        ));
    }
    Ok((app, privileges, resources))
}

/// Actions, and patterns of them.
#[derive(Default)]
struct Actions<'a> {
    exact: HashSet<&'a str>,
    patterns: Vec<&'a str>,
}

impl<'a> Actions<'a> {
    fn add(&mut self, a: &'a str) {
        match a.contains(['*', '?']) {
            true => self.patterns.push(a),
            false => {
                self.exact.insert(a);
            }
        }
    }

    /// Everything that `a` matches is here.
    fn has(&self, a: &str) -> bool {
        crate::util::paced(1);
        self.exact.contains(a) || self.patterns.iter().any(|p| covers(p, a))
    }
}

/// What a group of a role gives in one application.
struct Granted<'a> {
    /// the only privilege it names, if it is of this application only
    only: Option<&'a str>,
    actions: Actions<'a>,
}

/// Answers for one application, by the roles of a user.
pub(crate) struct Judge<'a> {
    known: Option<&'a J>,
    granted: Vec<Granted<'a>>,
    /// which of them are about a resource
    resources: Matcher<'a>,
}

/// What Kibana stores is megabytes of the same few words, and the cluster state is written whole: over this many bytes
/// the privileges of an application are kept packed (`{"packed": ..}`).
const LARGE: usize = 1 << 16;

fn pack(doc: J) -> EsResult<J> {
    use base64::Engine;
    use std::io::Write;
    let text = crate::util_fmt::to_vec(&doc);
    if text.len() <= LARGE {
        return Ok(doc);
    }
    let failed = |e: std::io::Error| EsError::new(500, "exception", e.to_string());
    let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::default());
    z.write_all(&text).map_err(failed)?;
    // (no name of a privilege is one of these: they have actions)
    Ok(json!({"packed": base64::engine::general_purpose::STANDARD.encode(z.finish().map_err(failed)?)}))
}

/// What [`pack`] made. (One that cannot be read is an error: taken for none, a change would put what it has in its place.)
fn unpack(doc: Arc<J>) -> EsResult<Arc<J>> {
    use base64::Engine;
    let Some(packed) = doc.get("packed").and_then(J::as_str) else {
        return Ok(doc);
    };
    let bad = |e: String| {
        EsError::new(
            500,
            "exception",
            format!("the application privileges cannot be read: {e}"),
        )
    };
    // (the one asked for last: Kibana asks with every request of a user)
    static LAST: Mutex<Option<(String, Arc<J>)>> = Mutex::new(None);
    let lock = || LAST.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((_, d)) = lock().as_ref().filter(|(p, _)| p == packed) {
        return Ok(d.clone());
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(packed)
        .map_err(|e| bad(e.to_string()))?;
    let mut text = Vec::new();
    std::io::Read::read_to_end(&mut flate2::read::ZlibDecoder::new(&bytes[..]), &mut text)
        .map_err(|e| bad(e.to_string()))?;
    let read: Arc<J> = Arc::new(crate::jsonin::from_slice(&text).map_err(|e| bad(e.to_string()))?);
    *lock() = Some((packed.to_string(), read.clone()));
    Ok(read)
}

/// What is stored of an application.
pub(crate) fn stored(srv: &Server, app: &str) -> EsResult<Option<Arc<J>>> {
    srv.meta_doc(SECTION, app).map(unpack).transpose()
}

/// Puts what `f` makes of the privileges of an application.
fn change(srv: &Server, app: &str, mut f: impl FnMut(&mut Map<String, J>)) -> EsResult<()> {
    crate::rights::changed(srv, SECTION, app, |old| {
        let old = old.map(|o| unpack(Arc::new(o.clone()))).transpose()?;
        let mut doc = old.as_ref().and_then(|o| o.as_object()).cloned().unwrap_or_default();
        f(&mut doc);
        (!doc.is_empty()).then(|| pack(doc.into())).transpose()
    })
}

impl<'a> Judge<'a> {
    pub(crate) fn new(app: &str, known: Option<&'a J>, roles: &'a [J]) -> Judge<'a> {
        let (mut granted, mut resources) = (Vec::new(), Matcher::default());
        for g in roles.iter().filter_map(|r| r["applications"].as_array()).flatten() {
            let of = g["application"].as_str().unwrap_or("");
            if !covers(of, app) {
                continue;
            }
            let mut actions = Actions::default();
            let names: Vec<&str> = strings(&g["privileges"]).collect();
            for p in &names {
                match is_action(p) {
                    true => actions.add(p),
                    false => {
                        let stored = known.and_then(|k| k.get(*p)).map_or(&J::Null, |p| &p["actions"]);
                        strings(stored).for_each(|a| actions.add(a));
                    }
                }
            }
            strings(&g["resources"]).for_each(|r| resources.add(r, granted.len()));
            granted.push(Granted {
                only: match names[..] {
                    [one] if of == app => Some(one),
                    _ => None,
                },
                actions,
            });
        }
        Judge {
            known,
            granted,
            resources,
        }
    }

    /// Which of the groups are about this resource.
    pub(crate) fn on(&self, resource: &str) -> Vec<usize> {
        self.resources.of(resource)
    }

    /// For each of the groups, whether it gives this privilege on what it is about.
    pub(crate) fn gives(&self, privilege: &str) -> Vec<bool> {
        let one = [J::from(privilege)];
        let asked: &[J] = match is_action(privilege) {
            true => &one,
            false => self
                .known
                .and_then(|k| k.get(privilege)?["actions"].as_array())
                .map_or(&[], |a| a),
        };
        let of = |g: &Granted| {
            crate::util::paced(1);
            g.only == Some(privilege)
                // (a privilege nobody described is had only by who has everything)
                || g.actions.patterns.contains(&"*")
                || !asked.is_empty() && asked.iter().filter_map(J::as_str).all(|a| g.actions.has(a))
        };
        self.granted.iter().map(of).collect()
    }

    #[cfg(test)]
    fn has(&self, privilege: &str, resource: &str) -> bool {
        let gives = self.gives(privilege);
        self.on(resource).into_iter().any(|i| gives[i])
    }
}

/// `GET _security/privilege/{application}/{name,name}`.
pub(crate) fn get(srv: &Server, app: Option<&str>, names: Option<&str>) -> EsResult<(u16, J)> {
    let docs = srv.meta(SECTION);
    let mut out = Map::new();
    for (a, doc) in docs
        .iter()
        .filter(|(a, _)| app.is_none_or(|p| crate::util::wildcard(p, a)))
    {
        let mut of = Map::new();
        let doc = unpack(doc.clone())?;
        for (n, p) in doc.as_object().into_iter().flatten() {
            if names.is_none_or(|l| l.split(',').any(|x| x == n)) {
                let shown = json!({"application": a, "name": n, "actions": p["actions"], "metadata": p["metadata"]});
                of.insert(n.clone(), shown);
            }
        }
        if !of.is_empty() {
            out.insert(a.to_string(), of.into());
        }
    }
    Ok((if out.is_empty() && names.is_some() { 404 } else { 200 }, out.into()))
}

/// `PUT _security/privilege`: `{application: {name: {actions, metadata}}}`.
pub(crate) fn put(srv: &Server, body: &J) -> EsResult<J> {
    let o = match body {
        J::Object(o) => o,
        J::Null => return Err(malformed("request body is required")),
        J::Array(_) => return Err(malformed("expected object but found START_ARRAY instead")),
        _ => return Err(malformed("expected object")),
    };
    let mut new: BTreeMap<&str, Map<String, J>> = BTreeMap::new();
    for (app, of) in o {
        let of = of
            .as_object()
            .ok_or_else(|| malformed(format!("expected the privileges of [{app}] to be an object")))?;
        for (name, p) in of {
            let p = p
                .as_object()
                .ok_or_else(|| malformed(format!("expected the privilege [{name}] to be an object")))?;
            for (k, v) in p {
                match (k.as_str(), v) {
                    ("actions", J::Array(a)) if a.iter().all(J::is_string) => {}
                    ("metadata", J::Object(_)) => {}
                    ("application", J::String(a)) if a != app => {
                        return Err(EsError::illegal(format!(
                            "privilege application [{a}] in source does not match the provided application [{app}]"
                        )))
                    }
                    ("name", J::String(n)) if n != name => {
                        return Err(EsError::illegal(format!(
                            "privilege name [{n}] in source does not match the provided name [{name}]"
                        )))
                    }
                    ("application" | "name", J::String(_)) => {}
                    ("actions" | "metadata" | "application" | "name", _) => {
                        return Err(EsError::x_content(format!(
                            "[application-privilege] failed to parse field [{k}]"
                        )))
                    }
                    _ => {
                        return Err(EsError::x_content(format!(
                            "[application-privilege] unknown field [{k}]"
                        )))
                    }
                }
            }
            check_application(app, false)?;
            check_name(name)?;
            let actions: Vec<&str> = p.get("actions").map(|a| strings(a).collect()).unwrap_or_default();
            if actions.is_empty() {
                return Err(validation("Application privileges must have at least one action"));
            }
            if let Some(a) = actions.iter().find(|a| !is_action(a)) {
                return Err(validation(&format!(
                    "action [{a}] must contain one of [ '/' , '*' , ':' ]"
                )));
            }
            let metadata = p.get("metadata").cloned().unwrap_or_else(|| json!({}));
            if metadata
                .as_object()
                .is_some_and(|m| m.keys().any(|k| k.starts_with('_')))
            {
                return Err(validation(&format!(
                    "metadata keys may not start with [_] (in privilege {app} {name})"
                )));
            }
            let p = json!({"actions": actions, "metadata": metadata});
            new.entry(app).or_default().insert(name.clone(), p);
        }
    }
    if new.is_empty() {
        return Err(validation("At least one application privilege must be provided"));
    }
    let mut out = Map::new();
    for (app, of) in new {
        let mut created = Map::new();
        change(srv, app, |doc| {
            created.clear();
            for (name, p) in &of {
                let was = doc.insert(name.clone(), p.clone());
                created.insert(name.clone(), json!({"created": was.is_none()}));
            }
        })?;
        out.insert(app.to_string(), created.into());
    }
    Ok(out.into())
}

/// `DELETE _security/privilege/{application}/{name,name}`.
pub(crate) fn delete(srv: &Server, app: &str, names: &str) -> EsResult<(u16, J)> {
    let mut found = Map::new();
    change(srv, app, |doc| {
        found.clear();
        for n in names.split(',') {
            // (a name may be there twice)
            let gone = || json!({"found": doc.shift_remove(n).is_some()});
            found.entry(n).or_insert_with(gone);
        }
    })?;
    let any = found.values().any(|f| f["found"] == J::Bool(true));
    Ok((if any { 200 } else { 404 }, json!({ app: found })))
}

/// What needs API keys or tokens is answered as by an Elasticsearch where they are turned off.
pub(crate) fn turned_off(what: &str) -> EsError {
    let (name, shown) = match what {
        "oauth2" => ("security tokens", "security_tokens"),
        _ => (what, what),
    };
    let mut e = EsError::new(400, "feature_not_enabled_exception", format!("{name} are not enabled"));
    e.extra = vec![("disabled.feature".into(), shown.into())];
    e
}

#[cfg(test)]
mod tests {
    use super::*;

    /// (as Elasticsearch 9.5.7 answers)
    #[test]
    fn a_role_gives_what_its_privileges_are_made_of() {
        let s = crate::oracle::server();
        let body = json!({"myapp": {
            "read": {"actions": ["data:read/*"]}, "write": {"actions": ["data:write/*"]}, "all": {"actions": ["*"]},
        }});
        assert_eq!(put(&s, &body).unwrap()["myapp"]["read"], json!({"created": true}));
        assert_eq!(put(&s, &body).unwrap()["myapp"]["read"], json!({"created": false}));
        let known = stored(&s, "myapp").unwrap();
        let has = |app: &str, privileges: J, resources: J, asked: &str, on: &str| {
            let role = json!([{"application": app, "privileges": privileges, "resources": resources}]);
            let roles = [json!({"applications": of_role(Some(&role), &mut Vec::new()).unwrap()})];
            Judge::new("myapp", known.as_deref(), &roles).has(asked, on)
        };
        for (app, privileges, resources, asked, on, want) in [
            (
                "myapp",
                json!(["read"]),
                json!(["space:one"]),
                "data:read/a",
                "space:one",
                true,
            ),
            (
                "myapp",
                json!(["read"]),
                json!(["space:one"]),
                "read",
                "space:two",
                false,
            ),
            ("myapp", json!(["read"]), json!(["space:one"]), "read", "*", false),
            ("myapp", json!(["read"]), json!(["*"]), "write", "x", false),
            ("myapp", json!(["read"]), json!(["*"]), "all", "x", false),
            // (nobody described it: only the very same is had, or everything)
            ("myapp", json!(["nope"]), json!(["*"]), "nope", "x", true),
            ("myapp", json!(["nope", "nix"]), json!(["*"]), "nope", "x", false),
            ("myapp", json!(["all"]), json!(["a", "b*"]), "nope", "bc", true),
            ("myapp", json!(["all"]), json!(["a", "b*"]), "all", "c", false),
            ("*", json!(["read"]), json!(["*"]), "read", "a", true),
            ("other", json!(["all", "*"]), json!(["*"]), "read", "a", false),
        ] {
            let shown = format!("{app} {privileges} {resources}: {asked} on {on}");
            assert_eq!(has(app, privileges, resources, asked, on), want, "{shown}");
        }
        // (as many as Kibana has are kept packed)
        let many: Vec<String> = (0..9000).map(|i| format!("ui:some/feature/{i}")).collect();
        put(&s, &json!({"myapp": {"large": {"actions": many}}})).unwrap();
        let kept = s.meta_doc(SECTION, "myapp").unwrap();
        assert!(kept["packed"].as_str().unwrap().len() < 60_000);
        assert_eq!(stored(&s, "myapp").unwrap().unwrap()["large"]["actions"], json!(many));
        assert_eq!(delete(&s, "myapp", "large").unwrap().0, 200);
        assert_eq!(delete(&s, "myapp", "read,nope").unwrap().0, 200);
        assert_eq!(delete(&s, "myapp", "read").unwrap().0, 404);
        assert_eq!(
            get(&s, Some("my*"), None).unwrap().1["myapp"]
                .as_object()
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn mistakes_are_told() {
        let s = crate::oracle::server();
        for (body, why) in [
            (json!({"ab": {"read": {"actions": ["a:b"]}}}), "at least 3 characters"),
            (
                json!({"MyApp": {"read": {"actions": ["a:b"]}}}),
                "must match the pattern",
            ),
            (json!({"my*": {"read": {"actions": ["a:b"]}}}), "may not contain '*'"),
            (
                json!({"myapp": {"Read": {"actions": ["a:b"]}}}),
                "must match the pattern",
            ),
            (json!({"myapp": {"read": {"actions": ["read"]}}}), "must contain one of"),
            (json!({"myapp": {"read": {}}}), "at least one action"),
            (
                json!({"myapp": {"read": {"actions": ["a:b"], "metadata": {"_x": 1}}}}),
                "may not start with",
            ),
            (json!({"myapp": {}}), "At least one"),
        ] {
            let e = put(&s, &body).unwrap_err();
            assert!(e.status == 400 && e.reason.contains(why), "{}", e.reason);
        }
        for bad in [
            json!([{"application": "myapp", "privileges": ["read"], "resources": []}]),
            json!([{"application": "myapp", "privileges": [], "resources": ["*"]}]),
            json!([{"privileges": ["read"], "resources": ["*"]}]),
            json!([{"application": "myapp", "privileges": ["read"], "resources": ["*"], "x": 1}]),
            json!({"a": 1}),
        ] {
            let mut wrong = Vec::new();
            let read = of_role(Some(&bad), &mut wrong);
            assert!(read.is_err() || !wrong.is_empty(), "{bad}");
        }
    }
}
