//! Role mappings (`_security/role_mapping`): which roles a user of an outside realm (LDAP, SAML, PKI ..) has. They are read,
//! checked, stored and told as in Elasticsearch, and give nobody a role: the users of this server are those of its file and
//! of `_security/user`, and both name their roles themselves.
use crate::api::{body_json, Server};
use crate::apikeys::{because, together};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use crate::query::{did_you_mean, token_name};
use crate::rights::changed;
use serde_json::{json, Map, Value as J};

/// One document for each mapping, as it is shown.
const SECTION: &str = "security_role_mappings";
/// How deep the rules of a mapping may be nested.
const DEEPEST: usize = 100;
/// The names that are kept for the mappings of a file.
const OF_OPERATORS: &str = "-read-only-operator-mapping";

/// `e` as the reason why a field was not read.
fn field_failed(what: &str, field: &str, e: EsError) -> EsError {
    let why = format!("[{what}] failed to parse field [{field}]");
    because(400, "x_content_parse_exception", why, e, false)
}

fn wrong_type(what: &str, field: &str, v: &J) -> EsError {
    EsError::x_content(format!(
        "[{what}] {field} doesn't support values of type: {}",
        token_name(v)
    ))
}

fn unknown_field(what: &str, field: &str, known: &[&str]) -> EsError {
    EsError::x_content(format!(
        "[{what}] unknown field [{field}]{}",
        did_you_mean(field, known)
    ))
}

/// The text of one of a list of texts; numbers and booleans are taken as what they look like.
pub(crate) fn text_item(v: &J) -> EsResult<String> {
    match v {
        J::String(s) => Ok(s.clone()),
        J::Number(_) | J::Bool(_) => Ok(v.to_string()),
        J::Array(_) => Err(EsError::new(
            400,
            "illegal_state_exception",
            "expected value but got [START_ARRAY]",
        )),
        _ => Err(EsError::illegal(format!("Expected text but found {}", token_name(v)))),
    }
}

/// A list of texts, or one text as a list of one. `None`: it is of another kind.
pub(crate) fn texts(v: &J) -> Option<EsResult<Vec<String>>> {
    match v {
        J::Array(a) => Some(a.iter().map(text_item).collect()),
        J::String(_) | J::Number(_) | J::Bool(_) => Some(text_item(v).map(|t| vec![t])),
        _ => None,
    }
}

// ---- rules

fn no_rule(why: String) -> EsError {
    EsError::new(
        400,
        "parse_exception",
        format!("failed to parse rules expression. {why}"),
    )
}

/// A value a field is compared with, as it is kept.
fn value_of(v: &J) -> EsResult<J> {
    Ok(match v {
        J::Null | J::Bool(_) => v.clone(),
        J::String(s) => {
            if s.len() > 1 && s.starts_with('/') && s.ends_with('/') {
                regexp(&s[1..s.len() - 1])?;
            }
            v.clone()
        }
        J::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => i.into(),
            // (only the whole part of a number is looked at)
            (_, Some(f)) if f.trunc() >= i64::MIN as f64 && f.trunc() < i64::MAX as f64 => (f.trunc() as i64).into(),
            _ => {
                let why = format!("Numeric value ({n}) out of range of long ({} - {})", i64::MIN, i64::MAX);
                let e = EsError::new(400, "input_coercion_exception", why.clone());
                return Err(because(400, "x_content_parse_exception", why, e, false));
            }
        },
        J::Array(_) | J::Object(_) => {
            let found = token_name(v);
            return Err(no_rule(format!("expected a field value but found [{found}] instead")));
        }
    })
}

fn regexp(pattern: &str) -> EsResult<()> {
    match crate::multiterm::TermMatcher::regexp(pattern, false) {
        Err(e) if !e.reason.starts_with("not supported") => {
            let why = e.reason.strip_prefix(&format!("failed to parse regexp [{pattern}]: "));
            let why = why.unwrap_or(&e.reason);
            // (Elasticsearch has no place for the end of the text)
            let why = match why {
                w if w.starts_with("unexpected end-of-string") || w.starts_with("expected ']'") => {
                    "unexpected end-of-string"
                }
                w if w.contains("(out of order)") => w.split(" at position ").next().unwrap_or(w),
                w => w,
            };
            Err(EsError::illegal(why))
        }
        _ => Ok(()),
    }
}

/// The one field of an object of a rule.
fn only_field<'a>(name: &str, v: &'a J) -> EsResult<(&'a String, &'a J)> {
    let Some(o) = v.as_object() else {
        let found = token_name(v);
        return Err(no_rule(match name {
            "any" | "all" => format!("expected [{name}] to be an object but found [{found}] instead"),
            _ => format!("expected an object but found [{found}] instead"),
        }));
    };
    let mut fields = o.iter();
    match (fields.next(), fields.next()) {
        (Some(one), None) => Ok(one),
        (None, _) => Err(no_rule(format!("object [{name}] does not contain any fields"))),
        _ => Err(no_rule(format!("object [{name}] contains multiple fields"))),
    }
}

/// A rule as it is kept. `at`: the name of what it stands in; `of_all`: that is a list of `all`.
fn rule(at: &str, v: &J, of_all: bool, depth: usize) -> EsResult<J> {
    if depth > DEEPEST {
        return Err(EsError::unsupported(format!(
            "rules of a role mapping nested more than [{DEEPEST}] deep"
        )));
    }
    let (kind, v) = only_field(at, v)?;
    let kept = match kind.as_str() {
        "any" | "all" => {
            let Some(rules) = v.as_array() else {
                return Err(no_rule(format!("field [{kind}] requires an array")));
            };
            let rules = rules.iter().map(|r| rule(kind, r, kind == "all", depth + 1));
            J::Array(rules.collect::<EsResult<_>>()?)
        }
        "field" => {
            let (name, values) = only_field(kind, v)?;
            if name.is_empty() {
                return Err(EsError::illegal(format!("null or empty field name ({name})")));
            }
            let values = match values {
                J::Array(a) if a.is_empty() => return Err(EsError::illegal("null or empty values ([])")),
                J::Array(a) => a.iter().map(value_of).collect::<EsResult<Vec<J>>>()?,
                one => vec![value_of(one)?],
            };
            json!({name: if values.len() == 1 { values[0].clone() } else { J::Array(values) }})
        }
        "except" if of_all => rule(kind, v, false, depth + 1)?,
        "except" => return Err(no_rule(format!("field [except] is not allowed within [{at}]"))),
        _ => return Err(no_rule(format!("field [{kind}] is not recognised in object [{at}]"))),
    };
    Ok(json!({kind: kept}))
}

// ---- templates

const TEMPLATE: &str = "role-mapping-template";

/// A template as it is kept: what is in it is a text.
fn template(v: &J) -> EsResult<J> {
    let Some(o) = v.as_object() else {
        let found = token_name(v);
        return Err(EsError::x_content(format!(
            "[{TEMPLATE}] Expected START_OBJECT but was: {found}"
        )));
    };
    let (mut text, mut format) = (None, "string");
    for (k, v) in o {
        match (k.as_str(), v) {
            ("template", J::String(s)) => text = Some(s.clone()),
            ("template", J::Object(_)) => text = Some(v.to_string()),
            ("format", J::String(s)) => {
                format = match s.to_lowercase().as_str() {
                    "json" => "json",
                    "string" => "string",
                    _ => {
                        let why = format!("Invalid format [{s}] expected one of [json,string]");
                        return Err(field_failed(TEMPLATE, k, EsError::x_content(why)));
                    }
                }
            }
            ("template" | "format", _) => return Err(wrong_type(TEMPLATE, k, v)),
            _ => return Err(unknown_field(TEMPLATE, k, &["template", "format"])),
        }
    }
    let text = text.ok_or_else(|| EsError::illegal("Required [template]"))?;
    Ok(json!({"template": text, "format": format}))
}

/// The script in a template is one that can run.
fn check_script(srv: &Server, text: &str) -> EsResult<()> {
    const WHAT: &str = "script";
    let text = if text.trim().is_empty() { "null" } else { text };
    let script: J = crate::jsonin::from_str(text).map_err(|e| EsError::x_content(e.to_string()))?;
    let Some(o) = script.as_object() else {
        let found = match &script {
            J::Null => "null",
            v => token_name(v),
        };
        return Err(EsError::x_content(format!(
            "[{WHAT}] Expected START_OBJECT but was: {found}"
        )));
    };
    let (mut inline, mut stored): (Option<String>, Option<&str>) = (None, None);
    for (k, v) in o {
        match (k.as_str(), v) {
            ("source" | "id", _) if inline.is_some() || stored.is_some() => {
                let why = "must only use one of [source, id] when specifying a script";
                return Err(field_failed(WHAT, k, EsError::illegal(why)));
            }
            ("source", J::String(s)) => inline = Some(s.clone()),
            // (a template may be given as the body itself)
            ("source", J::Object(_)) => inline = Some(v.to_string()),
            ("id", J::String(s)) => stored = Some(s),
            ("lang", J::String(_)) | ("params" | "options", J::Object(_)) => {}
            ("source" | "id" | "lang" | "params" | "options", _) => return Err(wrong_type(WHAT, k, v)),
            _ => return Err(unknown_field(WHAT, k, &["source", "id", "lang", "params", "options"])),
        }
    }
    if let Some(options) = o.get("options").and_then(J::as_object) {
        let others: Vec<String> = options
            .iter()
            .filter(|(k, _)| *k != "content_type")
            .map(|(k, v)| format!("{k}={}", v.as_str().map_or_else(|| v.to_string(), String::from)))
            .collect();
        if !others.is_empty() {
            let others = others.join(", ");
            return Err(EsError::illegal(format!(
                "illegal compiler options [{{{others}}}] specified"
            )));
        }
    }
    let script = match (inline, stored) {
        (Some(s), _) => s,
        (None, Some(_)) if o.contains_key("lang") => {
            return Err(EsError::illegal("illegally specified <lang> for a stored script"))
        }
        (None, Some(id)) => match srv.meta_doc("scripts", id) {
            Some(s) if s["lang"] == "mustache" => s["source"].as_str().unwrap_or_default().to_string(),
            Some(_) => {
                return Err(EsError::unsupported(format!(
                    "the stored script [{id}], which is no template, in a role mapping"
                )))
            }
            None => {
                let why = format!("unable to find script [{id}] in cluster state");
                let e = EsError::new(404, "resource_not_found_exception", why.clone());
                let why = format!("org.elasticsearch.ResourceNotFoundException: {why}");
                return Err(because(400, "illegal_argument_exception", why, e, false));
            }
        },
        (None, None) => {
            return Err(EsError::illegal(
                "must specify either [source] for an inline script or [id] for a stored script",
            ))
        }
    };
    crate::mustache::check_inline(&script).map_err(|mut e| {
        if e.typ != "script_exception" {
            return e;
        }
        let of = [
            ("script_stack".to_string(), json!([])),
            ("script".into(), script.into()),
            ("lang".into(), "mustache".into()),
        ];
        e.extra.splice(0..0, of);
        let why = format!("org.elasticsearch.script.ScriptException: {}", e.reason);
        because(400, "illegal_argument_exception", why, e, false)
    })
}

// ---- mappings

const MAPPING: &str = "role-mapping";

/// An error of the mapping as a whole, told as one of its text.
fn unread(e: EsError) -> EsError {
    if e.reason.starts_with("not supported") {
        return e;
    }
    let why = e.reason.clone();
    because(400, "parsing_exception", why, e, false)
}

/// The mapping `name` of a request, as it is kept.
fn read(name: &str, body: &J) -> EsResult<J> {
    const KNOWN: [&str; 5] = ["roles", "role_templates", "rules", "enabled", "metadata"];
    let o = match body {
        J::Object(o) => o,
        J::Null => return Err(EsError::new(400, "parse_exception", "request body is required")),
        v => {
            let found = token_name(v);
            return Err(unread(EsError::x_content(format!(
                "[{MAPPING}] Expected START_OBJECT but was: {found}"
            ))));
        }
    };
    let mut kept = Map::new();
    for (k, v) in o {
        let field = k.as_str();
        // (`None`: of a kind the field is not)
        let of: Option<EsResult<J>> = match (field, v) {
            ("roles", _) => texts(v).map(|t| t.map(J::from)),
            ("role_templates", J::Array(a)) => Some(a.iter().map(template).collect::<EsResult<Vec<J>>>().map(J::from)),
            ("role_templates", J::Object(_)) => Some(template(v).map(|t| json!([t]))),
            ("rules", J::Object(_)) => Some(rule(name, v, false, 0)),
            ("enabled", J::Bool(_)) => Some(Ok(v.clone())),
            ("enabled", J::String(s)) => Some(match s.as_str() {
                "true" => Ok(true.into()),
                "false" => Ok(false.into()),
                _ => Err(EsError::illegal(format!(
                    "Failed to parse value [{s}] as only [true] or [false] are allowed."
                ))),
            }),
            ("metadata", J::Object(_)) => Some(Ok(v.clone())),
            _ if KNOWN.contains(&field) => None,
            _ => return Err(unread(unknown_field(MAPPING, field, &KNOWN))),
        };
        let of = match of {
            None => return Err(unread(wrong_type(MAPPING, field, v))),
            Some(Err(e)) if e.reason.starts_with("not supported") => return Err(e),
            Some(of) => of.map_err(|e| unread(field_failed(MAPPING, field, e)))?,
        };
        kept.insert(k.clone(), of);
    }
    let has = |k: &str| kept.contains_key(k);
    let missing = match () {
        _ if !has("roles") && !has("role_templates") => Some("roles"),
        _ => ["rules", "enabled"].into_iter().find(|k| !has(k)),
    };
    if let Some(k) = missing {
        let why = format!("failed to parse role-mapping [{name}]. missing field [{k}]");
        return Err(unread(EsError::new(400, "illegal_state_exception", why)));
    }
    Ok(J::Object(kept))
}

/// What can be read and is not taken.
fn check(srv: &Server, name: &str, m: &J) -> EsResult<()> {
    let some = |k: &str| m[k].as_array().is_some_and(|a| !a.is_empty());
    let mut wrong: Vec<String> = Vec::new();
    match (some("roles"), some("role_templates")) {
        (false, false) => wrong.push("role-mapping roles or role-templates are missing".into()),
        (true, true) => wrong.push("role-mapping cannot have both roles and role-templates".into()),
        _ => {}
    }
    let keys = || m["metadata"].as_object().into_iter().flat_map(|o| o.keys());
    if keys().any(|k| k == "_read_only") {
        wrong.push(
            "metadata contains [_read_only] flag. You cannot create or update role-mappings with a read-only flag"
                .into(),
        );
    } else if keys().any(|k| k.starts_with('_')) {
        wrong.push("metadata keys may not start with [_]".into());
    }
    if !wrong.is_empty() {
        return Err(together(&wrong));
    }
    if name.ends_with(OF_OPERATORS) {
        return Err(EsError::illegal(format!(
            "Invalid mapping name [{name}]. [{OF_OPERATORS}] is not an allowed suffix"
        )));
    }
    for t in m["role_templates"].as_array().into_iter().flatten() {
        check_script(srv, t["template"].as_str().unwrap_or_default())?;
    }
    Ok(())
}

/// `PUT _security/role_mapping/{name}`.
pub(crate) fn put(srv: &Server, req: &Request, name: &str) -> EsResult<J> {
    let m = read(name, &body_json(req)?)?;
    check(srv, name, &m)?;
    srv.masters_know(6, "a role mapping")?;
    let which = if m["role_templates"].as_array().is_some_and(|a| !a.is_empty()) {
        "role_templates"
    } else {
        "roles"
    };
    let kept = json!({
        "enabled": m["enabled"], which: m[which], "rules": m["rules"],
        "metadata": m.get("metadata").cloned().unwrap_or_else(|| json!({})),
    });
    let created = std::cell::Cell::new(false);
    changed(srv, SECTION, name, |old| {
        created.set(old.is_none());
        Ok(Some(kept.clone()))
    })?;
    Ok(json!({"role_mapping": {"created": created.get()}}))
}

/// `GET _security/role_mapping[/{names}]`: the mappings that are there. A list with no name in it asks for all.
pub(crate) fn get(srv: &Server, names: Option<&str>) -> (u16, J) {
    let asked: Vec<&str> = names
        .into_iter()
        .flat_map(|n| n.split(','))
        .filter(|n| !n.is_empty())
        .collect();
    let found: Map<String, J> = match asked.is_empty() {
        true => srv.meta(SECTION).into_iter().map(|(n, m)| (n, (*m).clone())).collect(),
        false => {
            let of = |n: &&str| Some((n.to_string(), (*srv.meta_doc(SECTION, n)?).clone()));
            asked.iter().filter_map(of).collect()
        }
    };
    let status = if found.is_empty() && !asked.is_empty() {
        404
    } else {
        200
    };
    (status, J::Object(found))
}

/// `DELETE _security/role_mapping/{name}`: whether there was one.
pub(crate) fn delete(srv: &Server, name: &str) -> EsResult<bool> {
    srv.meta_delete(SECTION, name)
}
