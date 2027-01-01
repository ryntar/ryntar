//! Mustache templates of searches, as Elasticsearch runs them: `{{name}}` (escaped for a JSON string), `{{{name}}}` and
//! `{{&name}}` (as it is), sections, inverted sections, comments, and the functions `toJson`, `join` and `url`.
use crate::api::{body_json, Server};
use crate::error::{EsError, EsResult};
use crate::http::Request;
use serde_json::{json, Map, Value as J};

const MAX_DEPTH: usize = 64;
/// the longest text a template may give
const MAX_OUTPUT: usize = 16 << 20;
/// The parts of a template that are run, those of a section once for each item, and the items they print.
const MAX_STEPS: usize = 5_000_000;

/// How the value of `{{name}}` is put into the text: for a JSON string, as it is, or for a form.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Escape {
    Json,
    Plain,
    Url,
}

#[derive(Debug)]
enum Part<'t> {
    Text(&'t str),
    Value {
        name: &'t str,
        escape: bool,
    },
    Section {
        name: &'t str,
        inverted: bool,
        body: Vec<Part<'t>>,
    },
}

fn invalid(why: String) -> EsError {
    let why = format!("{why} @[query-template:1]");
    let mut e = EsError::new(400, "script_exception", why.clone());
    e.extra
        .push(("caused_by".into(), json!({"type": "mustache_exception", "reason": why})));
    e
}

/// The parts of a whole template; an error names it.
fn parts_of(template: &str) -> EsResult<Vec<Part<'_>>> {
    let (parts, _) = parse(template, None, 0).map_err(|mut e| {
        if e.typ == "script_exception" {
            let of = [
                ("script_stack", json!([])),
                ("script", crate::util::shortened(template).into()),
                ("lang", json!("mustache")),
            ];
            e.extra.splice(0..0, of.map(|(k, v)| (k.to_string(), v)));
        }
        e
    })?;
    Ok(parts)
}

/// Parses up to the end of the section `open` (or of the text) and returns the rest.
fn parse<'t>(mut text: &'t str, open: Option<&str>, depth: usize) -> EsResult<(Vec<Part<'t>>, &'t str)> {
    if depth > MAX_DEPTH {
        return Err(invalid("sections are nested too deeply".into()));
    }
    let mut parts = Vec::new();
    loop {
        let Some(at) = text.find("{{") else {
            if let Some(name) = open {
                return Err(invalid(format!("Failed to close '{name}' tag")));
            }
            if !text.is_empty() {
                parts.push(Part::Text(text));
            }
            return Ok((parts, ""));
        };
        // (`{"a":{{{b}}}}`: the braces before a tag are text, the tag has at most three)
        if at > 0 {
            parts.push(Part::Text(&text[..at]));
        }
        let raw = text[at..].starts_with("{{{");
        let (skip, end) = if raw { (3, "}}}") } else { (2, "}}") };
        let inner = &text[at + skip..];
        let close = inner
            .find(end)
            .ok_or_else(|| invalid("Improperly closed variable".into()))?;
        let tag = inner[..close].trim();
        text = &inner[close + end.len()..];
        if raw {
            parts.push(Part::Value {
                name: tag,
                escape: false,
            });
            continue;
        }
        if tag.is_empty() {
            return Err(invalid("Empty mustache".into()));
        }
        let name = tag.get(1..).unwrap_or("").trim();
        match tag.as_bytes().first() {
            Some(b'!') => {}
            Some(b'&') => parts.push(Part::Value { name, escape: false }),
            Some(b'#' | b'^') => {
                let (body, rest) = parse(text, Some(name), depth + 1)?;
                parts.push(Part::Section {
                    name,
                    inverted: tag.starts_with('^'),
                    body,
                });
                text = rest;
            }
            Some(b'/') => {
                // (`{{/join}}` closes `{{#join delimiter='-'}}` too)
                let first = |s: &str| s.split_whitespace().next().unwrap_or("").to_string();
                return match open {
                    Some(o) if first(o) == first(name) => Ok((parts, text)),
                    _ => Err(invalid(format!("Unexpected close of '{name}'"))),
                };
            }
            Some(b'>' | b'=') => return Err(EsError::unsupported("partials and other delimiters in templates")),
            _ => parts.push(Part::Value {
                name: tag,
                escape: true,
            }),
        }
    }
}

/// The value a name stands for: the innermost scope that has it as it is written, or all of its parts but the last.
/// A list has its `size` beside its values.
fn lookup<'v>(scopes: &[&'v J], name: &str, left: &mut Budget) -> EsResult<Option<std::borrow::Cow<'v, J>>> {
    use std::borrow::Cow;
    if name == "." {
        return Ok(scopes.last().copied().map(Cow::Borrowed));
    }
    // (each may be asked)
    left.steps(scopes.len())?;
    let step = |v: &'v J, part: &str| match v {
        J::Object(o) => o.get(part),
        J::Array(a) => part.parse::<usize>().ok().and_then(|i| a.get(i)),
        _ => None,
    };
    let (path, last) = match name.rsplit_once('.') {
        Some((path, last)) => (Some(path), last),
        None => (None, name),
    };
    let end = |v: &'v J, part: &str| match v {
        J::Array(a) if part == "size" => Some(Cow::Owned(J::from(a.len()))),
        v => step(v, part).map(Cow::Borrowed),
    };
    for s in scopes.iter().rev() {
        if let Some(v) = s.as_object().and_then(|o| o.get(name)) {
            return Ok(Some(Cow::Borrowed(v)));
        }
        match path {
            None => {
                if let Some(v) = end(s, last) {
                    return Ok(Some(v));
                }
            }
            Some(path) => {
                if let Some(v) = path.split('.').try_fold(*s, step) {
                    return Ok(end(v, last));
                }
            }
        }
    }
    Ok(None)
}

/// A value as text, as Java prints it.
pub fn text_of(v: &J) -> String {
    match v {
        J::Null => String::new(),
        other => part_of(other),
    }
}

/// As [`text_of`], for a value in a list or a map.
fn part_of(v: &J) -> String {
    match v {
        J::Null => "null".into(),
        J::String(s) => s.clone(),
        J::Array(a) => format!("[{}]", a.iter().map(part_of).collect::<Vec<_>>().join(", ")),
        J::Object(o) => {
            let l: Vec<String> = o.iter().map(|(k, v)| format!("{k}={}", part_of(v))).collect();
            format!("{{{}}}", l.join(", "))
        }
        J::Number(n) if n.is_f64() => crate::util_fmt::java_double_string(n.as_f64().unwrap_or(0.0)),
        other => other.to_string(),
    }
}

/// A variable as text: a list is there as the map of its positions, as in Elasticsearch.
fn variable(v: &J) -> String {
    match v {
        J::Array(a) => {
            let l: Vec<String> = a
                .iter()
                .enumerate()
                .map(|(i, v)| format!("{i}={}", part_of(v)))
                .collect();
            format!("{{{}}}", l.join(", "))
        }
        other => text_of(other),
    }
}

/// How many values print with `v`, and pieces of its text.
fn weight(v: &J) -> usize {
    match v {
        J::Array(a) => 1 + a.iter().map(weight).sum::<usize>(),
        J::Object(o) => 1 + o.iter().map(|(k, v)| 1 + k.len() / 64 + weight(v)).sum::<usize>(),
        J::String(s) => 1 + s.len() / 64,
        _ => 1,
    }
}

/// The least bytes `v` prints.
fn least(v: &J) -> usize {
    match v {
        J::Array(a) => 2 + a.iter().map(least).sum::<usize>(),
        J::Object(o) => 2 + o.iter().map(|(k, v)| k.len() + least(v)).sum::<usize>(),
        J::String(s) => s.len(),
        _ => 0,
    }
}

/// What one rendering may still take, whatever sections it is in: the text of a section inside a function is made
/// beside that of the sections around it.
struct Budget {
    steps: usize,
    bytes: usize,
    /// the longest text it may give
    most: usize,
    escape: Escape,
}

impl Budget {
    fn steps(&mut self, n: usize) -> EsResult<()> {
        crate::util::paced(n);
        self.steps = self.steps.checked_sub(n).ok_or_else(too_often)?;
        Ok(())
    }

    /// `n` bytes of text about to be made.
    fn text(&mut self, n: usize) -> EsResult<()> {
        crate::memgov::made(n, "<template>");
        self.bytes = self.bytes.checked_sub(n).ok_or_else(too_long)?;
        Ok(())
    }

    /// `v` is about to be printed: as it is, and into the text around it.
    fn value(&mut self, v: &J) -> EsResult<()> {
        self.steps(weight(v))?;
        self.text(2 * least(v))
    }
}

fn too_often() -> EsError {
    EsError::illegal("the sections of a template repeat too often")
}

fn too_long() -> EsError {
    EsError::illegal("the text of a template is too long")
}

/// Text in a URL, as `java.net.URLEncoder` writes it.
fn url_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => out.push(b as char),
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// The bytes [`url_encode`] gives.
fn encoded_len(text: &str) -> usize {
    let plain = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'*' | b'_' | b' ');
    text.bytes().map(|b| if plain(b) { 1 } else { 3 }).sum()
}

fn json_escape(out: &mut String, s: &str, left: &mut Budget) -> EsResult<()> {
    // (a control character prints as six)
    left.text(
        s.bytes()
            .map(|b| match b {
                0..0x20 => 12,
                b'"' | b'\\' => 4,
                _ => 2,
            })
            .sum(),
    )?;
    let quoted = J::from(s).to_string();
    out.push_str(&quoted[1..quoted.len() - 1]);
    Ok(())
}

fn truthy(v: Option<&J>) -> bool {
    match v {
        None | Some(J::Null) | Some(J::Bool(false)) => false,
        Some(J::Array(a)) => !a.is_empty(),
        Some(J::String(s)) => !s.is_empty(),
        Some(_) => true,
    }
}

fn run(parts: &[Part], scopes: &mut Vec<&J>, out: &mut String, left: &mut Budget) -> EsResult<()> {
    // (lists in lists over the same list multiply, and may print nothing)
    left.steps(1 + parts.len())?;
    for p in parts {
        if out.len() > left.most {
            return Err(too_long());
        }
        match p {
            Part::Text(t) => {
                left.text(t.len())?;
                out.push_str(t)
            }
            Part::Value { name, escape } => {
                left.steps(name.len() / 64)?;
                if let Some(v) = lookup(scopes, name, left)?.as_deref() {
                    left.value(v)?;
                    let text = variable(v);
                    match left.escape {
                        Escape::Json if *escape => json_escape(out, &text, left)?,
                        Escape::Url if *escape => {
                            left.text(encoded_len(&text))?;
                            out.push_str(&url_encode(&text));
                        }
                        _ => out.push_str(&text),
                    }
                }
            }
            Part::Section { name, inverted, body } => {
                // (the name is read again each time)
                left.steps(name.len() / 64)?;
                let mut words = name.splitn(2, char::is_whitespace);
                let function = words.next().unwrap_or("");
                if !*inverted && matches!(function, "toJson" | "join" | "url") {
                    call(function, words.next().unwrap_or("").trim(), body, scopes, out, left)?;
                    continue;
                }
                let v = match lookup(scopes, name, left)? {
                    Some(std::borrow::Cow::Borrowed(v)) => Some(v),
                    // (the size of a list)
                    Some(std::borrow::Cow::Owned(n)) => {
                        if !*inverted {
                            left.steps(scopes.len())?;
                            let mut inside = scopes.clone();
                            inside.push(&n);
                            run(body, &mut inside, out, left)?;
                        }
                        continue;
                    }
                    None => None,
                };
                if *inverted {
                    if !truthy(v) {
                        run(body, scopes, out, left)?;
                    }
                    continue;
                }
                match v {
                    Some(J::Array(a)) => {
                        for x in a {
                            scopes.push(x);
                            let r = run(body, scopes, out, left);
                            scopes.pop();
                            r?;
                        }
                    }
                    v if truthy(v) => {
                        scopes.push(v.unwrap_or(&J::Null));
                        let r = run(body, scopes, out, left);
                        scopes.pop();
                        r?;
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

/// `{{#toJson}}name{{/toJson}}`, `{{#join}}name{{/join}}` (with `delimiter='..'`), `{{#url}}..{{/url}}`.
fn call(
    function: &str,
    options: &str,
    body: &[Part],
    scopes: &mut Vec<&J>,
    out: &mut String,
    left: &mut Budget,
) -> EsResult<()> {
    if function == "url" {
        let mut text = String::new();
        run(body, scopes, &mut text, left)?;
        // (one inside another triples the text each time; the last value of the inner one is not looked at yet)
        if text.len() > left.most {
            return Err(too_long());
        }
        left.text(2 * encoded_len(&text))?;
        out.push_str(&url_encode(&text));
        if out.len() > left.most {
            return Err(too_long());
        }
        return Ok(());
    }
    let name = match body {
        [Part::Text(t)] => {
            left.steps(t.len() / 64)?;
            *t
        }
        _ => {
            return Err(invalid(format!(
                "Mustache function [{function}] must contain one and only one identifier"
            )))
        }
    };
    let v = lookup(scopes, name, left)?;
    let v = v.as_deref();
    if let Some(v) = v {
        left.value(v)?;
    }
    if function == "toJson" {
        if let Some(v) = v {
            // (a string is put in as it is, without quotes or escapes)
            match v {
                J::String(s) => out.push_str(s),
                other => {
                    // (a character may print as six)
                    let text = other.to_string();
                    left.text(2 * text.len())?;
                    out.push_str(&text)
                }
            }
        }
        return Ok(());
    }
    let delimiter = match options {
        "" => ",",
        o => o
            .strip_prefix("delimiter='")
            .and_then(|d| d.strip_suffix('\''))
            .ok_or_else(|| invalid(format!("Mustache function [join] has unknown options [{o}]")))?,
    };
    match v {
        Some(J::Array(a)) => {
            left.text(delimiter.len().saturating_mul(a.len()))?;
            let text = a.iter().map(text_of).collect::<Vec<_>>().join(delimiter);
            json_escape(out, &text, left)
        }
        // (what is no list stays as it is written)
        _ => {
            left.text(name.len())?;
            out.push_str(name);
            Ok(())
        }
    }
}

/// `script.max_size_in_bytes`: a tag of four bytes makes a part of fifty.
const MAX_SOURCE: usize = 65_535;

fn fits(template: &str, kind: &str) -> EsResult<()> {
    if template.len() > MAX_SOURCE {
        return Err(EsError::illegal(format!(
            "exceeded max allowed {kind} script size in bytes [{MAX_SOURCE}] with size [{}] for a template",
            template.len()
        )));
    }
    Ok(())
}

/// Whether the text is a template.
pub fn check(template: &str) -> EsResult<()> {
    fits(template, "stored")?;
    parts_of(template).map(|_| ())
}

/// As [`check`], for a template that is not stored on its own.
pub fn check_inline(template: &str) -> EsResult<()> {
    fits(template, "inline")?;
    parts_of(template).map(|_| ())
}

/// The text a template gives with these parameters.
pub fn render(template: &str, params: &J) -> EsResult<String> {
    render_in(template, vec![params], Escape::Json, MAX_OUTPUT)
}

/// The text of a template, of at most `most` bytes. A name is looked for in the last of `scopes` first.
pub fn render_in(template: &str, mut scopes: Vec<&J>, escape: Escape, most: usize) -> EsResult<String> {
    fits(template, "inline")?;
    let parts = parts_of(template)?;
    let mut out = String::with_capacity(template.len());
    let mut left = Budget {
        steps: MAX_STEPS,
        // (a value is there as text and escaped, and in the output, which grows by doubling)
        bytes: 5 * most,
        most,
        escape,
    };
    run(&parts, &mut scopes, &mut out, &mut left)?;
    if out.len() > most {
        return Err(too_long());
    }
    Ok(out)
}

/// A template is a string, or an object with tags in its strings.
pub(crate) fn text_of_source(source: &J) -> String {
    match source {
        J::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// The source of a stored template.
pub(crate) fn stored(srv: &Server, id: &str) -> EsResult<J> {
    let script = srv.meta_doc("scripts", id);
    let source = script
        .as_ref()
        .filter(|s| s["lang"] == "mustache")
        .and_then(|s| s.get("source"));
    source.cloned().ok_or_else(|| {
        let why = format!("unable to find script [{id}] in cluster state");
        EsError::new(404, "resource_not_found_exception", why)
    })
}

/// The search body a template (a string, or the body itself with tags in its strings) gives.
pub fn render_body(source: &J, params: &J) -> EsResult<J> {
    let text = render(&text_of_source(source), params)?;
    // (as the body of any other search is read: with the memory it takes, whatever the text is)
    crate::memgov::stoppable(|| crate::jsonin::from_str(&text)).map_err(|e| {
        EsError::x_content(format!(
            "[{}:{}] the rendered template is not JSON: {e}",
            e.line(),
            e.column()
        ))
    })
}

/// The body of a request with `source` or `id` (of a stored script) and `params`.
fn body_of(srv: &Server, body: &J, id: Option<&str>) -> EsResult<J> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("a request body is required"))?;
    if let Some(k) = o
        .keys()
        .find(|k| !matches!(k.as_str(), "source" | "id" | "params" | "explain" | "profile"))
    {
        return Err(EsError::x_content(format!("[{{pos}}] [search_template] unknown field [{k}]")).at_value(k));
    }
    let none = J::Object(Map::new());
    let params = o.get("params").unwrap_or(&none);
    if !params.is_object() {
        let token = crate::query::token_name(params);
        let why = format!("[{{pos}}] [search_template] params doesn't support values of type: {token}");
        return Err(EsError::x_content(why).at_value("params"));
    }
    for k in ["explain", "profile"] {
        let flag = |v: &J| v.is_boolean() || matches!(v.as_str(), Some("true" | "false"));
        if let Some(v) = o.get(k).filter(|v| !flag(v)) {
            let why = match v {
                J::String(_) => format!("[{{pos}}] [search_template] failed to parse field [{k}]"),
                v => format!(
                    "[{{pos}}] [search_template] {k} doesn't support values of type: {}",
                    crate::query::token_name(v)
                ),
            };
            return Err(EsError::x_content(why).at_value(k));
        }
    }
    match (id.or_else(|| o.get("id").and_then(|i| i.as_str())), o.get("source")) {
        (Some(id), _) => {
            render_body(&stored(srv, id)?, params)
        }
        (None, Some(source)) => render_body(source, params),
        (None, None) => Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: template is missing;2: template's script type is missing;",
        )),
    }
}

/// Refuses a body of `_msearch/template` that is none.
pub(crate) fn check_request(body: &[u8]) -> EsResult<()> {
    use crate::bodyin::{token, Body, Fault};
    const NAME: &str = "search_template";
    let text = String::from_utf8_lossy(body);
    let b = Body(&text);
    let whole = b.object(NAME).map_err(crate::bodyin::refused)?;
    let (mut named, mut empty) = (false, false);
    let read = b.each(NAME, whole, |k, v| match (k, token(v)) {
        ("id", "VALUE_STRING") => {
            named = true;
            Ok(())
        }
        ("source", "VALUE_STRING" | "START_OBJECT") => {
            named = true;
            empty = v == "\"\"";
            Ok(())
        }
        ("params", "START_OBJECT") | ("explain" | "profile", "VALUE_BOOLEAN") => Ok(()),
        ("explain" | "profile", "VALUE_STRING") => b.flag(v).map(|_| ()),
        ("id" | "source" | "params" | "explain" | "profile", _) => Err(Fault::Type),
        _ => Err(Fault::Unknown),
    });
    read.map_err(|e| crate::bodyin::refused(e.1))?;
    if !named {
        return Err(EsError::illegal("Malformed search template"));
    }
    if empty {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: template is missing;",
        ));
    }
    Ok(())
}

/// The search that a body of `_msearch/template` stands for.
pub(crate) fn search_text(srv: &Server, body: &[u8]) -> EsResult<Vec<u8>> {
    let body: J = crate::jsonin::from_slice(body).map_err(|e| EsError::x_content(e.to_string()))?;
    let none = J::Object(Map::new());
    let params = body.get("params").unwrap_or(&none);
    let source = match (body.get("id").and_then(J::as_str), body.get("source")) {
        (Some(id), _) => stored(srv, id)?,
        (None, source) => source.cloned().unwrap_or(J::Null),
    };
    let mut text = render(&text_of_source(&source), params)?;
    let more: Vec<(&str, &J)> = ["explain", "profile"]
        .into_iter()
        .filter_map(|k| Some((k, body.get(k)?)))
        .collect();
    if !more.is_empty() {
        // (a rendered text that is no object is refused as the body of a search)
        if let Ok(J::Object(mut o)) = crate::memgov::stoppable(|| crate::jsonin::from_str(&text)) {
            o.extend(more.iter().map(|(k, v)| (k.to_string(), (*v).clone())));
            text = J::Object(o).to_string();
        }
    }
    if text.is_empty() {
        text.push(' ');
    }
    Ok(text.into_bytes())
}

/// `POST /_render/template[/{id}]`.
pub fn render_api(srv: &Server, req: &Request, id: Option<&str>) -> EsResult<J> {
    Ok(json!({"template_output": body_of(srv, &body_json(req)?, id)?}))
}

/// The search a `_search/template` request stands for.
pub fn search_request(srv: &Server, req: &Request) -> EsResult<Request> {
    let mut r = req.clone();
    let given = body_json(req)?;
    let mut made = body_of(srv, &given, None)?;
    // (options of the request, which the template does not have)
    for k in ["explain", "profile"] {
        if let (Some(v), Some(b)) = (given.get(k), made.as_object_mut()) {
            b.insert(k.into(), v.clone());
        }
    }
    r.body = made.to_string().into_bytes();
    // (from the segments, as the router reads them: a path that kept its `template` would be rendered again, without end)
    let mut segments = req.segments();
    if segments.pop().as_deref() != Some("template") {
        return Err(EsError::illegal("not a search template request"));
    }
    r.path = segments
        .iter()
        .fold(String::new(), |p, s| p + "/" + &crate::util::url_encode(s));
    Ok(r)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sections_over_one_list_do_not_run_for_ever() {
        let p = json!({"a": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]});
        let t = |n: usize| format!("{}x{}", "{{#a}}".repeat(n), "{{/a}}".repeat(n));
        assert_eq!(render(&t(4), &p).unwrap().len(), 10_000);
        let two = json!({"a": vec![1; 20_000], "b": vec![""; 20_000]});
        assert!(render("{{#a}}{{#join delimiter=''}}b{{/join}}{{/a}}", &two).is_err());
        let urls = format!(
            "{}{}{}",
            "{{#url}}".repeat(60),
            "{{{s}}}".repeat(16),
            "{{/url}}".repeat(60)
        );
        assert!(render(&urls, &json!({"s": "!".repeat(1_000_000)})).is_err());
        let quiet = t(20).replace('x', "{{missing}}");
        assert!(render(&quiet, &p).is_err());
    }

    #[test]
    fn templates_are_rendered() {
        let p = json!({"q": "a \"b\"", "n": 3, "l": ["x", "y"], "o": {"k": [1, 2]}, "off": false, "e": [],
                       "rows": [{"v": 1}, {"v": 2, "last": true}]});
        let r = |t: &str| render(t, &p).unwrap();
        assert_eq!(r(r#"{"a":"{{q}}","n":{{n}}}"#), r#"{"a":"a \"b\"","n":3}"#);
        assert_eq!(r("{{{q}}}|{{&q}}|{{missing}}|{{! note }}"), "a \"b\"|a \"b\"||");
        assert_eq!(
            r("{{#toJson}}l{{/toJson}} {{#toJson}}o{{/toJson}}"),
            r#"["x","y"] {"k":[1,2]}"#
        );
        assert_eq!(
            r("{{#join}}l{{/join}} {{#join delimiter='-'}}l{{/join delimiter='-'}}"),
            "x,y x-y"
        );
        assert_eq!(r("{{#url}}a b/{{n}}{{/url}}"), "a+b%2F3");
        assert_eq!(r("{{#rows}}{{v}}{{^last}},{{/last}}{{/rows}}"), "1,2");
        assert_eq!(
            r("{{#off}}x{{/off}}{{^off}}y{{/off}}{{^e}}z{{/e}}{{#l}}{{.}}{{/l}}"),
            "yzxy"
        );
        assert_eq!(r("{{o.k.1}} {{l.size}} {{l}} {{o}}"), "2 2 {0=x, 1=y} {k=[1, 2]}");
        for bad in ["{{#a}}x", "{{/a}}", "{{#a}}{{/b}}", "{{x"] {
            assert!(render(bad, &p).is_err(), "{bad}");
        }
    }
}
