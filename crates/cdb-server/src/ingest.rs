//! Ingest pipelines: documents are transformed by a list of processors before they are indexed.
//!
//! A document in a pipeline is `{"_index", "_id", "_source": {...}, "_ingest": {"timestamp"}}`. Processors
//! address fields of `_source` by dotted path (`a.b`); `_index`, `_id`, `_routing` and `_ingest.*` are the
//! metadata. Values may be templates (`{{field}}`).
use crate::api::{body_json, ok, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use serde_json::{json, Map, Value as J};

/// Nested `pipeline` processors a document may go through.
const MAX_PIPELINE_DEPTH: usize = 10;

fn bad(reason: impl Into<String>) -> EsError {
    EsError::new(400, "parse_exception", reason.into())
}

fn failed(reason: impl Into<String>) -> EsError {
    // (it may quote a field of the document, of any length: see [`crate::error::KeptErrors`])
    EsError::illegal(reason.into())
}

/// What became of a document.
pub enum Ingested {
    /// no pipeline applies
    Unchanged,
    Doc {
        index: String,
        id: Option<String>,
        source: Vec<u8>,
    },
    /// a `drop` processor removed the document
    Dropped,
}

// ---------------------------------------------------------------------------------------------------------
// fields of a document

const METADATA: [&str; 6] = ["_index", "_id", "_routing", "_version", "_version_type", "_ingest"];

/// Splits a path into the object it starts from (`_source`, or the document itself for metadata) and the
/// keys below it.
fn locate(path: &str) -> (bool, Vec<&str>) {
    let path = path
        .strip_prefix("_source.")
        .or_else(|| path.strip_prefix("ctx."))
        .unwrap_or(path);
    let parts: Vec<&str> = path.split('.').collect();
    (METADATA.contains(&parts[0]), parts)
}

fn get<'a>(doc: &'a J, path: &str) -> Option<&'a J> {
    let (meta, parts) = locate(path);
    let mut cur = if meta { doc } else { &doc["_source"] };
    for p in parts {
        cur = match cur {
            J::Object(o) => o.get(p)?,
            J::Array(a) => a.get(p.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

/// The most levels a path or a value of a document may have: what is deeper could not be read again.
const MAX_LEVELS: usize = 100;

fn set(doc: &mut J, path: &str, value: J) -> EsResult<()> {
    let (meta, parts) = locate(path);
    let inner = if value.is_object() || value.is_array() {
        crate::util::depth(&value)
    } else {
        0
    };
    if parts.len() + inner > MAX_LEVELS {
        return Err(failed(format!(
            "the field [{}...] would be nested deeper than [{MAX_LEVELS}] levels",
            path.chars().take(100).collect::<String>()
        )));
    }
    let mut cur = if meta { doc } else { &mut doc["_source"] };
    for (i, p) in parts.iter().enumerate() {
        let last = i + 1 == parts.len();
        match cur {
            J::Object(o) => {
                if last {
                    o.insert((*p).to_string(), value);
                    return Ok(());
                }
                let next = o.entry((*p).to_string()).or_insert_with(|| json!({}));
                if next.is_null() {
                    *next = json!({});
                }
                cur = next;
            }
            J::Array(a) => {
                let idx: usize = p.parse().map_err(|_| {
                    failed(format!(
                        "[{p}] is not an integer, cannot be used as an index as part of path [{path}]"
                    ))
                })?;
                let len = a.len();
                let slot = a.get_mut(idx).ok_or_else(|| {
                    failed(format!(
                        "[{idx}] is out of bounds for array with length [{len}] as part of path [{path}]"
                    ))
                })?;
                if last {
                    *slot = value;
                    return Ok(());
                }
                cur = slot;
            }
            other => {
                return Err(failed(format!(
                    "cannot set [{p}] with parent object of type [{}] as part of path [{path}]",
                    type_name(other)
                )))
            }
        }
    }
    Ok(())
}

fn remove(doc: &mut J, path: &str) -> Option<J> {
    let (meta, parts) = locate(path);
    let mut cur = if meta { doc } else { &mut doc["_source"] };
    for p in &parts[..parts.len() - 1] {
        cur = match cur {
            J::Object(o) => o.get_mut(*p)?,
            J::Array(a) => a.get_mut(p.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    match cur {
        J::Object(o) => o.shift_remove(parts[parts.len() - 1]),
        _ => None,
    }
}

fn type_name(v: &J) -> &'static str {
    match v {
        J::Null => "null",
        J::Bool(_) => "java.lang.Boolean",
        J::Number(n) if n.is_f64() => "java.lang.Double",
        J::Number(_) => "java.lang.Integer",
        J::String(_) => "java.lang.String",
        J::Array(_) => "java.util.ArrayList",
        J::Object(_) => "java.util.HashMap",
    }
}

/// Before a processor makes `more` bytes of a text or list that has `now`: values multiply (a separator for each
/// element, a replacement for each match), so each part is counted before it is made.
fn grows(now: usize, more: usize) {
    if now.saturating_add(more) > MAX_RENDERED {
        crate::memgov::raise(failed(format!(
            "a processor makes a value of more than the limit of [{MAX_RENDERED}] bytes"
        )));
    }
    crate::memgov::made(more.saturating_add(32), "<ingest>");
    // (a text that grows is copied into one twice as large from time to time)
    let new = now + more;
    if new > 1 << 20 && new.next_power_of_two() != now.next_power_of_two() {
        crate::memgov::take(2 * new, "<ingest>");
    }
}

fn text(v: &J) -> String {
    crate::memgov::made(crate::util::json_heap(v), "<ingest>");
    match v {
        J::String(s) => s.clone(),
        J::Null => String::new(),
        other => other.to_string(),
    }
}

/// The longest text a template or another processor may make: as long as a request may be.
const MAX_RENDERED: usize = 100 << 20;

/// A template: `{{field}}` and `{{{field}}}` are replaced by the field's value.
fn render(template: &str, doc: &J) -> String {
    if !template.contains("{{") {
        return template.to_string();
    }
    crate::memgov::made(template.len(), "<ingest>");
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find("{{") {
        out.push_str(&rest[..start]);
        let triple = rest[start..].starts_with("{{{");
        let (open, close) = if triple { (3, "}}}") } else { (2, "}}") };
        match rest[start + open..].find(close) {
            Some(end) => {
                let name = rest[start + open..start + open + end].trim();
                if let Some(v) = get(doc, name) {
                    let v = text(v);
                    grows(out.len(), v.len());
                    out.push_str(&v);
                }
                rest = &rest[start + open + end + close.len()..];
            }
            None => {
                out.push_str(&rest[start..]);
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out
}

/// A configured value: strings are templates, the rest is taken as it is.
fn render_value(v: &J, doc: &J) -> J {
    match v {
        J::String(s) => J::String(render(s, doc)),
        J::Array(a) => J::Array(a.iter().map(|x| render_value(x, doc)).collect()),
        J::Object(o) => J::Object(
            o.iter()
                .map(|(k, x)| {
                    crate::memgov::made(k.len() + 128, "<ingest>");
                    (k.clone(), render_value(x, doc))
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

// ---------------------------------------------------------------------------------------------------------
// processors

enum Step {
    Next,
    Drop,
    /// a `terminate` processor: no further processor runs
    Terminate,
    /// a `reroute` processor: `_index` names the new target; the calling pipelines stop as well
    Reroute,
}

struct Cx<'a> {
    srv: &'a Server,
    depth: usize,
    /// lists of processors inside one another now, those of called pipelines included
    nested: &'a std::cell::Cell<usize>,
    /// processors this document (of a simulation: the request) went through
    ran: &'a std::cell::Cell<usize>,
    /// when its time is over
    until: std::time::Instant,
}

/// The time a document (of a simulation: the request) may take in its pipelines. Nothing of what they do takes that
/// long but on purpose, or by mistake.
const MAX_TIME: std::time::Duration = std::time::Duration::from_secs(if cfg!(test) { 3 } else { 30 });

/// An error once the time of [`Cx::until`] is over.
fn on_time(until: std::time::Instant) -> EsResult<()> {
    if std::time::Instant::now() < until {
        return Ok(());
    }
    let mut e = bad(format!(
        "the document took more than [{}s] in its pipelines",
        MAX_TIME.as_secs()
    ));
    e.typ = OUT_OF_TIME.into();
    Err(e)
}

/// The type of the error of [`on_time`]: no `ignore_failure` or `on_failure` goes on after it.
const OUT_OF_TIME: &str = "timeout_exception";

/// More processors for one document are refused: `foreach` in `foreach` multiplies the lengths of lists.
const MAX_RUN: usize = 5_000_000;

/// More lists of processors inside one another than this are refused: each takes room on the stack.
const MAX_NESTED_LISTS: usize = 100;

fn opt_str<'a>(cfg: &'a J, key: &str) -> Option<&'a str> {
    cfg.get(key).and_then(|x| x.as_str())
}

fn need_str<'a>(kind: &str, cfg: &'a J, key: &str) -> EsResult<&'a str> {
    opt_str(cfg, key).ok_or_else(|| bad(format!("[{key}] required property is missing")).with_processor(kind))
}

fn flag(cfg: &J, key: &str, default: bool) -> bool {
    cfg.get(key).and_then(|x| x.as_bool()).unwrap_or(default)
}

trait Tagged {
    fn with_processor(self, kind: &str) -> Self;
}

impl Tagged for EsError {
    fn with_processor(mut self, kind: &str) -> Self {
        self.extra.push(("processor_type".into(), J::String(kind.into())));
        self
    }
}

/// The value of a field a processor reads; `None` when it is absent and that is acceptable.
fn read<'a>(doc: &'a J, field: &str, ignore_missing: bool) -> EsResult<Option<&'a J>> {
    match get(doc, field) {
        Some(J::Null) | None if ignore_missing => Ok(None),
        Some(J::Null) => Err(failed(format!("field [{field}] is null, cannot process it."))),
        None => Err(missing_field(doc, field)),
        // (what a processor reads it copies, once at least)
        Some(v) => {
            crate::memgov::made(crate::util::json_heap(v), "<ingest>");
            Ok(Some(v))
        }
    }
}

/// `IngestDocument`'s error for a path that is not there: it names the first part of the path that is
/// missing.
fn missing_field(doc: &J, path: &str) -> EsError {
    let (meta, parts) = locate(path);
    let mut cur = if meta { doc } else { &doc["_source"] };
    for p in parts {
        cur = match cur {
            J::Object(o) => match o.get(p) {
                Some(v) => v,
                None => return failed(format!("field [{p}] not present as part of path [{path}]")),
            },
            J::Array(a) => match p.parse::<usize>() {
                Err(_) => {
                    return failed(format!(
                        "[{p}] is not an integer, cannot be used as an index as part of path [{path}]"
                    ))
                }
                Ok(i) => match a.get(i) {
                    Some(v) => v,
                    None => {
                        return failed(format!(
                            "[{i}] is out of bounds for array with length [{}] as part of path [{path}]",
                            a.len()
                        ))
                    }
                },
            },
            other => {
                return failed(format!(
                    "cannot resolve [{p}] from object of type [{}] as part of path [{path}]",
                    java_type(other)
                ))
            }
        };
    }
    failed(format!("field [{path}] not present as part of path [{path}]"))
}

/// Applies `f` to a string field (or to each string of an array), writing to `target_field`.
fn map_string(doc: &mut J, cfg: &J, kind: &str, f: impl Fn(&str) -> EsResult<J>) -> EsResult<()> {
    let field = need_str(kind, cfg, "field")?;
    let Some(v) = read(doc, field, flag(cfg, "ignore_missing", false))? else {
        return Ok(());
    };
    let one = |x: &J| -> EsResult<J> {
        match x {
            J::String(s) => f(s),
            other => Err(failed(format!(
                "field [{field}] of type [{}] cannot be cast to [java.lang.String]",
                type_name(other)
            ))),
        }
    };
    let out = match v {
        J::Array(a) => J::Array(a.iter().map(one).collect::<EsResult<_>>()?),
        other => one(other)?,
    };
    set(doc, opt_str(cfg, "target_field").unwrap_or(field), out)
}

/// A replacement string of Java's `Matcher.replaceAll` in the syntax of the regex crate: `$1` and `${name}`
/// are groups (a group number takes digits only), a backslash makes the next character literal.
fn java_replacement(java: &str) -> String {
    let mut out = String::with_capacity(java.len() + 8);
    let mut chars = java.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some('$') => out.push_str("$$"),
                Some(other) => out.push(other),
                None => {}
            },
            '$' if chars.peek().is_some_and(|d| d.is_ascii_digit()) => {
                out.push_str("${");
                while let Some(d) = chars.next_if(|d| d.is_ascii_digit()) {
                    out.push(d);
                }
                out.push('}');
            }
            '$' if chars.peek() == Some(&'{') => out.push('$'),
            '$' => out.push_str("$$"),
            other => out.push(other),
        }
    }
    out
}

type Regexes = crate::util::Compiled<cdb_common::sync::Arc<crate::util::Groups>>;
static REGEXES: cdb_common::sync::LazyLock<cdb_common::sync::Mutex<Regexes>> =
    cdb_common::sync::LazyLock::new(Default::default);

/// Forgets compiled expressions, for the governor (which does not wait for them); about how many bytes.
pub fn shrink_regexes(bytes: usize) -> usize {
    REGEXES.try_lock().map_or(0, |mut c| c.shrink(bytes))
}

/// Compiles a processor regex once and reuses it across documents (bounded cache).
pub(crate) fn cached_regex(pattern: &str) -> Result<cdb_common::sync::Arc<crate::util::Groups>, regex::Error> {
    use cdb_common::sync::Arc;
    let cache = &*REGEXES;
    if let Some(re) = cache.lock().ok().and_then(|c| c.get(pattern)) {
        return Ok(re);
    }
    let re = Arc::new(crate::util::Groups::new(pattern)?);
    let bytes = re.bytes;
    if let Ok(mut c) = cache.lock() {
        c.insert(pattern.to_string(), re.clone(), bytes);
    }
    Ok(re)
}

fn convert(v: &J, to: &str, field: &str) -> EsResult<J> {
    let fail = || failed(format!("unable to convert [{}] to {to}", text(v)));
    let s = text(v);
    Ok(match to {
        // (Java's `parseInt` and `parseLong` of the text, and `decode` of hexadecimal)
        "integer" | "long" => {
            let (minus, hex) = match s.strip_prefix('-') {
                Some(r) => ("-", r.strip_prefix("0x")),
                None => ("", s.strip_prefix("0x")),
            };
            let n = match hex {
                Some(h) if !h.starts_with(['+', '-']) => i64::from_str_radix(&format!("{minus}{h}"), 16),
                _ => s.parse::<i64>(),
            };
            let n = n.map_err(|_| fail())?;
            if to == "integer" && i32::try_from(n).is_err() {
                return Err(fail());
            }
            J::from(n)
        }
        "float" | "double" => match v {
            J::Number(n) => serde_json::Number::from_f64(n.as_f64().unwrap_or(0.0))
                .map(J::Number)
                .unwrap_or(J::Null),
            _ => serde_json::Number::from_f64(s.trim().parse::<f64>().map_err(|_| fail())?)
                .map(J::Number)
                .ok_or_else(fail)?,
        },
        "boolean" => match s.to_ascii_lowercase().as_str() {
            "true" => J::Bool(true),
            "false" => J::Bool(false),
            _ => {
                return Err(failed(format!(
                    "[{s}] is not a boolean value, cannot convert to boolean"
                )))
            }
        },
        "string" => J::String(s),
        "auto" => {
            if let Ok(i) = s.trim().parse::<i64>() {
                J::from(i)
            } else if let Ok(f) = s.trim().parse::<f64>() {
                serde_json::Number::from_f64(f).map(J::Number).unwrap_or(J::String(s))
            } else if s == "true" || s == "false" {
                J::Bool(s == "true")
            } else {
                J::String(s)
            }
        }
        // an address is checked and left as it is written
        "ip" => {
            if s.parse::<std::net::IpAddr>().is_err() {
                return Err(failed(format!("'{s}' is not an IP string literal.")));
            }
            v.clone()
        }
        other => {
            return Err(bad(format!(
                "[type] type [{other}] not supported, cannot convert field [{field}].",
            )))
        }
    })
}

/// `{{field}}`-less dissect: `%{a} %{b}` with literal delimiters; `%{}` and `%{?name}` skip, `%{+name}` appends.
fn dissect(pattern: &str, input: &str, sep: &str) -> EsResult<Vec<(String, String)>> {
    // split the pattern into literals and keys
    let mut parts: Vec<(String, Option<String>)> = Vec::new();
    let mut rest = pattern;
    while !rest.is_empty() {
        match rest.find("%{") {
            Some(0) => {
                let end = rest
                    .find('}')
                    .ok_or_else(|| bad("Unable to parse pattern: missing [}]"))?;
                parts.push((String::new(), Some(rest[2..end].to_string())));
                rest = &rest[end + 1..];
            }
            Some(i) => {
                parts.push((rest[..i].to_string(), None));
                rest = &rest[i..];
            }
            None => {
                parts.push((rest.to_string(), None));
                rest = "";
            }
        }
    }
    let mut out: Vec<(String, String)> = Vec::new();
    let mut pos = 0usize;
    let mismatch = || {
        EsError::new(
            400,
            "find_match",
            format!("Unable to find match for dissect pattern: {pattern} against source: {input}"),
        )
    };
    let mut i = 0;
    while i < parts.len() {
        match &parts[i] {
            (lit, None) => {
                if !input[pos..].starts_with(lit.as_str()) {
                    return Err(mismatch());
                }
                pos += lit.len();
            }
            (_, Some(key)) => {
                // the value runs up to the next literal (or to the end)
                let next_lit = parts[i + 1..]
                    .iter()
                    .find_map(|p| p.1.is_none().then_some(p.0.as_str()));
                let end = match (next_lit, parts.get(i + 1)) {
                    (Some(lit), Some((_, None))) => pos + input[pos..].find(lit).ok_or_else(mismatch)?,
                    (_, Some((_, Some(_)))) => {
                        return Err(bad("Unable to parse pattern: two keys need a delimiter between them"))
                    }
                    _ => input.len(),
                };
                let value = &input[pos..end];
                pos = end;
                let key = key.trim_end_matches("->");
                if let Some(name) = key.strip_prefix('+') {
                    match out.iter_mut().find(|(k, _)| k == name) {
                        Some((_, v)) => {
                            v.push_str(sep);
                            v.push_str(value);
                        }
                        None => out.push((name.to_string(), value.to_string())),
                    }
                } else if !key.is_empty() && !key.starts_with('?') {
                    out.push((key.to_string(), value.to_string()));
                }
                // `->` swallows repeated delimiters after the value
                if parts[i].1.as_deref().is_some_and(|k| k.ends_with("->")) {
                    if let Some(lit) = next_lit.filter(|l| !l.is_empty()) {
                        while input[pos..].starts_with(lit) && input[pos + lit.len()..].starts_with(lit) {
                            pos += lit.len();
                        }
                    }
                }
            }
        }
        i += 1;
    }
    if pos != input.len() {
        return Err(mismatch());
    }
    Ok(out)
}

/// The condition of a processor (`if`): a Painless expression over the document.
fn condition(src: &str, doc: &J) -> EsResult<bool> {
    let program = crate::painless::compile(src)?;
    // ctx is the source with the metadata next to its fields, as in an ingest script
    let mut ctx = doc["_source"].as_object().cloned().unwrap_or_default();
    for k in METADATA {
        if let Some(v) = doc.get(k) {
            ctx.insert(k.to_string(), v.clone());
        }
    }
    match program
        .run(vec![("ctx", crate::painless::V::from_json(&J::Object(ctx)))])?
        .to_json()
    {
        J::Bool(b) => Ok(b),
        other => Err(failed(format!("[if] must return a boolean, got [{other}]"))),
    }
}

fn run_processors(list: &[J], doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    let n = cx.nested.get();
    if n >= MAX_NESTED_LISTS {
        return Err(bad(format!(
            "processors are nested deeper than the limit of [{MAX_NESTED_LISTS}]"
        )));
    }
    struct Back<'a>(&'a std::cell::Cell<usize>, usize);
    impl Drop for Back<'_> {
        fn drop(&mut self) {
            self.0.set(self.1);
        }
    }
    let _back = Back(cx.nested, n);
    cx.nested.set(n + 1);
    run_list(list, doc, cx)
}

/// The document took more memory than there is: that is no failure of a processor, and no handler of one goes on with
/// the document, half changed as it is.
fn out_of_memory(e: &EsError) -> bool {
    e.typ == "circuit_breaking_exception"
}

fn run_list(list: &[J], doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    for p in list {
        cx.ran.set(cx.ran.get() + 1);
        if cx.ran.get() > MAX_RUN {
            return Err(bad(format!(
                "the document went through more than [{MAX_RUN}] processors"
            )));
        }
        on_time(cx.until)?;
        // (a processor may double what the one before made)
        crate::memgov::check_search("<ingest>")?;
        let (kind, cfg) = p
            .as_object()
            .and_then(|o| o.iter().next())
            .ok_or_else(|| bad("a processor must be an object with one key"))?;
        if let Some(cond) = opt_str(cfg, "if") {
            if !condition(cond, doc)? {
                continue;
            }
        }
        match crate::api::guarded_reading(|| run_one(kind, cfg, doc, cx)) {
            Ok(Step::Drop) => return Ok(Step::Drop),
            Ok(Step::Terminate) => return Ok(Step::Terminate),
            Ok(Step::Reroute) => return Ok(Step::Reroute),
            Ok(Step::Next) => {}
            Err(e) if out_of_memory(&e) || e.typ == OUT_OF_TIME => return Err(e),
            Err(e) => {
                if flag(cfg, "ignore_failure", false) {
                    continue;
                }
                match cfg.get("on_failure").and_then(|x| x.as_array()) {
                    Some(handlers) => {
                        let _ = set(doc, "_ingest.on_failure_message", J::String(e.reason));
                        let _ = set(doc, "_ingest.on_failure_processor_type", J::String(kind.clone()));
                        if let Some(tag) = opt_str(cfg, "tag") {
                            let _ = set(doc, "_ingest.on_failure_processor_tag", J::String(tag.into()));
                        }
                        match run_processors(handlers, doc, cx)? {
                            Step::Next => {}
                            stop => return Ok(stop),
                        }
                    }
                    None => return Err(e),
                }
            }
        }
    }
    Ok(Step::Next)
}

fn run_one(kind: &str, cfg: &J, doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    let ignore_missing = flag(cfg, "ignore_missing", false);
    match kind {
        "set" => {
            let field = render(need_str(kind, cfg, "field")?, doc);
            let value = match (cfg.get("value"), opt_str(cfg, "copy_from")) {
                (Some(v), None) => render_value(v, doc),
                (None, Some(from)) => match get(doc, from) {
                    Some(v) => {
                        crate::memgov::made(crate::util::json_heap(v), "<ingest>");
                        v.clone()
                    }
                    None if flag(cfg, "ignore_empty_value", false) => J::Null,
                    None => return Err(missing_field(doc, from)),
                },
                _ => return Err(bad("[value] required property is missing")),
            };
            if !flag(cfg, "override", true) && get(doc, &field).is_some_and(|v| !v.is_null()) {
                return Ok(Step::Next);
            }
            // only a value that was computed can come out empty: a template or a copied field
            let computed = cfg.get("copy_from").is_some()
                || cfg
                    .get("value")
                    .and_then(|v| v.as_str())
                    .is_some_and(|v| v.contains("{{"));
            if computed && flag(cfg, "ignore_empty_value", false) && (value.is_null() || value.as_str() == Some("")) {
                return Ok(Step::Next);
            }
            set(doc, &field, value)?;
        }
        "remove" => {
            if let Some(keep) = cfg.get("keep") {
                let keep: Vec<String> = match keep {
                    J::String(s) => vec![s.clone()],
                    J::Array(a) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
                    _ => vec![],
                };
                if let Some(src) = doc["_source"].as_object_mut() {
                    // fields are removed by path, and a key with a dot in it is not reachable as one
                    src.retain(|k, _| {
                        k.contains('.') || keep.iter().any(|f| f == k || f.starts_with(&format!("{k}.")))
                    });
                }
                return Ok(Step::Next);
            }
            let fields: Vec<String> = match cfg.get("field") {
                Some(J::String(s)) => vec![s.clone()],
                Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
                _ => return Err(bad("[field] required property is missing")),
            };
            for f in fields {
                let f = render(&f, doc);
                if remove(doc, &f).is_none() && !ignore_missing {
                    return Err(missing_field(doc, &f));
                }
            }
        }
        "rename" => {
            let (from, to) = (
                render(need_str(kind, cfg, "field")?, doc),
                render(need_str(kind, cfg, "target_field")?, doc),
            );
            if get(doc, &from).is_none() {
                if ignore_missing {
                    return Ok(Step::Next);
                }
                return Err(failed(format!("field [{from}] doesn't exist")));
            }
            if get(doc, &to).is_some() && !flag(cfg, "override", false) {
                return Err(failed(format!("field [{to}] already exists")));
            }
            let v = remove(doc, &from).unwrap_or(J::Null);
            set(doc, &to, v)?;
        }
        "convert" => {
            let field = need_str(kind, cfg, "field")?;
            let to = need_str(kind, cfg, "type")?;
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let out = match v {
                J::Array(a) => J::Array(a.iter().map(|x| convert(x, to, field)).collect::<EsResult<_>>()?),
                other => convert(other, to, field)?,
            };
            set(doc, opt_str(cfg, "target_field").unwrap_or(field), out)?;
        }
        "lowercase" => map_string(doc, cfg, kind, |s| Ok(J::String(s.to_lowercase())))?,
        "uppercase" => map_string(doc, cfg, kind, |s| Ok(J::String(s.to_uppercase())))?,
        "trim" => map_string(doc, cfg, kind, |s| Ok(J::String(s.trim().to_string())))?,
        "urldecode" => map_string(doc, cfg, kind, |s| {
            let mut out = Vec::with_capacity(s.len());
            let b = s.as_bytes();
            let mut i = 0;
            while i < b.len() {
                match b[i] {
                    b'%' if i + 3 <= b.len() => match std::str::from_utf8(&b[i + 1..i + 3])
                        .map_err(|_| ())
                        .and_then(|h| u8::from_str_radix(h, 16).map_err(|_| ()))
                    {
                        Ok(v) => {
                            out.push(v);
                            i += 2;
                        }
                        Err(_) => out.push(b'%'),
                    },
                    b'+' => out.push(b' '),
                    c => out.push(c),
                }
                i += 1;
            }
            Ok(J::String(String::from_utf8_lossy(&out).into_owned()))
        })?,
        "html_strip" => map_string(doc, cfg, kind, |s| {
            let mut out = String::with_capacity(s.len());
            let mut in_tag = false;
            for c in s.chars() {
                match c {
                    '<' => in_tag = true,
                    '>' if in_tag => in_tag = false,
                    c if !in_tag => out.push(c),
                    _ => {}
                }
            }
            Ok(J::String(out))
        })?,
        "bytes" => map_string(doc, cfg, kind, |s| {
            let t = s.trim().to_ascii_lowercase();
            let split = t.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(t.len());
            let n: f64 = t[..split].trim().parse().map_err(|_| {
                failed(format!(
                    "failed to parse setting [{s}] with value [{s}] as a size in bytes"
                ))
            })?;
            let mult = match t[split..].trim() {
                "" | "b" => 1.0,
                "k" | "kb" => 1024.0,
                "m" | "mb" => 1024.0 * 1024.0,
                "g" | "gb" => 1024.0 * 1024.0 * 1024.0,
                "t" | "tb" => 1024.0f64.powi(4),
                "p" | "pb" => 1024.0f64.powi(5),
                other => return Err(failed(format!("failed to parse [{s}]: unknown unit [{other}]"))),
            };
            let bytes = n * mult;
            if !bytes.is_finite() || bytes < 0.0 || bytes >= i64::MAX as f64 {
                return Err(failed(format!(
                    "failed to parse setting [{s}] with value [{s}] as a size in bytes"
                )));
            }
            Ok(J::from(bytes as i64))
        })?,
        "gsub" => {
            let re = cached_regex(need_str(kind, cfg, "pattern")?)
                .map_err(|e| bad(format!("[pattern] Invalid regex pattern. {e}")))?;
            let replacement = java_replacement(need_str(kind, cfg, "replacement")?);
            let re = re.get();
            // (without a group in it the replacement is text, and the groups need not be found)
            let plain = (!replacement.contains('$')).then_some(replacement.as_str());
            map_string(doc, cfg, kind, |s| {
                let mut out = String::new();
                let mut at = 0;
                let mut add = |from: usize, to: usize, with: &str| {
                    grows(out.len(), from - at + with.len());
                    out.push_str(&s[at..from]);
                    out.push_str(with);
                    at = to;
                };
                match plain {
                    Some(with) => re.find_iter(s).for_each(|m| add(m.start(), m.end(), with)),
                    None => {
                        for c in re.captures_iter(s) {
                            let Some(m) = c.get(0) else { continue };
                            // (a group may be named in it any number of times)
                            let widest = c.iter().flatten().map(|g| g.len()).max().unwrap_or(0);
                            let groups = replacement.bytes().filter(|b| *b == b'$').count();
                            grows(0, replacement.len() + widest.saturating_mul(groups));
                            let mut with = String::new();
                            c.expand(&replacement, &mut with);
                            add(m.start(), m.end(), &with);
                        }
                    }
                }
                add(s.len(), s.len(), "");
                Ok(J::String(out))
            })?
        }
        "split" => {
            let re = cached_regex(need_str(kind, cfg, "separator")?)
                .map_err(|e| bad(format!("[separator] Invalid regex pattern. {e}")))?;
            let re = re.get();
            let keep_trailing = flag(cfg, "preserve_trailing", false);
            map_string(doc, cfg, kind, |s| {
                let mut parts: Vec<&str> = Vec::new();
                for p in re.split(s) {
                    // (its place here, then a value of its own)
                    crate::memgov::made(p.len() + 128, "<ingest>");
                    parts.push(p);
                }
                if !keep_trailing {
                    while parts.last() == Some(&"") && parts.len() > 1 {
                        parts.pop();
                    }
                }
                Ok(J::Array(parts.into_iter().map(|p| J::String(p.to_string())).collect()))
            })?
        }
        "join" => {
            let field = need_str(kind, cfg, "field")?;
            let sep = need_str(kind, cfg, "separator")?;
            let v = get(doc, field).ok_or_else(|| missing_field(doc, field))?;
            let a = v.as_array().ok_or_else(|| {
                failed(format!(
                    "field [{field}] of type [{}] cannot be cast to [java.util.List]",
                    type_name(v)
                ))
            })?;
            let mut joined = String::new();
            for (i, x) in a.iter().enumerate() {
                let x = text(x);
                grows(joined.len(), sep.len() + x.len());
                if i > 0 {
                    joined.push_str(sep);
                }
                joined.push_str(&x);
            }
            set(doc, opt_str(cfg, "target_field").unwrap_or(field), J::String(joined))?;
        }
        "append" => {
            let field = render(need_str(kind, cfg, "field")?, doc);
            let value = render_value(
                cfg.get("value")
                    .ok_or_else(|| bad("[value] required property is missing"))?,
                doc,
            );
            let add: Vec<J> = match value {
                J::Array(a) => a,
                other => vec![other],
            };
            let there = get(doc, &field).map_or(0, crate::util::json_heap);
            crate::memgov::made(there, "<ingest>");
            let mut list = match get(doc, &field) {
                None => {
                    // a path through a value that is not an object cannot be appended to
                    let e = missing_field(doc, &field);
                    if e.reason.starts_with("cannot resolve") {
                        return Err(e);
                    }
                    Vec::new()
                }
                Some(J::Null) => Vec::new(),
                Some(J::Array(a)) => a.clone(),
                Some(other) => vec![other.clone()],
            };
            let allow_duplicates = flag(cfg, "allow_duplicates", true);
            for v in add {
                if !allow_duplicates {
                    on_time(cx.until)?;
                }
                if allow_duplicates || !list.contains(&v) {
                    list.push(v);
                }
            }
            set(doc, &field, J::Array(list))?;
        }
        "date" => {
            let field = need_str(kind, cfg, "field")?;
            let formats: Vec<&str> = cfg
                .get("formats")
                .and_then(|x| x.as_array())
                .ok_or_else(|| bad("[formats] required property is missing"))?
                .iter()
                .filter_map(|x| x.as_str())
                .collect();
            let v = get(doc, field).cloned().ok_or_else(|| missing_field(doc, field))?;
            let zone = match opt_str(cfg, "timezone") {
                Some(z) => crate::tz::Zone::parse(z).ok_or_else(|| failed(format!("unknown time-zone ID: {z}")))?,
                None => crate::tz::Zone::UTC,
            };
            let parsed = parse_date_value(&v, &formats, &zone);
            let ms = parsed.ok_or_else(|| failed(format!("unable to parse date [{}]", text(&v))))?;
            let out_format = opt_str(cfg, "output_format");
            let rendered =
                crate::datemath::format_date(Some(out_format.unwrap_or("yyyy-MM-dd'T'HH:mm:ss.SSSXXX")), ms, &zone);
            set(
                doc,
                opt_str(cfg, "target_field").unwrap_or("@timestamp"),
                J::String(rendered),
            )?;
        }
        "script" => {
            let def = cx.srv.script_def(cfg)?;
            let (program, params) = crate::painless::parse(&def)?;
            // ctx: the source fields with the metadata next to them
            let mut ctx = doc["_source"].as_object().cloned().unwrap_or_default();
            for k in METADATA {
                if let Some(v) = doc.get(k) {
                    ctx.insert(k.to_string(), v.clone());
                }
            }
            let ctx = crate::painless::V::from_json(&J::Object(ctx));
            program.run(vec![
                ("ctx", ctx.clone()),
                ("params", crate::painless::V::from_json(&params)),
            ])?;
            let J::Object(mut after) = ctx.to_json() else {
                return Err(failed("ctx must stay an object"));
            };
            for k in METADATA {
                match after.shift_remove(k) {
                    Some(v) => doc[k] = v,
                    None => {
                        if let Some(o) = doc.as_object_mut() {
                            o.shift_remove(k);
                        }
                    }
                }
            }
            doc["_source"] = J::Object(after);
        }
        "drop" => return Ok(Step::Drop),
        "terminate" => return Ok(Step::Terminate),
        "reroute" => {
            reroute(cfg, doc)?;
            return Ok(Step::Reroute);
        }
        "fail" => {
            let message = render(need_str(kind, cfg, "message")?, doc);
            return Err(EsError::new(500, "fail_processor_exception", message));
        }
        "pipeline" => {
            let name = render(need_str(kind, cfg, "name")?, doc);
            if cx.depth >= MAX_PIPELINE_DEPTH {
                return Err(failed(format!(
                    "Max pipeline depth [{MAX_PIPELINE_DEPTH}] exceeded when calling pipeline [{name}]"
                )));
            }
            match cx.srv.meta_doc("pipelines", &name) {
                Some(p) => {
                    let inner = Cx {
                        nested: cx.nested,
                        ran: cx.ran,
                        until: cx.until,
                        srv: cx.srv,
                        depth: cx.depth + 1,
                    };
                    // a `terminate` ends the called pipeline only
                    return match run_pipeline(&p, doc, &inner)? {
                        Step::Terminate => Ok(Step::Next),
                        step => Ok(step),
                    };
                }
                None if flag(cfg, "ignore_missing_pipeline", false) => {}
                None => {
                    return Err(EsError::new(
                        500,
                        "illegal_state_exception",
                        format!("Pipeline processor configured for non-existent pipeline [{name}]"),
                    ))
                }
            }
        }
        "foreach" => {
            let field = need_str(kind, cfg, "field")?;
            let inner = cfg
                .get("processor")
                .ok_or_else(|| bad("[processor] required property is missing"))?;
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let items = v.as_array().cloned().ok_or_else(|| {
                failed(format!(
                    "field [{field}] of type [{}] cannot be cast to [java.util.List]",
                    type_name(v)
                ))
            })?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                set(doc, "_ingest._value", item)?;
                match run_processors(std::slice::from_ref(inner), doc, cx)? {
                    step @ (Step::Terminate | Step::Reroute) => {
                        // the field keeps its items; `_ingest._value` is left empty, as ES leaves it
                        set(doc, "_ingest._value", J::Null)?;
                        return Ok(step);
                    }
                    Step::Drop => return Ok(Step::Drop),
                    Step::Next => {}
                }
                out.push(get(doc, "_ingest._value").cloned().unwrap_or(J::Null));
            }
            remove(doc, "_ingest._value");
            set(doc, field, J::Array(out))?;
        }
        "json" => {
            let field = need_str(kind, cfg, "field")?;
            let Some(v) = read(doc, field, false)? else {
                return Ok(Step::Next);
            };
            let parsed: J = match v {
                J::String(s) => serde_json::from_str(s).map_err(|e| failed(format!("Unrecognized token: {e}")))?,
                other => other.clone(),
            };
            if flag(cfg, "add_to_root", false) {
                let o = parsed
                    .as_object()
                    .ok_or_else(|| failed("cannot add non-map fields to root of document"))?;
                for (k, x) in o {
                    set(doc, k, x.clone())?;
                }
            } else {
                set(doc, opt_str(cfg, "target_field").unwrap_or(field), parsed)?;
            }
        }
        "kv" => {
            let field = need_str(kind, cfg, "field")?;
            let (field_split, value_split) = (need_str(kind, cfg, "field_split")?, need_str(kind, cfg, "value_split")?);
            let fs = cached_regex(field_split).map_err(|e| bad(format!("[field_split] {e}")))?;
            let vs = cached_regex(value_split).map_err(|e| bad(format!("[value_split] {e}")))?;
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let s = text(v);
            let prefix = opt_str(cfg, "prefix").unwrap_or("");
            let target = opt_str(cfg, "target_field");
            let wanted = |k: &str| -> bool {
                let list = |key: &str| cfg.get(key).and_then(|x| x.as_array());
                list("include_keys").is_none_or(|a| a.iter().any(|x| x.as_str() == Some(k)))
                    && !list("exclude_keys").is_some_and(|a| a.iter().any(|x| x.as_str() == Some(k)))
            };
            let (fs, vs) = (fs.get(), vs.get());
            for pair in fs.split(&s) {
                let Some((k, val)) = vs.split_once(pair) else {
                    return Err(failed(format!(
                        "field [{field}] does not contain value_split [{value_split}]"
                    )));
                };
                if !wanted(k) {
                    continue;
                }
                let path = match target {
                    Some(t) => format!("{t}.{prefix}{k}"),
                    None => format!("{prefix}{k}"),
                };
                set(doc, &path, J::String(val.to_string()))?;
            }
        }
        "dissect" => {
            let field = need_str(kind, cfg, "field")?;
            let pattern = need_str(kind, cfg, "pattern")?;
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let s = text(v);
            for (k, val) in dissect(pattern, &s, opt_str(cfg, "append_separator").unwrap_or(""))? {
                set(doc, &k, J::String(val))?;
            }
        }
        "csv" => {
            let field = need_str(kind, cfg, "field")?;
            let targets: Vec<&str> = match cfg.get("target_fields") {
                Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str()).collect(),
                Some(J::String(s)) => vec![s.as_str()],
                _ => return Err(bad("[target_fields] required property is missing")),
            };
            let sep = opt_str(cfg, "separator").unwrap_or(",").chars().next().unwrap_or(',');
            let quote = opt_str(cfg, "quote").unwrap_or("\"").chars().next().unwrap_or('"');
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let s = text(v);
            let mut cells = Vec::new();
            let (mut cur, mut quoted) = (String::new(), false);
            let mut chars = s.chars().peekable();
            while let Some(c) = chars.next() {
                if c == quote {
                    if quoted && chars.peek() == Some(&quote) {
                        cur.push(quote);
                        chars.next();
                    } else {
                        quoted = !quoted;
                    }
                } else if c == sep && !quoted {
                    cells.push(std::mem::take(&mut cur));
                } else {
                    cur.push(c);
                }
            }
            cells.push(cur);
            let trim = flag(cfg, "trim", false);
            for (name, cell) in targets.iter().zip(cells) {
                let cell = if trim { cell.trim().to_string() } else { cell };
                if cell.is_empty() {
                    if let Some(e) = cfg.get("empty_value") {
                        set(doc, name, e.clone())?;
                    }
                } else {
                    set(doc, name, J::String(cell))?;
                }
            }
        }
        "dot_expander" => {
            let field = need_str(kind, cfg, "field")?;
            let fields: Vec<String> = if field == "*" {
                doc["_source"]
                    .as_object()
                    .map(|o| o.keys().filter(|k| k.contains('.')).cloned().collect())
                    .unwrap_or_default()
            } else {
                vec![field.to_string()]
            };
            for f in fields {
                if let Some(v) = doc["_source"].as_object_mut().and_then(|o| o.shift_remove(&f)) {
                    set(doc, &f, v)?;
                }
            }
        }
        "sort" => {
            let field = need_str(kind, cfg, "field")?;
            let desc = opt_str(cfg, "order") == Some("desc");
            let v = get(doc, field).ok_or_else(|| missing_field(doc, field))?;
            let mut a = v.as_array().cloned().ok_or_else(|| {
                failed(format!(
                    "field [{field}] of type [{}] cannot be cast to [java.util.List]",
                    type_name(v)
                ))
            })?;
            a.sort_by(|x, y| match (x.as_f64(), y.as_f64()) {
                (Some(p), Some(q)) => p.partial_cmp(&q).unwrap_or(std::cmp::Ordering::Equal),
                _ => (x.as_f64().is_some(), text(x)).cmp(&(y.as_f64().is_some(), text(y))),
            });
            if desc {
                a.reverse();
            }
            set(doc, opt_str(cfg, "target_field").unwrap_or(field), J::Array(a))?;
        }
        "grok" => {
            let field = need_str(kind, cfg, "field")?;
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let J::String(value) = v.clone() else {
                return Err(failed(format!(
                    "field [{field}] of type [{}] cannot be cast to [java.lang.String]",
                    type_name(v)
                )));
            };
            let custom = grok_definitions(cfg);
            let patterns = cfg
                .get("patterns")
                .and_then(|p| p.as_array())
                .cloned()
                .unwrap_or_default();
            let mut matched = None;
            for (i, p) in patterns.iter().enumerate() {
                let g = crate::grok::Grok::compile(p.as_str().unwrap_or_default(), &custom).map_err(failed)?;
                if let Some(caps) = g.captures(&value) {
                    matched = Some((i, caps));
                    break;
                }
            }
            let Some((i, caps)) = matched else {
                return Err(failed(format!(
                    "Provided Grok expressions do not match field value: [{value}]"
                )));
            };
            for (f, v) in caps {
                set(doc, &f, v)?;
            }
            if flag(cfg, "trace_match", false) && patterns.len() > 1 {
                set(doc, "_ingest._grok_match_index", J::String(i.to_string()))?;
            }
        }
        "uri_parts" => {
            let field = need_str(kind, cfg, "field")?;
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let original = text(v);
            let mut parts = uri_parts(&original).ok_or_else(|| failed(format!("unable to parse URI [{original}]")))?;
            if flag(cfg, "keep_original", true) {
                parts.insert("original".into(), J::String(original));
            }
            set(doc, opt_str(cfg, "target_field").unwrap_or("url"), J::Object(parts))?;
            if flag(cfg, "remove_if_successful", false) {
                remove(doc, field);
            }
        }
        "registered_domain" => {
            let field = need_str(kind, cfg, "field")?;
            let ignore = flag(cfg, "ignore_missing", true);
            let fqdn = match read(doc, field, ignore)? {
                None => None,
                Some(J::String(s)) => Some(s.clone()),
                Some(other) => {
                    return Err(failed(format!(
                        "field [{field}] of type [{}] cannot be cast to [java.lang.String]",
                        java_type(other)
                    )))
                }
            };
            let target = opt_str(cfg, "target_field").unwrap_or("");
            let prefix = if target.is_empty() {
                String::new()
            } else {
                format!("{target}.")
            };
            match fqdn.as_deref().and_then(registered_domain) {
                Some(parts) => {
                    for (k, v) in parts {
                        set(doc, &format!("{prefix}{k}"), J::String(v))?;
                    }
                }
                None if ignore => {}
                None => return Err(failed("unable to set domain information for document")),
            }
        }
        "date_index_name" => {
            let field = need_str(kind, cfg, "field")?;
            let rounding = need_str(kind, cfg, "date_rounding")?;
            let prefix = render(opt_str(cfg, "index_name_prefix").unwrap_or(""), doc);
            let name_format = render(opt_str(cfg, "index_name_format").unwrap_or("yyyy-MM-dd"), doc);
            let zone_text = opt_str(cfg, "timezone")
                .map(|z| render(z, doc))
                .unwrap_or_else(|| "UTC".into());
            let zone = crate::tz::Zone::parse(&zone_text)
                .ok_or_else(|| failed(format!("unknown time-zone ID: {zone_text}")))?;
            let formats: Vec<String> = match cfg.get("date_formats") {
                Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
                _ => vec!["yyyy-MM-dd'T'HH:mm:ss.SSSXX".to_string()],
            };
            let refs: Vec<&str> = formats.iter().map(String::as_str).collect();
            let v = get(doc, field).cloned().ok_or_else(|| missing_field(doc, field))?;
            let ms = parse_date_value(&v, &refs, &zone).ok_or_else(|| {
                let mut e = failed(format!("unable to parse date [{}]", text(&v)));
                let r = format!(
                    "failed to parse date field [{}] with format [{}]",
                    text(&v),
                    refs.last().unwrap_or(&"")
                );
                e.extra.push((
                    "caused_by".into(),
                    json!({"type": "illegal_argument_exception", "reason": r}),
                ));
                e
            })?;
            let date = crate::datemath::format_date(Some(&name_format), ms, &zone);
            doc["_index"] = J::String(format!(
                "<{prefix}{{{date}||/{rounding}{{{name_format}|{zone_text}}}}}>"
            ));
        }
        "network_direction" => {
            let ignore = flag(cfg, "ignore_missing", true);
            let name =
                |key: &str, default: &'static str| -> String { opt_str(cfg, key).unwrap_or(default).to_string() };
            let string = |f: &str| -> EsResult<Option<String>> {
                match get(doc, f) {
                    None if !ignore => Err(missing_field(doc, f)),
                    None | Some(J::Null) => Ok(None),
                    Some(J::String(s)) => Ok(Some(s.clone())),
                    Some(other) => Err(failed(format!(
                        "field [{f}] of type [{}] cannot be cast to [java.lang.String]",
                        java_type(other)
                    ))),
                }
            };
            let src = string(&name("source_ip", "source.ip"))?;
            let dst = string(&name("destination_ip", "destination.ip"))?;
            let networks: Option<Vec<String>> =
                match (cfg.get("internal_networks"), opt_str(cfg, "internal_networks_field")) {
                    (Some(J::Array(a)), _) => Some(a.iter().map(|x| render(&text(x), doc)).collect()),
                    (Some(J::String(one)), _) => Some(vec![render(one, doc)]),
                    (_, Some(f)) => match get(doc, f) {
                        None if !ignore => return Err(missing_field(doc, f)),
                        None | Some(J::Null) => None,
                        Some(J::Array(a)) => Some(a.iter().map(text).collect()),
                        Some(other) => {
                            return Err(failed(format!(
                                "field [{f}] of type [{}] cannot be cast to [java.util.List]",
                                java_type(other)
                            )))
                        }
                    },
                    _ => None,
                };
            let direction = match (src, dst, networks) {
                (Some(s), Some(d), Some(nets)) => {
                    let si = network_internal(&nets, &s)?;
                    let di = network_internal(&nets, &d)?;
                    Some(match (si, di) {
                        (true, true) => "internal",
                        (true, false) => "outbound",
                        (false, true) => "inbound",
                        (false, false) => "external",
                    })
                }
                _ => None,
            };
            match direction {
                Some(d) => set(doc, &name("target_field", "network.direction"), J::String(d.into()))?,
                None if ignore => {}
                None => return Err(failed("unable to calculate network direction from document")),
            }
        }
        "community_id" => {
            let ignore = flag(cfg, "ignore_missing", true);
            let name =
                |key: &str, default: &'static str| -> String { opt_str(cfg, key).unwrap_or(default).to_string() };
            // `IngestDocument.getFieldValue`: a missing field fails unless ignored; null is no value
            let field = |key: &str, default: &'static str, ignore: bool| -> EsResult<Option<J>> {
                let f = name(key, default);
                match get(doc, &f) {
                    None if !ignore => Err(missing_field(doc, &f)),
                    None | Some(J::Null) => Ok(None),
                    Some(v) => Ok(Some(v.clone())),
                }
            };
            let src = field("source_ip", "source.ip", ignore)?;
            let dst = field("destination_ip", "destination.ip", ignore)?;
            let iana = field("iana_number", "network.iana_number", true)?;
            let icmp_type = field("icmp_type", "icmp.type", true)?;
            let icmp_code = field("icmp_code", "icmp.code", true)?;
            let flow = match (src, dst) {
                (Some(s), Some(d)) => {
                    let as_str = |v: &J, key: &str, default: &'static str| -> EsResult<String> {
                        v.as_str().map(String::from).ok_or_else(|| {
                            failed(format!(
                                "field [{}] of type [{}] cannot be cast to [java.lang.String]",
                                name(key, default),
                                java_type(v)
                            ))
                        })
                    };
                    let transport = match iana {
                        Some(v) => Some(v),
                        None => field("transport", "network.transport", ignore)?,
                    };
                    match transport {
                        None => None,
                        Some(t) => Some(community_flow(
                            &as_str(&s, "source_ip", "source.ip")?,
                            &as_str(&d, "destination_ip", "destination.ip")?,
                            &t,
                            || field("source_port", "source.port", ignore),
                            || field("destination_port", "destination.port", ignore),
                            icmp_type.as_ref(),
                            icmp_code.as_ref(),
                        )?),
                    }
                }
                _ => None,
            };
            match flow {
                None if ignore => return Ok(Step::Next),
                None => return Err(failed("unable to construct flow from document")),
                Some(bytes) => {
                    let seed = cfg
                        .get("seed")
                        .and_then(|x| x.as_i64().or_else(|| x.as_str().and_then(|t| t.parse().ok())))
                        .unwrap_or(0) as u16;
                    let mut data = seed.to_be_bytes().to_vec();
                    data.extend_from_slice(&bytes);
                    use base64::Engine as _;
                    use sha2::Digest as _;
                    let id = format!(
                        "1:{}",
                        base64::engine::general_purpose::STANDARD.encode(sha1::Sha1::digest(&data))
                    );
                    set(doc, &name("target_field", "network.community_id"), J::String(id))?;
                }
            }
        }
        "fingerprint" => {
            let fields = fingerprint_fields(cfg)?;
            let method = opt_str(cfg, "method").unwrap_or("SHA-1");
            let mut buf: Vec<u8> = opt_str(cfg, "salt").unwrap_or("").as_bytes().to_vec();
            let mut stack: Vec<FpItem<'_>> = Vec::new();
            for f in fields.iter().rev() {
                match read(doc, f, true)? {
                    Some(v) if !v.is_null() => stack.push(FpItem::Value(v)),
                    _ if ignore_missing => {}
                    _ => return Err(failed(format!("missing field [{f}] when calculating fingerprint"))),
                }
            }
            while let Some(item) = stack.pop() {
                match item {
                    FpItem::Entry(k, v) => {
                        grows(buf.len(), k.len());
                        buf.push(0);
                        buf.extend_from_slice(k.as_bytes());
                        stack.push(FpItem::Value(v));
                    }
                    FpItem::Value(J::Array(a)) => stack.extend(a.iter().rev().map(FpItem::Value)),
                    FpItem::Value(J::Object(o)) => {
                        let mut e: Vec<(&String, &J)> = o.iter().collect();
                        e.sort_by(|a, b| java_cmp(a.0, b.0));
                        stack.extend(e.into_iter().rev().map(|(k, v)| FpItem::Entry(k, v)));
                    }
                    FpItem::Value(v) => {
                        grows(buf.len(), v.as_str().map_or(32, str::len));
                        buf.push(0);
                        fp_bytes(v, &mut buf);
                    }
                }
            }
            let digest = fp_digest(method, &buf)?;
            use base64::Engine as _;
            set(
                doc,
                opt_str(cfg, "target_field").unwrap_or("fingerprint"),
                J::String(base64::engine::general_purpose::STANDARD.encode(digest)),
            )?;
        }
        other => {
            return Err(bad(format!("No processor type exists with name [{other}]")));
        }
    }
    Ok(Step::Next)
}

/// The public suffix list as httpclient's `PublicSuffixMatcher` holds it: rule → whether it is a private one.
struct Psl {
    rules: std::collections::HashMap<String, bool>,
    exceptions: std::collections::HashMap<String, bool>,
}

fn psl() -> &'static Psl {
    static PSL: cdb_common::sync::OnceLock<Psl> = cdb_common::sync::OnceLock::new();
    PSL.get_or_init(|| {
        let mut p = Psl {
            rules: Default::default(),
            exceptions: Default::default(),
        };
        let mut private = false;
        for line in include_str!("../data/psl/public_suffix_list.dat").lines() {
            let line = line.trim();
            if line.contains("===BEGIN PRIVATE DOMAINS===") {
                private = true;
            }
            if line.is_empty() || line.starts_with("//") {
                continue;
            }
            let rule = line.split_whitespace().next().unwrap_or("");
            match rule.strip_prefix('!') {
                Some(e) => p.exceptions.insert(e.to_string(), private),
                None => p.rules.insert(rule.to_string(), private),
            };
        }
        p
    })
}

/// Java's `IDN.toUnicode`, leniently: a label it cannot decode stays as it is.
fn idn_unicode(s: &str) -> String {
    if !s.contains("xn--") {
        return s.to_string();
    }
    match idna::domain_to_unicode(s) {
        (u, Ok(())) => u,
        _ => s.to_string(),
    }
}

/// `PublicSuffixMatcher.getDomainRoot(domain)` (any type of rule): the registered domain of a host name.
/// A private rule (such as `github.io`) is itself the root; an ICANN one is the suffix below it.
fn domain_root(domain: &str) -> Option<String> {
    // (no rule is nearly as long, in either way to write it: a longer name is only cut)
    const LONGEST: usize = 1024;
    if domain.starts_with('.') {
        return None;
    }
    let p = psl();
    let lower = domain.to_lowercase();
    let mut root: Option<&str> = None;
    let mut segment = Some(lower.as_str());
    while let Some(seg) = segment {
        if seg.len() > LONGEST {
            (root, segment) = (Some(seg), seg.find('.').map(|i| &seg[i + 1..]));
            continue;
        }
        let key = idn_unicode(seg);
        if p.exceptions.contains_key(&key) {
            return Some(seg.to_string());
        }
        if let Some(private) = p.rules.get(&key) {
            return if *private { Some(seg) } else { root }.map(String::from);
        }
        let next = seg.find('.').map(|i| &seg[i + 1..]);
        if let Some(n) = next {
            if let Some(private) = p.rules.get(&format!("*.{}", idn_unicode(n))) {
                return if *private { Some(seg) } else { root }.map(String::from);
            }
        }
        root = Some(seg);
        segment = next;
    }
    root.map(String::from)
}

/// `RegisteredDomain.parseRegisteredDomainInfo`: the parts of a host name, in the order ES writes them.
fn registered_domain(fqdn: &str) -> Option<Vec<(&'static str, String)>> {
    if fqdn.trim().is_empty() {
        return None;
    }
    let Some(root) = domain_root(fqdn) else {
        // a public suffix itself
        let matches = domain_root(fqdn.strip_prefix('.').unwrap_or(fqdn)).is_none();
        return matches.then(|| vec![("top_level_domain", fqdn.to_string()), ("domain", fqdn.to_string())]);
    };
    let i = root.find('.').map_or(0, |i| i + 1);
    if i == 0 || i >= root.len() {
        return None;
    }
    let mut out = vec![
        ("domain", fqdn.to_string()),
        ("registered_domain", root.clone()),
        ("top_level_domain", root[i..].to_string()),
    ];
    // (the root is in lower case, the name as it was written: the same letters at its end)
    let letters = root.chars().count();
    let end = fqdn
        .char_indices()
        .rev()
        .nth(letters.saturating_sub(1))
        .map_or(0, |(i, _)| i);
    if let Some(sub) = fqdn[..end].strip_suffix('.').filter(|s| !s.is_empty()) {
        out.push(("subdomain", sub.to_string()));
    }
    Some(out)
}

/// Whether an address is in one of the internal networks of a `network_direction` processor: CIDR ranges
/// or the named classes of addresses ES knows.
fn network_internal(networks: &[String], ip: &str) -> EsResult<bool> {
    use std::net::IpAddr;
    let addr: IpAddr = ip
        .parse()
        .map_err(|_| failed(format!("'{ip}' is not an IP string literal.")))?;
    let addr = match addr {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(addr, IpAddr::V4),
        v4 => v4,
    };
    let loopback = addr.is_loopback();
    let unspecified = addr.is_unspecified();
    let multicast = addr.is_multicast();
    let (link_local, mc_link_local, mc_node_local, private, broadcast) = match addr {
        IpAddr::V4(a) => {
            let o = a.octets();
            (
                o[0] == 169 && o[1] == 254,
                o[0] == 224 && o[1] == 0 && o[2] == 0,
                false,
                o[0] == 10 || (o[0] == 172 && (o[1] & 0xf0) == 16) || (o[0] == 192 && o[1] == 168),
                o == [255, 255, 255, 255],
            )
        }
        IpAddr::V6(a) => {
            let o = a.octets();
            (
                o[0] == 0xfe && (o[1] & 0xc0) == 0x80,
                o[0] == 0xff && (o[1] & 0x0f) == 2,
                o[0] == 0xff && (o[1] & 0x0f) == 1,
                (o[0] & 0xfe) == 0xfc,
                false,
            )
        }
    };
    for n in networks {
        let hit = match n.as_str() {
            "loopback" => loopback,
            "unicast" | "global_unicast" => !broadcast && !unspecified && !loopback && !multicast && !link_local,
            "link_local_unicast" => link_local,
            "interface_local_multicast" => mc_node_local,
            "link_local_multicast" => mc_link_local,
            "multicast" => multicast,
            "private" => private,
            "public" => {
                !loopback && !unspecified && !link_local && !mc_link_local && !mc_node_local && !broadcast && !private
            }
            "unspecified" => unspecified,
            cidr => {
                let a = crate::ip::parse(ip).ok_or_else(|| failed(format!("'{ip}' is not an IP string literal.")))?;
                if cidr.contains('/') {
                    let (lo, hi) = crate::ip::cidr(cidr).map_err(failed)?;
                    lo <= a && a <= hi
                } else {
                    crate::ip::parse(cidr).ok_or_else(|| failed(format!("'{cidr}' is not an IP string literal.")))? == a
                }
            }
        };
        if hit {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Java's class name of a JSON value, as Jackson maps it.
fn java_type(v: &J) -> &'static str {
    match v {
        J::Bool(_) => "java.lang.Boolean",
        J::Number(n) if n.as_i64().is_some_and(|i| i32::try_from(i).is_ok()) => "java.lang.Integer",
        J::Number(n) if n.is_i64() || n.is_u64() => "java.lang.Long",
        J::Number(_) => "java.lang.Double",
        J::Array(_) => "java.util.ArrayList",
        J::Object(_) => "java.util.LinkedHashMap",
        _ => "java.lang.String",
    }
}

/// `parseIntFromObjectOrString` of the community ID processor.
fn community_int(v: Option<&J>, what: &str) -> EsResult<i64> {
    match v {
        None => Ok(0),
        Some(J::Number(n)) => Ok(n
            .as_i64()
            .map_or_else(|| n.as_f64().unwrap_or(0.0) as i32 as i64, |i| i as i32 as i64)),
        Some(J::String(s)) => s
            .parse::<i32>()
            .map(i64::from)
            .map_err(|_| failed(format!("unable to parse {what} [{s}]"))),
        Some(other) => Err(failed(format!("unable to parse {what} [{}]", text(other)))),
    }
}

/// The bytes a community ID hashes (after the seed): the two endpoints in order, the protocol, the ports.
fn community_flow(
    src: &str,
    dst: &str,
    transport: &J,
    src_port: impl Fn() -> EsResult<Option<J>>,
    dst_port: impl Fn() -> EsResult<Option<J>>,
    icmp_type: Option<&J>,
    icmp_code: Option<&J>,
) -> EsResult<Vec<u8>> {
    let ip = |s: &str| -> EsResult<Vec<u8>> {
        match s.parse::<std::net::IpAddr>() {
            Ok(std::net::IpAddr::V4(a)) => Ok(a.octets().to_vec()),
            Ok(std::net::IpAddr::V6(a)) => Ok(match a.to_ipv4_mapped() {
                Some(v4) => v4.octets().to_vec(),
                None => a.octets().to_vec(),
            }),
            Err(_) => Err(failed(format!("'{s}' is not an IP string literal."))),
        }
    };
    let (a, b) = (ip(src)?, ip(dst)?);
    let proto: i64 = match transport {
        J::Number(n) => n.as_i64().unwrap_or(0) as i32 as i64,
        J::String(s) => match s.to_lowercase().as_str() {
            "icmp" => 1,
            "igmp" => 2,
            "tcp" => 6,
            "udp" => 17,
            "gre" => 47,
            "ipv6-icmp" | "icmpv6" => 58,
            "eigrp" => 88,
            "ospf" => 89,
            "pim" => 103,
            "sctp" => 132,
            other => other
                .parse::<i32>()
                .map(i64::from)
                .map_err(|_| failed(format!("could not convert string [{s}] to transport protocol")))?,
        },
        other => {
            return Err(failed(format!(
                "could not convert value of type [{}] to transport protocol",
                java_type(other)
            )))
        }
    };
    if !(0..255).contains(&proto) {
        return Err(failed(format!("invalid transport protocol number [{proto}]")));
    }
    let icmp = proto == 1 || proto == 58;
    let ported = matches!(proto, 6 | 17 | 132) || icmp;
    let (mut sp, mut dp) = (0i64, 0i64);
    let mut one_way = false;
    if matches!(proto, 6 | 17 | 132) {
        let v = src_port()?;
        sp = community_int(v.as_ref(), "source port")?;
        if !(1..=65535).contains(&sp) {
            return Err(failed(format!(
                "invalid source port [{}]",
                v.as_ref().map_or("null".into(), text)
            )));
        }
        let v = dst_port()?;
        dp = community_int(v.as_ref(), "destination port")?;
        if !(1..=65535).contains(&dp) {
            return Err(failed(format!(
                "invalid destination port [{}]",
                v.as_ref().map_or("null".into(), text)
            )));
        }
    } else if icmp {
        let t = community_int(icmp_type, "icmp type")?;
        let c = community_int(icmp_code, "icmp code")?;
        let equivalent = if proto == 58 {
            match t {
                128 => Some(129),
                129 => Some(128),
                133 => Some(134),
                134 => Some(133),
                135 => Some(136),
                136 => Some(135),
                130 => Some(131),
                131 => Some(130),
                139 => Some(140),
                140 => Some(139),
                144 => Some(145),
                145 => Some(144),
                _ => None,
            }
        } else {
            match t {
                8 => Some(0),
                0 => Some(8),
                9 => Some(10),
                10 => Some(9),
                13 => Some(14),
                14 => Some(13),
                15 => Some(16),
                16 => Some(15),
                17 => Some(18),
                18 => Some(17),
                _ => None,
            }
        };
        one_way = equivalent.is_none();
        sp = t;
        dp = equivalent.unwrap_or(c);
    }
    let big = |x: &[u8]| -> u128 { x.iter().fold(0u128, |acc, b| (acc << 8) | *b as u128) };
    let ordered = big(&a) < big(&b) || (big(&a) == big(&b) && sp < dp);
    let keep = ordered || (icmp && one_way);
    let mut out = Vec::new();
    let (first, second, p1, p2) = if keep { (&a, &b, sp, dp) } else { (&b, &a, dp, sp) };
    out.extend_from_slice(first);
    out.extend_from_slice(second);
    out.push(proto as u8);
    out.push(0);
    if ported {
        let port = |p: i64| -> EsResult<[u8; 2]> {
            u16::try_from(p)
                .map(u16::to_be_bytes)
                .map_err(|_| failed(format!("number [{p}] must be a value between 0 and 65535")))
        };
        out.extend_from_slice(&port(p1)?);
        out.extend_from_slice(&port(p2)?);
    }
    Ok(out)
}

enum FpItem<'a> {
    Value(&'a J),
    Entry(&'a str, &'a J),
}

/// Java's `String.compareTo`: by UTF-16 code units.
fn java_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// The `fields` of a `fingerprint` processor, sorted as ES sorts them.
fn fingerprint_fields(cfg: &J) -> EsResult<Vec<String>> {
    let mut fields: Vec<String> = match cfg.get("fields") {
        Some(J::Array(a)) => a.iter().map(text).collect(),
        Some(J::String(s)) => vec![s.clone()],
        _ => vec![],
    };
    if fields.is_empty() {
        return Err(bad("[fields] must specify at least one field"));
    }
    fields.sort_by(|a, b| java_cmp(a, b));
    Ok(fields)
}

/// `FingerprintProcessor.toBytes` of a JSON value: as the Java object Jackson would make of it.
fn fp_bytes(v: &J, out: &mut Vec<u8>) {
    match v {
        J::String(s) => out.extend_from_slice(s.as_bytes()),
        J::Bool(b) => out.push(if *b { 1 } else { 2 }),
        J::Number(n) => {
            if let Some(i) = n.as_i64() {
                match i32::try_from(i) {
                    Ok(i) => out.extend_from_slice(&i.to_le_bytes()),
                    Err(_) => out.extend_from_slice(&i.to_le_bytes()),
                }
            } else if let Some(f) = n.as_f64() {
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
        }
        _ => {}
    }
}

fn fp_digest(method: &str, data: &[u8]) -> EsResult<Vec<u8>> {
    use sha2::Digest as _;
    Ok(match method {
        "MD5" => md5::Md5::digest(data).to_vec(),
        "SHA-1" => sha1::Sha1::digest(data).to_vec(),
        "SHA-256" => sha2::Sha256::digest(data).to_vec(),
        "SHA-512" => sha2::Sha512::digest(data).to_vec(),
        "MurmurHash3" => {
            let (h1, h2) = crate::hll::murmur3_128(data);
            let mut v = h1.to_be_bytes().to_vec();
            v.extend_from_slice(&h2.to_be_bytes());
            v
        }
        other => {
            return Err(bad(format!(
                "[method] [{other}] must be one of the supported hash methods [MD5,SHA-1,SHA-256,SHA-512,MurmurHash3]"
            )))
        }
    })
}

fn grok_definitions(cfg: &J) -> std::collections::HashMap<String, String> {
    cfg.get("pattern_definitions")
        .and_then(|d| d.as_object())
        .map(|o| o.iter().map(|(k, v)| (k.clone(), text(v))).collect())
        .unwrap_or_default()
}

fn uri_path(path: &str, out: &mut serde_json::Map<String, J>) {
    out.insert("path".into(), J::String(path.into()));
    let last = path.rsplit('/').next().unwrap_or_default();
    if let Some((_, ext)) = last.rsplit_once('.') {
        if !ext.is_empty() {
            out.insert("extension".into(), J::String(ext.into()));
        }
    }
}

/// The parts of a URI as the `uri_parts` processor gives them (ECS `url.*`).
fn uri_parts(s: &str) -> Option<serde_json::Map<String, J>> {
    let mut out = serde_json::Map::new();
    let Some((scheme, rest)) = s.split_once("://") else {
        // a relative reference: a path, with a query and a fragment
        let (rest, fragment) = match s.split_once('#') {
            Some((r, f)) => (r, Some(f)),
            None => (s, None),
        };
        let (path, query) = match rest.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (rest, None),
        };
        if path.contains(':') || path.contains(' ') {
            return None;
        }
        uri_path(path, &mut out);
        if let Some(q) = query {
            out.insert("query".into(), J::String(q.into()));
        }
        if let Some(f) = fragment {
            out.insert("fragment".into(), J::String(f.into()));
        }
        return Some(out);
    };
    if scheme.is_empty()
        || !scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    {
        return None;
    }
    out.insert("scheme".into(), J::String(scheme.into()));
    let (rest, fragment) = match rest.split_once('#') {
        Some((r, f)) => (r, Some(f)),
        None => (rest, None),
    };
    let (rest, query) = match rest.split_once('?') {
        Some((r, q)) => (r, Some(q)),
        None => (rest, None),
    };
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    let (user_info, host) = match authority.rsplit_once('@') {
        Some((u, h)) => (Some(u), h),
        None => (None, authority),
    };
    let (domain, port) = if host.starts_with('[') {
        // (an IPv6 address keeps its brackets)
        let end = host.find(']')? + 1;
        (&host[..end], host[end..].strip_prefix(':'))
    } else {
        match host.rsplit_once(':') {
            Some((d, p)) => (d, Some(p)),
            None => (host, None),
        }
    };
    if domain.is_empty() {
        return None;
    }
    out.insert("domain".into(), J::String(domain.into()));
    if let Some(p) = port {
        out.insert("port".into(), J::from(p.parse::<u64>().ok()?));
    }
    uri_path(path, &mut out);
    if let Some(q) = query {
        out.insert("query".into(), J::String(q.into()));
    }
    if let Some(f) = fragment {
        out.insert("fragment".into(), J::String(f.into()));
    }
    if let Some(u) = user_info {
        out.insert("user_info".into(), J::String(u.into()));
        let (name, pw) = match u.split_once(':') {
            Some((n, p)) => (n, Some(p)),
            None => (u, None),
        };
        out.insert("username".into(), J::String(name.into()));
        if let Some(p) = pw {
            out.insert("password".into(), J::String(p.into()));
        }
    }
    Some(out)
}

fn run_pipeline(pipeline: &J, doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    let empty = Vec::new();
    let processors = pipeline.get("processors").and_then(|x| x.as_array()).unwrap_or(&empty);
    match run_processors(processors, doc, cx) {
        Ok(step) => Ok(step),
        Err(e) if out_of_memory(&e) => Err(e),
        Err(e) => match pipeline.get("on_failure").and_then(|x| x.as_array()) {
            Some(handlers) => {
                let _ = set(doc, "_ingest.on_failure_message", J::String(e.reason.clone()));
                if let Some((_, kind)) = e.extra.iter().find(|(k, _)| k == "processor_type") {
                    let _ = set(doc, "_ingest.on_failure_processor_type", kind.clone());
                }
                run_processors(handlers, doc, cx)
            }
            None => Err(e),
        },
    }
}

const KNOWN: [&str; 35] = [
    "reroute",
    "date_index_name",
    "terminate",
    "network_direction",
    "registered_domain",
    "community_id",
    "fingerprint",
    "grok",
    "uri_parts",
    "set",
    "remove",
    "rename",
    "convert",
    "lowercase",
    "uppercase",
    "trim",
    "urldecode",
    "html_strip",
    "bytes",
    "gsub",
    "split",
    "join",
    "append",
    "date",
    "script",
    "drop",
    "fail",
    "pipeline",
    "foreach",
    "json",
    "kv",
    "dissect",
    "csv",
    "dot_expander",
    "sort",
];

/// Checks a pipeline definition: its shape and that every processor type exists.
fn validate(def: &J) -> EsResult<()> {
    let o = def.as_object().ok_or_else(|| bad("a pipeline must be an object"))?;
    for k in o.keys() {
        if !matches!(
            k.as_str(),
            "description" | "processors" | "on_failure" | "version" | "_meta" | "deprecated"
        ) {
            return Err(bad(format!(
                "pipeline [{k}] doesn't support one or more provided configuration parameters [{k}]"
            )));
        }
    }
    fn check(list: Option<&J>, what: &str) -> EsResult<()> {
        let Some(list) = list else { return Ok(()) };
        let a = list
            .as_array()
            .ok_or_else(|| bad(format!("[{what}] property isn't a list")))?;
        for p in a {
            let (kind, cfg) = p
                .as_object()
                .filter(|o| o.len() == 1)
                .and_then(|o| o.iter().next())
                .ok_or_else(|| bad("a processor must be an object with exactly one key"))?;
            if !KNOWN.contains(&kind.as_str()) {
                return Err(bad(format!("No processor type exists with name [{kind}]")).with_processor(kind));
            }
            if !cfg.is_object() {
                return Err(bad(format!("processor [{kind}] must be configured with an object")));
            }
            // a processor is checked when the pipeline is stored, not when a document reaches it
            let required: &[&str] = match kind.as_str() {
                "set" | "lowercase" | "uppercase" | "trim" | "html_strip" | "urldecode" | "bytes" | "json" | "sort"
                | "dot_expander" => &["field"],
                "rename" => &["field", "target_field"],
                "split" | "join" => &["field", "separator"],
                "append" => &["field", "value"],
                "gsub" => &["field", "pattern", "replacement"],
                "convert" => &["field", "type"],
                "date" => &["field", "formats"],
                "date_index_name" => &["field", "date_rounding"],
                "dissect" => &["field", "pattern"],
                "kv" => &["field", "field_split", "value_split"],
                "csv" => &["field", "target_fields"],
                "fail" => &["message"],
                "pipeline" => &["name"],
                "foreach" => &["field", "processor"],
                "grok" => &["field", "patterns"],
                "uri_parts" => &["field"],
                "fingerprint" => &["fields"],
                "registered_domain" => &["field"],
                _ => &[],
            };
            if let Some(missing) = required.iter().find(|k| cfg.get(**k).is_none_or(|v| v.is_null())) {
                let mut e = bad(format!("[{missing}] required property is missing"));
                if matches!(
                    kind.as_str(),
                    "grok" | "fingerprint" | "registered_domain" | "date_index_name"
                ) {
                    e.extra.push(("property_name".into(), J::String(missing.to_string())));
                }
                return Err(e.with_processor(kind));
            }
            if kind == "fingerprint" {
                let property = |name: &'static str| {
                    move |mut e: EsError| {
                        e.extra.push(("property_name".into(), J::String(name.to_string())));
                        e.with_processor("fingerprint")
                    }
                };
                fingerprint_fields(cfg).map_err(property("fields"))?;
                fp_digest(opt_str(cfg, "method").unwrap_or("SHA-1"), &[]).map_err(property("method"))?;
            }
            if kind == "network_direction" {
                let property = |reason: &str| {
                    let mut e = bad(reason);
                    e.extra
                        .push(("property_name".into(), J::String("internal_networks".into())));
                    e.with_processor("network_direction")
                };
                match (
                    cfg.get("internal_networks").is_some(),
                    cfg.get("internal_networks_field").is_some(),
                ) {
                    (false, false) => {
                        return Err(property(
                            "[internal_networks] or [internal_networks_field] must be specified",
                        ))
                    }
                    (true, true) => return Err(property(
                        "[internal_networks] and [internal_networks_field] cannot both be used in the same processor",
                    )),
                    _ => {}
                }
            }
            if kind == "reroute" {
                reroute_config(cfg).map_err(|e| e.with_processor(kind))?;
            }
            if kind == "community_id" {
                if let Some(seed) = cfg.get("seed") {
                    let n = seed.as_i64().or_else(|| seed.as_str().and_then(|x| x.parse().ok()));
                    if !n.is_some_and(|n| (0..=65535).contains(&n)) {
                        let mut e = bad("[seed] must be a value between 0 and 65535");
                        e.extra.push(("property_name".into(), J::String("seed".into())));
                        return Err(e.with_processor(kind));
                    }
                }
            }
            if kind == "grok" {
                let custom = grok_definitions(cfg);
                let patterns = cfg
                    .get("patterns")
                    .and_then(|p| p.as_array())
                    .cloned()
                    .unwrap_or_default();
                if patterns.is_empty() {
                    let mut e = bad("[patterns] List of patterns must not be empty");
                    e.extra.push(("property_name".into(), J::String("patterns".into())));
                    return Err(e.with_processor(kind));
                }
                for p in &patterns {
                    let p = p.as_str().unwrap_or_default();
                    if let Err(why) = crate::grok::Grok::compile(p, &custom) {
                        let mut e = bad(format!("[patterns] Invalid regex pattern found in: [{p}]. {why}"));
                        e.extra.push(("property_name".into(), J::String("patterns".into())));
                        return Err(e.with_processor(kind));
                    }
                }
            }
            if let Some(c) = cfg.get("if").and_then(|x| x.as_str()) {
                crate::painless::compile(c)?;
            }
            if kind == "script" && cfg.get("id").is_none() {
                crate::painless::parse(cfg)?;
            }
            if kind == "foreach" {
                check(cfg.get("processor").map(|p| json!([p])).as_ref(), "processor")?;
            }
            check(cfg.get("on_failure"), "on_failure")?;
        }
        Ok(())
    }
    if !o.contains_key("processors") {
        return Err(bad("[processors] required property is missing"));
    }
    check(o.get("processors"), "processors")?;
    check(o.get("on_failure"), "on_failure")
}

/// The settings of a `reroute` processor, checked: `destination`, or `type` / `dataset` / `namespace` as lists of
/// values, each a constant or one `{{field}}` reference.
struct Reroute {
    destination: Option<String>,
    parts: [Vec<RerouteValue>; 3],
}

enum RerouteValue {
    Constant(String),
    Field(String),
}

const REROUTE_PARTS: [&str; 3] = ["type", "dataset", "namespace"];

/// A data stream name part as ES cleans it: lower case, the characters `\/*?"<>| ,#:` (and `-` outside the
/// namespace) replaced by `_`, cut to 100 bytes.
fn reroute_sanitize(part: usize, v: &str) -> String {
    let mut out: String = v
        .to_lowercase()
        .chars()
        .map(|c| {
            if "\\/*?\"<>| ,#:".contains(c) || (c == '-' && part != 2) {
                '_'
            } else {
                c
            }
        })
        .collect();
    if out.len() > 100 {
        let mut end = 100;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
    }
    out
}

fn reroute_config(cfg: &J) -> EsResult<Reroute> {
    let property = |name: &str, reason: String| {
        let mut e = bad(reason);
        e.extra.push(("property_name".into(), J::String(name.into())));
        e
    };
    if let Some(o) = cfg.as_object() {
        let extra: Vec<&str> = o
            .keys()
            .map(String::as_str)
            .filter(|k| {
                !matches!(
                    *k,
                    "destination"
                        | "type"
                        | "dataset"
                        | "namespace"
                        | "tag"
                        | "if"
                        | "description"
                        | "ignore_failure"
                        | "on_failure"
                )
            })
            .collect();
        if !extra.is_empty() {
            return Err(bad(format!(
                "processor [reroute] doesn't support one or more provided configuration parameters [{}]",
                extra.join(", ")
            )));
        }
    }
    let mut parts: [Vec<RerouteValue>; 3] = Default::default();
    for (i, name) in REROUTE_PARTS.iter().enumerate() {
        let values: Vec<&J> = match cfg.get(*name) {
            None | Some(J::Null) => continue,
            Some(J::Array(a)) => a.iter().collect(),
            Some(v @ J::String(_)) => vec![v],
            Some(other) => {
                return Err(property(
                    name,
                    format!("[{name}] property isn't a list, but of type [{}]", type_name(other)),
                ))
            }
        };
        for v in values {
            let t = match v {
                J::String(t) => t.clone(),
                other => other.to_string(),
            };
            if t.contains("{{") || t.contains("}}") {
                let inner = t
                    .strip_prefix("{{")
                    .and_then(|x| x.strip_suffix("}}"))
                    .filter(|x| !x.contains('{') && !x.contains('}'))
                    .ok_or_else(|| property(name, format!("[{name}] '{t}' is not a valid field reference")))?;
                parts[i].push(RerouteValue::Field(inner.trim().to_string()));
            } else if reroute_sanitize(i, &t) != t {
                return Err(property(name, format!("[{name}] '{t}' contains disallowed characters")));
            } else {
                parts[i].push(RerouteValue::Constant(t));
            }
        }
    }
    let destination = opt_str(cfg, "destination").map(String::from);
    if destination.is_some() && parts.iter().any(|p| !p.is_empty()) {
        return Err(property(
            "destination",
            "[destination] can only be set if type, dataset, and namespace are not set".into(),
        ));
    }
    for (i, name) in REROUTE_PARTS.iter().enumerate() {
        if parts[i].is_empty() {
            parts[i].push(RerouteValue::Field(format!("data_stream.{name}")));
        }
    }
    Ok(Reroute { destination, parts })
}

fn reroute(cfg: &J, doc: &mut J) -> EsResult<()> {
    let r = reroute_config(cfg)?;
    if let Some(d) = r.destination {
        doc["_index"] = J::String(d);
        return Ok(());
    }
    let index = doc["_index"].as_str().unwrap_or_default().to_string();
    let invalid = || {
        EsError::illegal(format!(
            "invalid data stream name: [{index}]; must follow naming scheme <type>-<dataset>-<namespace>"
        ))
    };
    let (ty, rest) = index.split_once('-').ok_or_else(invalid)?;
    let (dataset, namespace) = rest.split_once('-').ok_or_else(invalid)?;
    let current = [ty, dataset, namespace];
    let mut out: [String; 3] = Default::default();
    for i in 0..3 {
        let mut found = None;
        for v in &r.parts[i] {
            match v {
                RerouteValue::Constant(c) => {
                    found = Some(c.clone());
                    break;
                }
                RerouteValue::Field(f) => match get(doc, f) {
                    None | Some(J::Null) => {}
                    Some(J::String(s)) => {
                        found = Some(reroute_sanitize(i, s));
                        break;
                    }
                    Some(other) => {
                        return Err(failed(format!(
                            "field [{f}] of type [{}] cannot be cast to [java.lang.String]",
                            type_name(other)
                        )))
                    }
                },
            }
        }
        out[i] = found.unwrap_or_else(|| current[i].to_string());
    }
    for (k, v) in REROUTE_PARTS.iter().zip(&out) {
        set(doc, &format!("data_stream.{k}"), J::String(v.clone()))?;
    }
    // ES keeps `data_stream` in a hash map: these keys come out first, in this order
    if let Some(J::Object(ds)) = doc["_source"].get_mut("data_stream") {
        let mut sorted = serde_json::Map::new();
        for k in ["namespace", "type", "dataset"] {
            if let Some(v) = ds.remove(k) {
                sorted.insert(k.into(), v);
            }
        }
        sorted.extend(std::mem::take(ds));
        *ds = sorted;
    }
    if get(doc, "event.dataset").is_some() {
        set(doc, "event.dataset", J::String(out[1].clone()))?;
    }
    doc["_index"] = J::String(out.join("-"));
    Ok(())
}

/// The time a document entered the pipeline, as Java prints a `ZonedDateTime`: the fraction of a second in
/// groups of three digits, as many as it needs (ES's clock has nanoseconds).
fn ingest_timestamp() -> String {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let ms = d.as_millis() as i64;
    let base = crate::datemath::format_date(None, ms - ms.rem_euclid(1000), &crate::tz::Zone::UTC);
    let head = base.split('.').next().unwrap_or(&base).trim_end_matches('Z');
    let n = d.subsec_nanos();
    let frac = if n == 0 {
        String::new()
    } else if n.is_multiple_of(1_000_000) {
        format!(".{:03}", n / 1_000_000)
    } else if n.is_multiple_of(1000) {
        format!(".{:06}", n / 1000)
    } else {
        format!(".{n:09}")
    };
    format!("{head}{frac}Z")
}

fn new_doc(index: &str, id: Option<&str>, source: J) -> J {
    let now = ingest_timestamp();
    let mut d = Map::new();
    d.insert("_index".into(), J::String(index.into()));
    d.insert("_id".into(), id.map_or(J::Null, |i| J::String(i.into())));
    d.insert("_source".into(), source);
    d.insert("_ingest".into(), json!({ "timestamp": now }));
    J::Object(d)
}

/// The pipeline settings of the index a write to `name` lands in: `name` itself, the write index of an alias,
/// the write index of a data stream, or — for an index the write will create — what its templates give it.
fn pipeline_settings(srv: &Server, name: &str) -> (Option<String>, Option<String>) {
    fn pick(v: Option<&J>) -> Option<String> {
        v.and_then(|x| x.as_str())
            .filter(|p| !p.is_empty() && *p != "_none")
            .map(String::from)
    }
    let from_index = |i: &crate::index::Index| {
        i.settings.read().map_or((None, None), |s| {
            (
                pick(s.raw.get("index.default_pipeline")),
                pick(s.raw.get("index.final_pipeline")),
            )
        })
    };
    let direct = srv.cat().write_index(name).ok().flatten();
    let target = direct.or_else(|| {
        let w = crate::datastream::get(srv, name).and_then(|ds| crate::datastream::indices_of(&ds).pop())?;
        srv.cat().indices.get(&w).cloned()
    });
    if let Some(i) = target {
        return from_index(&i);
    }
    // not there yet: the write creates it from the matching templates. An alias without a write index lands
    // here too, as in Elasticsearch (IngestService.resolvePipelines); the write is refused afterwards.
    let body = srv.with_templates(|t| t.apply(name, &J::Null));
    let settings = &body["settings"];
    (
        pick(settings.get("index.default_pipeline")),
        pick(settings.get("index.final_pipeline")),
    )
}

/// The pipelines that apply to a document written to `index`: the one named in the request (or the index's
/// `default_pipeline`), then the index's `final_pipeline`. `index` may be an alias, a data stream or an index
/// the write is about to create.
fn pipelines_for(srv: &Server, requested: Option<&str>, index: &str) -> Vec<String> {
    let (default, final_) = pipeline_settings(srv, index);
    let mut out = Vec::new();
    match requested {
        Some("_none") => {}
        Some(p) => out.push(p.to_string()),
        None => out.extend(default),
    }
    out.extend(final_);
    out
}

/// Whether any pipeline can apply to a write request without one named in it: some index or template has a
/// default or final pipeline. Lets the write paths skip ingest entirely in the common case.
pub fn any_index_pipeline(srv: &Server) -> bool {
    let in_indices = srv.cat().indices.values().any(|i| {
        i.settings
            .read()
            .is_ok_and(|s| s.raw.get("index.default_pipeline").is_some() || s.raw.get("index.final_pipeline").is_some())
    });
    in_indices || srv.with_templates(|t| t.mentions_pipeline())
}

/// Runs the pipelines that apply to one document.
pub fn apply(
    srv: &Server,
    requested: Option<&str>,
    index: &str,
    id: Option<&str>,
    source: &[u8],
) -> EsResult<Ingested> {
    // (it changes nothing but the document)
    crate::api::guarded_reading(|| run(srv, requested, index, id, source))
}

fn run(srv: &Server, requested: Option<&str>, index: &str, id: Option<&str>, source: &[u8]) -> EsResult<Ingested> {
    let names = pipelines_for(srv, requested, index);
    if names.is_empty() {
        return Ok(Ingested::Unchanged);
    }
    let src: J = serde_json::from_slice(source)
        .map_err(|e| EsError::document_parsing(format!("[1:{}] failed to parse: {e}", e.column())))?;
    let mut doc = new_doc(index, id, src);
    let (nested, ran) = (std::cell::Cell::new(0), std::cell::Cell::new(0));
    let cx = Cx {
        srv,
        depth: 0,
        nested: &nested,
        ran: &ran,
        until: std::time::Instant::now() + MAX_TIME,
    };
    let mut seen = vec![index.to_string()];
    let mut queue: std::collections::VecDeque<String> = names.into();
    while let Some(name) = queue.pop_front() {
        let p = srv
            .meta_doc("pipelines", &name)
            .ok_or_else(|| EsError::illegal(format!("pipeline with id [{name}] does not exist")))?;
        match run_pipeline(&p, &mut doc, &cx)? {
            Step::Drop => return Ok(Ingested::Dropped),
            Step::Reroute => {
                // the target's own pipelines run next; the rest of this index's pipelines do not
                let target = doc["_index"].as_str().unwrap_or_default().to_string();
                if seen.contains(&target) {
                    seen.push(target);
                    return Err(EsError::new(
                        500,
                        "illegal_state_exception",
                        format!(
                            "index cycle detected while processing pipeline [{name}] for document [{}]: [{}]",
                            id.unwrap_or("null"),
                            seen.join(", ")
                        ),
                    ));
                }
                seen.push(target.clone());
                queue = pipelines_for(srv, None, &target).into();
            }
            _ => {}
        }
    }
    // the write path does not take routing or version from a pipeline: refuse rather than drop them silently
    for k in ["_routing", "_version", "_version_type"] {
        if doc.get(k).is_some_and(|v| !v.is_null()) {
            return Err(EsError::illegal(format!(
                "setting [{k}] from an ingest pipeline is not supported"
            )));
        }
    }
    let index = doc["_index"]
        .as_str()
        .ok_or_else(|| failed("_index must be a string"))?
        .to_string();
    let index = crate::dmname::resolve(&index)?;
    let id = match &doc["_id"] {
        J::String(s) => Some(s.clone()),
        J::Null => None,
        other => Some(other.to_string()),
    };
    let source = serde_json::to_vec(&doc["_source"]).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
    Ok(Ingested::Doc { index, id, source })
}

// ---------------------------------------------------------------------------------------------------------
// API

/// `PUT|GET|DELETE /_ingest/pipeline[/{id}]`, `POST /_ingest/pipeline[/{id}]/_simulate`.
pub fn route(srv: &Server, req: &Request, parts: &[&str]) -> EsResult<Response> {
    match (req.method.as_str(), parts) {
        ("GET" | "POST", ["_simulate"]) => simulate(srv, req, None),
        ("GET" | "POST", [id, "_simulate"]) => simulate(srv, req, Some(id)),
        ("PUT", [id]) => {
            let body = body_json(req)?;
            validate(&body)?;
            if let Some(v) = req.param("if_version").and_then(|x| x.parse::<i64>().ok()) {
                let current = srv.meta_doc("pipelines", id).and_then(|p| p["version"].as_i64());
                if current != Some(v) {
                    return Err(EsError::illegal(format!(
                        "version conflict, required version [{v}] for pipeline [{id}] but current version is [{}]",
                        current.map_or("null".to_string(), |c| c.to_string())
                    )));
                }
            }
            // the times it was first stored and last changed are kept with it
            let mut body = body;
            let now = crate::util::now_ms() as u64;
            let stored = srv.meta_doc("pipelines", id);
            // storing the same definition again changes nothing
            if let Some(mut same) = stored.as_ref().map(|p| (**p).clone()) {
                if let Some(o) = same.as_object_mut() {
                    o.remove("created_date_millis");
                    o.remove("modified_date_millis");
                }
                if same == body {
                    return ok(json!({"acknowledged": true}));
                }
            }
            let created = stored
                .as_ref()
                .and_then(|p| p["created_date_millis"].as_u64())
                .unwrap_or(now);
            body["created_date_millis"] = json!(created);
            body["modified_date_millis"] = json!(now);
            srv.meta_put("pipelines", id, body)?;
            ok(json!({"acknowledged": true}))
        }
        ("GET", []) => ok(json!(srv.meta("pipelines"))),
        ("GET", [pattern]) => {
            let found: crate::index::Docs = srv
                .meta("pipelines")
                .into_iter()
                .filter(|(name, _)| pattern.split(',').any(|p| p == name || crate::util::named(p, name)))
                .collect();
            if found.is_empty() && !pattern.contains('*') {
                return Ok(Response::json(404, b"{}".to_vec()));
            }
            ok(json!(found))
        }
        ("DELETE", [pattern]) => {
            let names: Vec<String> = srv
                .meta("pipelines")
                .into_keys()
                .filter(|name| *pattern == name || crate::util::named(pattern, name))
                .collect();
            if names.is_empty() && !pattern.contains('*') {
                return Err(EsError::new(
                    404,
                    "resource_not_found_exception",
                    format!("pipeline [{pattern}] is missing"),
                ));
            }
            // a pipeline an index names in its settings cannot be deleted
            for n in &names {
                for (setting, what) in [("index.default_pipeline", "default"), ("index.final_pipeline", "final")] {
                    let users: Vec<String> = srv
                        .cat()
                        .indices
                        .iter()
                        .filter(|(_, i)| {
                            i.settings
                                .read()
                                .is_ok_and(|s| s.raw.get(setting).and_then(|v| v.as_str()) == Some(n.as_str()))
                        })
                        .map(|(name, _)| name.clone())
                        .collect();
                    if let Some(first) = users.first() {
                        return Err(EsError::illegal(format!(
                            "pipeline [{n}] cannot be deleted because it is the {what} pipeline for {} index(es) including [{first}]",
                            users.len()
                        )));
                    }
                }
            }
            for n in names {
                srv.meta_delete("pipelines", &n)?;
            }
            ok(json!({"acknowledged": true}))
        }
        (m, _) => Err(EsError::new(
            405,
            "illegal_argument_exception",
            format!("Incorrect HTTP method for uri [{}] and method [{m}]", req.path),
        )),
    }
}

fn simulate(srv: &Server, req: &Request, id: Option<&str>) -> EsResult<Response> {
    let body = body_json(req)?;
    let pipeline = match (id, body.get("pipeline")) {
        (Some(id), _) => srv.meta_doc("pipelines", id).ok_or_else(|| {
            EsError::new(
                404,
                "resource_not_found_exception",
                format!("pipeline [{id}] does not exist"),
            )
        })?,
        (None, Some(p)) => {
            validate(p)?;
            cdb_common::sync::Arc::new(p.clone())
        }
        (None, None) => return Err(bad("required property [pipeline] is missing")),
    };
    let docs = body
        .get("docs")
        .and_then(|x| x.as_array())
        .ok_or_else(|| bad("[docs] required property is missing"))?;
    let (nested, ran) = (std::cell::Cell::new(0), std::cell::Cell::new(0));
    let cx = Cx {
        srv,
        depth: 0,
        nested: &nested,
        ran: &ran,
        until: std::time::Instant::now() + MAX_TIME,
    };
    let mut out = Vec::with_capacity(docs.len());
    for d in docs {
        let source = d
            .get("_source")
            .cloned()
            .ok_or_else(|| bad("[_source] required property is missing"))?;
        let mut doc = new_doc(
            d.get("_index").and_then(|x| x.as_str()).unwrap_or("_index"),
            Some(d.get("_id").and_then(|x| x.as_str()).unwrap_or("_id")),
            source,
        );
        doc["_version"] = json!("-3");
        out.push(match run_pipeline(&pipeline, &mut doc, &cx) {
            Ok(Step::Drop) => J::Null,
            Ok(Step::Next | Step::Terminate | Step::Reroute) => crate::util::object([("doc", doc)]),
            Err(e) => json!({ "error": e.to_json()["error"] }),
        });
    }
    ok(crate::util::object([("docs", out.into())]))
}

/// A date of the `date` / `date_index_name` processors: the first of `formats` that parses it.
fn parse_date_value(v: &J, formats: &[&str], zone: &crate::tz::Zone) -> Option<i64> {
    for f in formats {
        let format = match *f {
            "ISO8601" => "strict_date_optional_time",
            "UNIX" => "epoch_second",
            "UNIX_MS" => "epoch_millis",
            other => other,
        };
        let opts = crate::datemath::DateOpts {
            format: Some(format.to_string()),
            zone: zone.clone(),
            now: 0,
        };
        let candidate = match (v, format) {
            (J::String(s), "epoch_second") => s.trim().parse::<f64>().ok().map(|x| (x * 1000.0) as i64),
            (J::String(s), "epoch_millis") => s.trim().parse::<i64>().ok(),
            (J::Number(n), "epoch_second") => n.as_f64().map(|x| (x * 1000.0) as i64),
            (J::Number(n), "epoch_millis") => n.as_i64(),
            (J::String(s), _) if !s.starts_with("now") && !s.contains("||") => {
                crate::datemath::resolve(&J::String(s.clone()), false, &opts).ok()
            }
            _ => None,
        };
        if candidate.is_some() {
            return candidate;
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_paths_and_templates() {
        let mut doc = new_doc(
            "i",
            Some("1"),
            json!({"a": {"b": 1}, "list": [{"x": 1}], "name": "Ann"}),
        );
        assert_eq!(get(&doc, "a.b"), Some(&json!(1)));
        assert_eq!(get(&doc, "_source.a.b"), Some(&json!(1)));
        assert_eq!(get(&doc, "list.0.x"), Some(&json!(1)));
        assert_eq!(get(&doc, "_index"), Some(&json!("i")));
        assert!(get(&doc, "a.zz").is_none());
        set(&mut doc, "a.c.d", json!("deep")).unwrap();
        set(&mut doc, "_index", json!("other")).unwrap();
        assert_eq!(doc["_source"]["a"], json!({"b": 1, "c": {"d": "deep"}}));
        assert_eq!(doc["_index"], json!("other"));
        assert!(set(&mut doc, "name.sub", json!(1)).is_err());
        assert_eq!(remove(&mut doc, "a.b"), Some(json!(1)));
        assert_eq!(remove(&mut doc, "a.b"), None);
        assert_eq!(render("{{name}} in {{{_index}}} {{missing}}!", &doc), "Ann in other !");
        assert_eq!(render("no template", &doc), "no template");
    }

    #[test]
    fn dissect_patterns() {
        let d = |p: &str, s: &str| dissect(p, s, " ").map(|v| v.into_iter().collect::<Vec<_>>());
        assert_eq!(
            d(
                "%{ip} - %{user} [%{ts}] \"%{verb} %{path}\"",
                "1.2.3.4 - bob [now] \"GET /x\""
            )
            .unwrap(),
            vec![
                ("ip", "1.2.3.4"),
                ("user", "bob"),
                ("ts", "now"),
                ("verb", "GET"),
                ("path", "/x")
            ]
            .into_iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect::<Vec<_>>()
        );
        assert_eq!(d("%{a} %{} %{?skip} %{b}", "1 2 3 4").unwrap().len(), 2);
        assert_eq!(
            d("%{+n} %{+n}", "John Smith").unwrap(),
            vec![("n".to_string(), "John Smith".to_string())]
        );
        assert!(d("%{a}:%{b}", "no delimiter").is_err());
    }
}
