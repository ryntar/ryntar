//! Ingest pipelines: documents are transformed by a list of processors before they are indexed.
//!
//! A document in a pipeline is `{"_index", "_id", "_source": {...}, "_ingest": {"timestamp"}}`. Processors
//! address fields of `_source` by dotted path (`a.b`); `_index`, `_id`, `_routing` and `_ingest.*` are the
//! metadata. Values may be templates (`{{field}}`).
use crate::api::{body_json, ok, Server};
use crate::error::{EsError, EsResult};
use crate::http::{Request, Response};
use crate::mustache::Escape;
use rdb_common::sync::atomic::{AtomicU64, Ordering::Relaxed};
use rdb_common::sync::{Arc, LazyLock};
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;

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

const METADATA: [&str; 9] = [
    "_index",
    "_id",
    "_routing",
    "_version",
    "_version_type",
    "_if_seq_no",
    "_if_primary_term",
    "_dynamic_templates",
    "_ingest",
];

/// Those of them a script sees, among the fields of the document. (`_ingest` is for templates only.)
const SCRIPTED: [&str; 8] = [
    "_index",
    "_id",
    "_routing",
    "_version",
    "_version_type",
    "_if_seq_no",
    "_if_primary_term",
    "_dynamic_templates",
];

/// Splits a path into the object it starts from (`_source`, or the document itself for metadata) and the
/// keys below it.
fn locate(path: &str) -> (bool, Vec<&str>) {
    let path = path.strip_prefix("_source.").unwrap_or(path);
    // (dots at the end are nothing, as `String.split` has it)
    let parts: Vec<&str> = path.trim_end_matches('.').split('.').collect();
    let meta = METADATA.contains(&parts[0]) && (parts[0] != "_ingest" || parts.len() > 1);
    (meta, parts)
}

/// Refuses a path that leads nowhere.
fn check_path(path: &str) -> EsResult<()> {
    if path.is_empty() {
        return Err(failed("path cannot be null nor empty"));
    }
    if locate(path).1.iter().any(|p| p.is_empty()) {
        return Err(failed(format!("path [{path}] is not valid")));
    }
    Ok(())
}

pub fn get<'a>(doc: &'a J, path: &str) -> Option<&'a J> {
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

fn get_mut<'a>(doc: &'a mut J, path: &str) -> Option<&'a mut J> {
    let (meta, parts) = locate(path);
    let mut cur = if meta { doc } else { doc.get_mut("_source")? };
    for p in parts {
        cur = match cur {
            J::Object(o) => o.get_mut(p)?,
            J::Array(a) => a.get_mut(p.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

/// The most levels a path or a value of a document may have: what is deeper could not be read again.
const MAX_LEVELS: usize = 100;

fn set(doc: &mut J, path: &str, value: J) -> EsResult<()> {
    put(doc, path, value).map_err(|e| e.0)
}

/// As [`set`]; what cannot be set is given back.
fn put(doc: &mut J, path: &str, value: J) -> Result<(), Box<(EsError, J)>> {
    if let Err(e) = check_path(path) {
        return Err(Box::new((e, value)));
    }
    let (meta, parts) = locate(path);
    let inner = if value.is_object() || value.is_array() {
        crate::util::depth(&value)
    } else {
        0
    };
    if parts.len() + inner > MAX_LEVELS {
        let e = failed(format!(
            "the field [{}...] would be nested deeper than [{MAX_LEVELS}] levels",
            path.chars().take(100).collect::<String>()
        ));
        return Err(Box::new((e, value)));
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
                cur = o.entry((*p).to_string()).or_insert_with(|| json!({}));
            }
            J::Array(a) => {
                let Ok(idx) = p.parse::<usize>() else {
                    return Err(Box::new((no_index(p, path), value)));
                };
                let len = a.len();
                let Some(slot) = a.get_mut(idx) else {
                    let e = failed(format!(
                        "[{idx}] is out of bounds for array with length [{len}] as part of path [{path}]"
                    ));
                    return Err(Box::new((e, value)));
                };
                if last {
                    *slot = value;
                    return Ok(());
                }
                cur = slot;
            }
            other => {
                let e = match (last, &*other) {
                    (true, J::Null) => format!("cannot set [{p}] with null parent as part of path [{path}]"),
                    (true, other) => {
                        let is = type_name(other);
                        format!("cannot set [{p}] with parent object of type [{is}] as part of path [{path}]")
                    }
                    (false, other) => unresolved(other, p, path),
                };
                return Err(Box::new((failed(e), value)));
            }
        }
    }
    Ok(())
}

/// The error of a path that goes on where there is nothing to go into.
fn unresolved(holder: &J, part: &str, path: &str) -> String {
    match holder {
        J::Null => format!("cannot resolve [{part}] from null as part of path [{path}]"),
        other => {
            let is = java_type(other);
            format!("cannot resolve [{part}] from object of type [{is}] as part of path [{path}]")
        }
    }
}

/// The error of a path that names something else than a number in a list.
fn no_index(part: &str, path: &str) -> EsError {
    let mut e = failed(format!(
        "[{part}] is not an integer, cannot be used as an index as part of path [{path}]"
    ));
    let why = json!({"type": "number_format_exception", "reason": format!("For input string: \"{part}\"")});
    e.extra.push(("caused_by".into(), why));
    e
}

/// Adds a value to the list a field has; one value that is there becomes the first of a list.
fn append(doc: &mut J, path: &str, value: J) -> EsResult<()> {
    put_more(doc, path, value).map_err(|e| e.0)
}

/// As [`append`], and a list is added value by value; what cannot be added is given back.
fn put_more(doc: &mut J, path: &str, value: J) -> Result<(), Box<(EsError, J)>> {
    let deep = locate(path).1.len() + 1 + crate::util::depth(&value);
    let Some(there) = get_mut(doc, path).filter(|_| deep <= MAX_LEVELS) else {
        // (what is too deep is refused there)
        return put(doc, path, value);
    };
    if !there.is_array() {
        *there = J::Array(vec![there.take()]);
    }
    if let J::Array(a) = there {
        let more = value.as_array().map_or(1, Vec::len);
        // (there may be thousands of values for one name: the list is not made anew for each)
        if a.len() + more > a.capacity() {
            crate::memgov::made((a.len() + more) * std::mem::size_of::<J>(), "<ingest>");
        }
        match value {
            J::Array(all) => a.extend(all),
            one => a.push(one),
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
        J::Array(a) => {
            let i = parts[parts.len() - 1].parse::<usize>().ok()?;
            (i < a.len()).then(|| a.remove(i))
        }
        _ => None,
    }
}

pub(crate) fn type_name(v: &J) -> &'static str {
    match v {
        J::Null => "null",
        J::Bool(_) => "java.lang.Boolean",
        J::Number(n) if n.is_f64() => "java.lang.Double",
        J::Number(n) if n.as_i64().is_none_or(|i| i32::try_from(i).is_err()) => "java.lang.Long",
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

pub fn text(v: &J) -> String {
    crate::memgov::made(crate::util::json_heap(v), "<ingest>");
    match v {
        J::String(s) => s.clone(),
        J::Null => String::new(),
        other => other.to_string(),
    }
}

/// The longest text a template or another processor may make: as long as a request may be.
const MAX_RENDERED: usize = 100 << 20;

/// The text of a template: a name is a field of the document, or of its metadata.
fn render(template: &str, doc: &J) -> EsResult<String> {
    render_as(template, doc, Escape::Json)
}

fn render_as(template: &str, doc: &J, escape: Escape) -> EsResult<String> {
    crate::memgov::made(template.len(), "<ingest>");
    if !template.contains("{{") {
        return Ok(template.to_string());
    }
    crate::mustache::render_in(template, vec![doc, &doc["_source"]], escape, MAX_RENDERED)
}

/// A configured value: strings are templates, the rest is taken as it is.
fn render_value(v: &J, doc: &J, escape: Escape) -> EsResult<J> {
    Ok(match v {
        J::String(s) => J::String(render_as(s, doc, escape)?),
        J::Array(a) => J::Array(
            a.iter()
                .map(|x| render_value(x, doc, escape))
                .collect::<EsResult<_>>()?,
        ),
        J::Object(o) => {
            let mut out = Map::new();
            for (k, x) in o {
                crate::memgov::made(k.len() + 128, "<ingest>");
                out.insert(render_as(k, doc, escape)?, render_value(x, doc, escape)?);
            }
            J::Object(out)
        }
        other => other.clone(),
    })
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
    /// the name of the pipeline
    pipeline: &'a str,
    run: &'a Run,
}

/// What a document (of a simulation: the request) went through.
struct Run {
    /// lists of processors inside one another now, those of called pipelines included
    nested: std::cell::Cell<usize>,
    /// processors so far
    ran: std::cell::Cell<usize>,
    /// when its time is over
    until: std::time::Instant,
    /// the document as conditions see it, until a processor may have changed it
    seen: std::cell::RefCell<Option<crate::painless::V>>,
    /// The document as the scripts of a `foreach` have it, which is what it is: in `doc` are only its metadata, until
    /// [`Self::settle`]. (To take it over and back for each item would be as much work as the document times its items.)
    live: std::cell::RefCell<Option<crate::painless::V>>,
    /// a `foreach` goes over its items with a script
    looping: std::cell::Cell<bool>,
    /// where the error that is on its way came from
    origin: std::cell::RefCell<Option<Origin>>,
    /// what each processor did, for a simulation that asks for it
    told: std::cell::RefCell<Option<Vec<J>>>,
    /// whether what runs is counted ([`stats`]): a simulation is not
    counts: std::cell::Cell<bool>,
}

/// What a pipeline has done since the start of the process.
#[derive(Default)]
struct Done {
    count: AtomicU64,
    nanos: AtomicU64,
    current: AtomicU64,
    failed: AtomicU64,
}

/// By name, and of the documents as such.
#[derive(Default)]
struct AllDone {
    pipelines: rdb_common::sync::RwLock<HashMap<String, Arc<Done>>>,
    total: Done,
}

static DONE: LazyLock<AllDone> = LazyLock::new(AllDone::default);

impl Done {
    fn of(name: &str) -> Arc<Done> {
        let known = |all: &HashMap<String, Arc<Done>>| all.get(name).cloned();
        if let Some(d) = known(&DONE.pipelines.read().unwrap_or_else(|p| p.into_inner())) {
            return d;
        }
        let mut all = DONE.pipelines.write().unwrap_or_else(|p| p.into_inner());
        all.entry(name.to_string()).or_default().clone()
    }

    fn during<T>(&self, f: impl FnOnce() -> EsResult<T>) -> EsResult<T> {
        struct Current<'a>(&'a AtomicU64);
        impl Drop for Current<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Relaxed);
            }
        }
        self.current.fetch_add(1, Relaxed);
        let _current = Current(&self.current);
        let began = std::time::Instant::now();
        let r = f();
        self.nanos.fetch_add(began.elapsed().as_nanos() as u64, Relaxed);
        self.count.fetch_add(1, Relaxed);
        self.failed.fetch_add(u64::from(r.is_err()), Relaxed);
        r
    }

    fn json(&self) -> J {
        json!({
            "count": self.count.load(Relaxed), "time_in_millis": self.nanos.load(Relaxed) / 1_000_000,
            "current": self.current.load(Relaxed), "failed": self.failed.load(Relaxed)
        })
    }
}

/// What the pipelines that there are have done on this node, as its statistics have it.
pub(crate) fn stats(srv: &Server) -> J {
    let names: Vec<String> = srv.with_meta("pipelines", |m| {
        m.into_iter().flatten().map(|(k, _)| k.clone()).collect()
    });
    let mut done = DONE.pipelines.write().unwrap_or_else(|p| p.into_inner());
    // (those that are gone are forgotten)
    done.retain(|k, _| names.contains(k));
    let of = |name: &String| done.get(name).map_or_else(|| Done::default().json(), |d| d.json());
    let pipelines: Map<String, J> = names.iter().map(|n| (n.clone(), of(n))).collect();
    json!({"total": DONE.total.json(), "pipelines": pipelines})
}

impl Run {
    /// Notes what became of a processor (`_simulate?verbose=true`): with the document after it, or the error.
    fn tell(&self, kind: &str, cfg: &J, status: &str, doc: Option<&J>, error: Option<&EsError>) {
        let mut told = self.told.borrow_mut();
        let Some(list) = told.as_mut() else { return };
        let text = |s: &str| J::String(s.to_string());
        let mut o = Map::new();
        o.insert("processor_type".into(), text(kind));
        o.insert("status".into(), text(status));
        for k in ["description", "tag"] {
            if let Some(s) = opt_str(cfg, k) {
                o.insert(k.into(), text(s));
            }
        }
        if let Some(c) = cfg.get("if").filter(|c| !c.is_null()) {
            let of = match c.get("source").and_then(J::as_str) {
                Some(s) => text(s),
                None => c.clone(),
            };
            o.insert("if".into(), json!({"condition": of, "result": status != "skipped"}));
        }
        if let Some(e) = error {
            let e = e.to_json()["error"].take();
            match status {
                "error" => o.insert("error".into(), e),
                _ => o.insert("ignored_error".into(), json!({ "error": e })),
            };
        }
        if let Some(doc) = doc {
            crate::memgov::made(crate::util::json_heap(doc), "<ingest>");
            o.insert("doc".into(), shown(doc.clone()));
        }
        list.push(J::Object(o));
    }

    /// Puts the document of [`Self::live`] into `doc`.
    fn settle(&self, doc: &mut J) -> EsResult<()> {
        let Some(live) = self.live.take() else { return Ok(()) };
        let J::Object(mut all) = live.checked_json()? else {
            return Err(failed("ctx must stay an object"));
        };
        all.retain(|k, _| !SCRIPTED.contains(&k.as_str()));
        doc["_source"] = J::Object(all);
        Ok(())
    }

    fn new() -> Run {
        Run {
            nested: Default::default(),
            ran: Default::default(),
            until: std::time::Instant::now() + MAX_TIME,
            seen: Default::default(),
            live: Default::default(),
            looping: Default::default(),
            origin: Default::default(),
            told: Default::default(),
            counts: Default::default(),
        }
    }
}

/// The processor that failed, for the handlers of the failure.
struct Origin {
    kind: String,
    tag: Option<String>,
    pipeline: String,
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

/// [`apply`] for one of the documents of a request. `slow`: how many of them took too long so far. After some of them the
/// others are not begun: each would hold the request as long again.
pub(crate) fn apply_within(
    slow: &mut usize,
    srv: &Server,
    requested: Option<&str>,
    index: &str,
    id: Option<&str>,
    routing: Option<&str>,
    source: &[u8],
) -> EsResult<Ingested> {
    const MOST: usize = 4;
    if *slow >= MOST {
        return Err(EsError::new(
            503,
            OUT_OF_TIME,
            format!("the pipelines of {MOST} documents of this request took too long: this one was not processed"),
        ));
    }
    let done = apply(srv, requested, index, id, routing, source);
    *slow += usize::from(done.as_ref().is_err_and(|e| e.typ == OUT_OF_TIME));
    done
}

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
                    let mut e = no_index(p, path);
                    e.extra.clear();
                    return e;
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
            other => return failed(unresolved(other, p, path)),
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
/// are groups (a group number takes the digits that make one of the `groups` there are), a backslash makes the next
/// character literal.
fn java_replacement(java: &str, groups: usize) -> String {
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
                let mut n = 0;
                let mut first = true;
                while let Some(d) = chars.peek().and_then(|d| d.to_digit(10)) {
                    let more = n * 10 + d as usize;
                    if !first && more >= groups {
                        break;
                    }
                    (n, first) = (more, false);
                    chars.next();
                }
                out.push_str(&format!("${{{n}}}"));
            }
            '$' if chars.peek() == Some(&'{') => out.push('$'),
            '$' => out.push_str("$$"),
            other => out.push(other),
        }
    }
    out
}

type Regexes = crate::util::Compiled<rdb_common::sync::Arc<crate::util::Groups>>;
static REGEXES: rdb_common::sync::LazyLock<rdb_common::sync::Mutex<Regexes>> =
    rdb_common::sync::LazyLock::new(Default::default);

/// Forgets compiled expressions, for the governor (which does not wait for them); about how many bytes.
pub fn shrink_regexes(bytes: usize) -> usize {
    REGEXES.try_lock().map_or(0, |mut c| c.shrink(bytes))
}

/// Compiles a processor regex once and reuses it across documents (bounded cache).
pub(crate) fn cached_regex(pattern: &str) -> Result<rdb_common::sync::Arc<crate::util::Groups>, regex::Error> {
    use rdb_common::sync::Arc;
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

/// As [`cached_regex`], of an expression of Java; what Java alone has is left to the library to refuse.
pub(crate) fn cached_java(pattern: &str) -> Result<rdb_common::sync::Arc<crate::util::Groups>, regex::Error> {
    let cache = &*REGEXES;
    let key = format!("java {pattern}");
    if let Some(re) = cache.lock().ok().and_then(|c| c.get(&key)) {
        return Ok(re);
    }
    let Ok(Ok(re)) = crate::esql::fun::java_regex(pattern) else {
        return cached_regex(pattern);
    };
    let (bytes, re) = (re.bytes, rdb_common::sync::Arc::new(re));
    if let Ok(mut c) = cache.lock() {
        c.insert(key, re.clone(), bytes);
    }
    Ok(re)
}

/// What takes the characters `trim` (as in the brackets of an expression) from both ends of a text.
pub(crate) fn trimmer(trim: &str) -> Result<rdb_common::sync::Arc<crate::util::Groups>, String> {
    cached_regex(&format!("^[{trim}]+|[{trim}]+$")).map_err(|e| e.to_string())
}

fn trimmed(text: &str, by: Option<&crate::util::Groups>) -> String {
    let Some(by) = by else { return text.to_string() };
    let (mut out, mut at) = (String::new(), 0);
    for m in by.get().find_iter(text) {
        out.push_str(&text[at..m.start()]);
        at = m.end();
    }
    out.push_str(&text[at..]);
    out
}

/// The parts of a text as Java's `Pattern.split` gives them: at most `limit` (0: any number, without the empty ones at
/// the end).
fn java_split<'t>(re: &crate::util::Groups, text: &'t str, limit: usize) -> Vec<&'t str> {
    let mut parts: Vec<&str> = Vec::new();
    let (mut at, mut found) = (0, false);
    for m in re.get().find_iter(text) {
        // (no empty part before a match of nothing at the start)
        if m.end() == 0 {
            continue;
        }
        if limit > 0 && parts.len() + 1 == limit {
            break;
        }
        // (its place here, then a value of its own)
        crate::memgov::made(m.start() - at + 128, "<ingest>");
        found = true;
        parts.push(&text[at..m.start()]);
        at = m.end();
    }
    parts.push(&text[at..]);
    if limit == 0 && found {
        while parts.last() == Some(&"") {
            parts.pop();
        }
    }
    parts
}

fn convert(v: &J, to: &str, field: &str) -> EsResult<J> {
    // (a `float` holds what a float can; what JSON has no number for is a text)
    let as_kept = |x: f64| {
        let x = match to {
            "float" => format!("{:?}", x as f32).parse().unwrap_or(x),
            _ => x,
        };
        serde_json::Number::from_f64(x)
            .map(J::Number)
            .unwrap_or_else(|| J::String(crate::util_fmt::java_double_string(x)))
    };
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
            J::Number(n) => as_kept(n.as_f64().unwrap_or(0.0)),
            _ => as_kept(crate::util_fmt::parse_java_double(&s).ok_or_else(fail)?),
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
        "string" => match v {
            J::Null => J::String(s),
            _ => J::String(crate::mustache::text_of(v)),
        },
        "auto" => {
            // (only a text may say that it is something else)
            let J::String(s) = v else { return Ok(v.clone()) };
            if s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("false") {
                return Ok(J::Bool(s.eq_ignore_ascii_case("true")));
            }
            let as_number = ["integer", "long", "float"]
                .iter()
                .find_map(|to| convert(v, to, field).ok());
            as_number.unwrap_or_else(|| v.clone())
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

/// The script of a `script` processor, without what every processor has beside it.
fn script_of(cfg: &J) -> J {
    const SCRIPT: [&str; 6] = ["source", "inline", "id", "params", "lang", "options"];
    let all = cfg.as_object().into_iter().flatten();
    let own = all.filter(|(k, _)| SCRIPT.contains(&k.as_str()));
    J::Object(own.map(|(k, v)| (k.clone(), v.clone())).collect())
}

/// Why a date processor does not read `v` by the last of its formats.
fn unreadable_date(v: &J, formats: &[&str]) -> EsError {
    let v = text(v);
    let why = match formats.last() {
        None | Some(&"TAI64N") => None,
        Some(&("UNIX" | "UNIX_MS")) => Some(("number_format_exception", format!("For input string: \"{v}\""))),
        Some(f) => {
            let f = if *f == "ISO8601" { "iso8601" } else { f };
            let why = format!("failed to parse date field [{v}] with format [{f}]");
            Some(("illegal_argument_exception", why))
        }
    };
    let mut e = failed(format!("unable to parse date [{v}]"));
    e.extra
        .extend(why.map(|(typ, why)| ("caused_by".to_string(), json!({"type": typ, "reason": why}))));
    e
}

/// The document as a script sees it: the fields with the metadata next to them.
fn script_ctx(doc: &J) -> J {
    let mut ctx = doc["_source"].as_object().cloned().unwrap_or_default();
    for k in SCRIPTED {
        if let Some(v) = doc.get(k) {
            ctx.insert(k.to_string(), v.clone());
        }
    }
    J::Object(ctx)
}

/// Gives `ctx`, what a script saw of `doc`, the metadata that `doc` has now.
fn told_of(ctx: &crate::painless::V, doc: &J) {
    for k in SCRIPTED {
        ctx.set_entry(k, doc.get(k).map(crate::painless::V::from_json));
    }
}

/// Whether the processor changes nothing but the item of the `foreach` around it: what was seen of the rest stays true.
fn only_item(kind: &str, cfg: &J) -> bool {
    const PLAIN: [&str; 11] = [
        "set",
        "remove",
        "convert",
        "uppercase",
        "lowercase",
        "trim",
        "gsub",
        "split",
        "join",
        "html_strip",
        "bytes",
    ];
    let inside = |k: &str| match cfg.get(k) {
        None => true,
        Some(f) => f
            .as_str()
            .is_some_and(|f| f.starts_with("_ingest._value.") || f == "_ingest._value"),
    };
    // (`keep` of `remove` names what stays of the document)
    PLAIN.contains(&kind)
        && cfg["field"].is_string()
        && ["field", "target_field"].into_iter().all(inside)
        && cfg.get("on_failure").is_none()
}

/// Whether nothing in the text of a script can change what it is given. (`false`: it may be that something does.)
fn only_reads(src: &str) -> bool {
    let mut b = src.bytes().peekable();
    let mut last = b' ';
    while let Some(c) = b.next() {
        let next = b.peek().copied().unwrap_or(b' ');
        match c {
            b'=' if next == b'=' => {
                b.next();
            }
            b'=' if !matches!(last, b'!' | b'<' | b'>') => return false,
            b'+' | b'-' if next == c => return false,
            _ => {}
        }
        last = c;
    }
    const CHANGES: [&str; 17] = [
        ".add", ".put", ".set", ".remove", ".clear", ".sort", ".replace", ".merge", ".compute", ".retain", ".reverse",
        ".shuffle", ".swap", ".fill", ".pop", ".push", ".poll",
    ];
    // (a name may stand apart from its dot)
    let src: String = src.chars().filter(|c| !c.is_whitespace()).collect();
    let shifts = src.contains("<<=") || src.contains(">>=");
    !shifts && !CHANGES.iter().any(|c| src.contains(c)) && !src.contains("/*") && !src.contains("//")
}

/// The condition of a processor (`if`): a Painless expression over the document.
fn condition(cond: &J, doc: &mut J, cx: &Cx<'_>) -> EsResult<bool> {
    let def = match cond {
        J::String(_) => std::borrow::Cow::Borrowed(cond),
        _ => std::borrow::Cow::Owned(cx.srv.script_def(cond)?),
    };
    let (program, params) = crate::painless::parsed_kept(&def, &crate::painless::context::CONDITION)?;
    let reads = only_reads(def.as_str().or_else(|| def["source"].as_str()).unwrap_or("="));
    let live = cx.run.live.borrow().clone();
    let kept = live.or_else(|| cx.run.seen.borrow().clone()).filter(|_| reads);
    let ctx = match kept {
        Some(ctx) => {
            told_of(&ctx, doc);
            ctx
        }
        None => {
            cx.run.settle(doc)?;
            crate::painless::V::from_json(&script_ctx(doc))
        }
    };
    let ctx = if reads { ctx } else { ctx.sealed() };
    let before = (!reads).then(|| ctx.to_json());
    let out = program.run(vec![
        ("ctx", ctx.clone()),
        ("params", crate::painless::V::params(&params)),
    ]);
    // (what was changed all the same)
    if out.is_ok() && before.is_some_and(|b| b != ctx.to_json()) {
        return Err(EsError::new(
            400,
            "script_exception",
            "runtime error: Mutating ingest documents in conditionals is not supported",
        ));
    }
    if reads && cx.run.live.borrow().is_none() {
        *cx.run.seen.borrow_mut() = Some(ctx);
    }
    match out?.to_json() {
        J::Bool(b) => Ok(b),
        other => Err(failed(format!("[if] must return a boolean, got [{other}]"))),
    }
}

/// JSON in a text. `strict`: nothing may follow it. A key may be there twice only where `twice` says so.
fn url_decoded(s: &str) -> EsResult<J> {
    let mut out = Vec::with_capacity(s.len());
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hex = b
                    .get(i + 1..i + 3)
                    .ok_or_else(|| failed("URLDecoder: Incomplete trailing escape (%) pattern"))?;
                let digit = |c: u8| (c as char).to_digit(16);
                let (Some(high), Some(low)) = (digit(hex[0]), digit(hex[1])) else {
                    return Err(failed("URLDecoder: Illegal hex characters in escape (%) pattern"));
                };
                out.push((high * 16 + low) as u8);
                i += 2;
            }
            b'+' => out.push(b' '),
            c => out.push(c),
        }
        i += 1;
    }
    Ok(J::String(String::from_utf8_lossy(&out).into_owned()))
}

/// A size such as `1.5kb` in bytes, rounded up.
fn size_in_bytes(s: &str) -> EsResult<J> {
    let t = s.trim().to_ascii_lowercase();
    // (the only numbers without a unit)
    if matches!(t.as_str(), "-1" | "0") {
        return Ok(J::from(if t == "0" { 0 } else { -1 }));
    }
    let wrong = |typ: &str, more: &str, why: Option<String>| {
        let mut e = bad(format!("failed to parse setting [Ingest Field] with value [{s}]{more}"));
        let cause = why.map(|why| ("caused_by".into(), json!({"type": typ, "reason": why})));
        e.extra.extend(cause);
        e
    };
    let units = [
        ("kb", 1),
        ("mb", 2),
        ("gb", 3),
        ("tb", 4),
        ("pb", 5),
        ("k", 1),
        ("m", 2),
        ("g", 3),
        ("t", 4),
        ("p", 5),
        ("b", 0),
    ];
    let Some((n, power)) = units.iter().find_map(|(u, p)| Some((t.strip_suffix(u)?.trim(), *p))) else {
        return Err(wrong("", " as a size in bytes: unit is missing or unrecognized", None));
    };
    let one = 1i128 << (10 * power);
    let no_number = || {
        let why = match n {
            "" => "empty String".to_string(),
            n => format!("For input string: \"{n}\""),
        };
        wrong("number_format_exception", "", Some(why))
    };
    let bytes = match n.parse::<i64>() {
        Ok(n) => i128::from(n) * one,
        Err(_) if power == 0 => return Err(no_number()),
        Err(_) => {
            // (`nan` and `inf` are numbers for Rust alone)
            let x: f64 = n.parse().ok().filter(|_| !n.contains('n')).ok_or_else(no_number)?;
            let plain = n.trim_start_matches('+').split_once('.');
            match plain.filter(|(a, b)| [a, b].iter().all(|p| p.bytes().all(|b| b.is_ascii_digit()))) {
                _ if x < 0.0 => return Err(wrong("", "", None)),
                Some((_, after)) if after.len() > 2 => {
                    return Err(bad(format!(
                        "failed to parse setting [Ingest Field] with more than two decimals in value [{s}]"
                    )))
                }
                // (hundredths, as whole numbers: a double has not all of them)
                Some(_) if x < 1e15 => (((x * 100.0).round() as i128) * one + 99) / 100,
                _ => (x * one as f64).ceil() as i128,
            }
        }
    };
    let illegal = |why: String| wrong("illegal_argument_exception", " as a size in bytes", Some(why));
    match i64::try_from(bytes) {
        Ok(n) if n < -1 => Err(illegal(format!("Values less than -1 bytes are not supported: {s}"))),
        Ok(n) => Ok(J::from(n)),
        Err(_) => Err(illegal(format!(
            "Values greater than {} bytes are not supported: {s}",
            i64::MAX
        ))),
    }
}

/// What a processor makes of a value, for `Processors` of Painless; only for those that ask nothing of the node.
pub fn by_script(kind: &str, v: J, cfg: J) -> EsResult<J> {
    match kind {
        "json" => match &v {
            J::String(s) => json_of(s, flag(&cfg, "strict_json_parsing", true), false),
            v if prints_as_json(v) => Ok(v.clone()),
            v => json_of(&crate::mustache::text_of(v), true, false),
        },
        "bytes" => size_in_bytes(&crate::mustache::text_of(&v)),
        "urldecode" => url_decoded(&crate::mustache::text_of(&v)),
        _ => {
            let url = crate::mustache::text_of(&v);
            let parts = uri_parts(&url).ok_or_else(|| failed(format!("unable to parse URI [{url}]")))?;
            Ok(J::Object(parts))
        }
    }
}

fn json_of(text: &str, strict: bool, twice: bool) -> EsResult<J> {
    use serde::de::{DeserializeSeed, Deserializer, Error, MapAccess, SeqAccess, Visitor};
    struct Value(bool);
    impl<'de> DeserializeSeed<'de> for Value {
        type Value = J;
        fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<J, D::Error> {
            d.deserialize_any(self)
        }
    }
    impl<'de> Visitor<'de> for Value {
        type Value = J;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a JSON value")
        }
        fn visit_bool<E>(self, v: bool) -> Result<J, E> {
            Ok(J::Bool(v))
        }
        fn visit_i64<E>(self, v: i64) -> Result<J, E> {
            Ok(v.into())
        }
        fn visit_u64<E>(self, v: u64) -> Result<J, E> {
            Ok(v.into())
        }
        fn visit_f64<E>(self, v: f64) -> Result<J, E> {
            Ok(v.into())
        }
        fn visit_str<E>(self, v: &str) -> Result<J, E> {
            Ok(v.into())
        }
        fn visit_unit<E>(self) -> Result<J, E> {
            Ok(J::Null)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut a: A) -> Result<J, A::Error> {
            let mut out = Vec::new();
            while let Some(v) = a.next_element_seed(Value(self.0))? {
                out.push(v);
            }
            Ok(J::Array(out))
        }
        fn visit_map<A: MapAccess<'de>>(self, mut a: A) -> Result<J, A::Error> {
            let mut out = Map::new();
            while let Some(k) = a.next_key::<String>()? {
                if !self.0 && out.contains_key(&k) {
                    return Err(A::Error::custom(format!("Duplicate field '{k}'")));
                }
                let v = a.next_value_seed(Value(self.0))?;
                out.insert(k, v);
            }
            Ok(J::Object(out))
        }
    }
    if text.trim_matches([' ', '\t', '\r', '\n']).is_empty() {
        return Ok(J::Null);
    }
    let zeros = crate::jsonin::whole_zeros(text.as_bytes());
    let mut d = crate::jsonin::reader(&zeros);
    let v = Value(twice).deserialize(&mut d).map_err(|e| {
        let (typ, why) = if e.is_eof() {
            ("x_content_e_o_f_exception", "Unexpected end of file".to_string())
        } else {
            let why = e.to_string();
            let why = why.rsplit_once(" at line ").map_or(why.as_str(), |w| w.0);
            ("x_content_parse_exception", why.to_string())
        };
        EsError::new(400, typ, format!("[{}:{}] {why}", e.line(), e.column()))
    })?;
    // (a word that only begins like `true` is another one)
    let start = text.trim_start();
    let longer = |w: &&str| {
        start
            .strip_prefix(*w)
            .is_some_and(|r| r.starts_with(char::is_alphanumeric))
    };
    if ["true", "false", "null"].iter().any(longer) {
        let why = "Unrecognized token: was expecting a JSON value";
        return Err(EsError::new(400, "x_content_parse_exception", why));
    }
    if strict && d.end().is_err() {
        return Err(failed(format!(
            "The input {text} is not valid JSON and the strict_json_parsing parameter is true"
        )));
    }
    Ok(v)
}

/// Whether Java prints the value as the JSON it is: numbers, `true` and `null`, and lists of them.
fn prints_as_json(v: &J) -> bool {
    match v {
        J::Array(a) => a.iter().all(prints_as_json),
        J::Object(_) | J::String(_) => false,
        _ => true,
    }
}

/// `new` into `old`, objects into one another.
fn merge_into(old: &mut J, new: J) {
    match (old, new) {
        (J::Object(o), J::Object(n)) => {
            for (k, v) in n {
                match o.get_mut(&k) {
                    Some(there) => merge_into(there, v),
                    None => {
                        o.insert(k, v);
                    }
                }
            }
        }
        (old, new) => *old = new,
    }
}

/// The cells of a line of CSV, as Elasticsearch's `CsvParser` reads them, at most `most`.
fn csv_cells(line: &str, sep: char, quote: char, trim: bool, most: usize) -> EsResult<Vec<String>> {
    let blank = |c: char| trim && matches!(c, ' ' | '\t');
    let mut cells = Vec::new();
    let mut rest = line.char_indices().peekable();
    while cells.len() < most {
        while rest.next_if(|(_, c)| blank(*c) && *c != sep).is_some() {}
        let mut cell = String::new();
        let mut more = false;
        if rest.next_if(|(_, c)| *c == quote).is_some() {
            loop {
                match rest.next() {
                    None => return Err(failed("Unmatched quote")),
                    Some((_, c)) if c != quote => cell.push(c),
                    Some(_) if rest.next_if(|(_, c)| *c == quote).is_some() => cell.push(quote),
                    Some(_) => break,
                }
            }
            for (i, c) in rest.by_ref() {
                if c == sep {
                    more = true;
                    break;
                }
                if !blank(c) {
                    return Err(failed(format!("Character '{c}' after quoted field at {i}")));
                }
            }
        } else {
            for (i, c) in rest.by_ref() {
                if c == sep {
                    more = true;
                    break;
                }
                if c == quote || matches!(c, '\n' | '\r') {
                    return Err(failed(format!("Illegal character inside unquoted field at {i}")));
                }
                cell.push(c);
            }
            if trim {
                cell.truncate(cell.trim_end_matches([' ', '\t']).len());
            }
        }
        cells.push(cell);
        if !more {
            break;
        }
    }
    Ok(cells)
}

/// Removes the fields that are neither in `keep` nor on the way to one that is.
fn keep_only(o: &mut Map<String, J>, before: &str, keep: &[String]) {
    o.retain(|k, v| {
        // (fields are named by path, and a key with a dot in it is not reachable as one)
        if k.contains('.') {
            return true;
        }
        let path = format!("{before}{k}");
        if keep.contains(&path) {
            return true;
        }
        let below = format!("{path}.");
        if !keep.iter().any(|f| f.starts_with(&below)) {
            return false;
        }
        if let J::Object(inner) = v {
            keep_only(inner, &below, keep);
        }
        true
    });
}

fn run_processors(list: &[J], doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    let n = cx.run.nested.get();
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
    let _back = Back(&cx.run.nested, n);
    cx.run.nested.set(n + 1);
    run_list(list, doc, cx)
}

/// The document took more memory than there is: that is no failure of a processor, and no handler of one goes on with
/// the document, half changed as it is.
fn ends_all(e: &EsError) -> bool {
    e.typ == "circuit_breaking_exception" || e.typ == OUT_OF_TIME
}

impl Cx<'_> {
    /// A processor of this pipeline failed: unless the error came from one before it.
    fn failed_in(&self, kind: &str, cfg: &J) {
        self.run.origin.borrow_mut().get_or_insert_with(|| Origin {
            kind: kind.to_string(),
            tag: opt_str(cfg, "tag").map(String::from),
            pipeline: self.pipeline.to_string(),
        });
    }
}

/// Runs the handlers of a failure: `_ingest.on_failure_*` says to them, and to no processor after them, what it was.
fn handled(handlers: &[J], e: EsError, doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    let from = cx.run.origin.take();
    // (of a script the cause, not that it is one)
    let message = match e.reason.strip_prefix("runtime error: ") {
        Some(cause) if e.typ == "script_exception" => cause.to_string(),
        // (of a file that cannot be read why)
        _ if e.typ == "parse_exception" && e.reason.starts_with("Error parsing document in field [") => {
            let mut why = e.extra.iter().find(|(k, _)| k == "caused_by").map(|(_, c)| c);
            while let Some(c) = why.and_then(|w| w.get("caused_by")) {
                why = Some(c);
            }
            why.and_then(|w| w["reason"].as_str())
                .map_or(e.reason.clone(), String::from)
        }
        _ => e.reason,
    };
    let (kind, tag, pipeline) = match from {
        Some(o) => (Some(o.kind), o.tag, Some(o.pipeline)),
        None => (None, None, None),
    };
    let text = |t: Option<String>| t.map_or(J::Null, J::String);
    let told = [
        ("on_failure_message", J::String(message)),
        ("on_failure_processor_type", text(kind)),
        ("on_failure_processor_tag", text(tag)),
        ("on_failure_pipeline", text(pipeline)),
    ];
    let names = told.each_ref().map(|t| t.0);
    if let Some(o) = doc["_ingest"].as_object_mut() {
        o.extend(told.map(|(k, v)| (k.to_string(), v)));
    }
    cx.run.seen.take();
    let done = run_processors(handlers, doc, cx);
    if let Some(o) = doc["_ingest"].as_object_mut() {
        o.retain(|k, _| !names.contains(&k.as_str()));
    }
    cx.run.seen.take();
    done
}

fn run_list(list: &[J], doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    for p in list {
        cx.run.ran.set(cx.run.ran.get() + 1);
        if cx.run.ran.get() > MAX_RUN {
            return Err(bad(format!(
                "the document went through more than [{MAX_RUN}] processors"
            )));
        }
        on_time(cx.run.until)?;
        // (a processor may double what the one before made)
        crate::memgov::check_search("<ingest>")?;
        let (kind, cfg) = p
            .as_object()
            .and_then(|o| o.iter().next())
            .ok_or_else(|| bad("a processor must be an object with one key"))?;
        if let Some(cond) = cfg.get("if").filter(|c| !c.is_null()) {
            // (a condition that fails is no failure of its processor: nothing of that one handles it)
            let holds = crate::api::guarded_reading(|| condition(cond, doc, cx));
            if !holds.inspect_err(|_| cx.failed_in("conditional", cfg))? {
                cx.run.tell(kind, cfg, "skipped", None, None);
                continue;
            }
        }
        if !only_item(kind, cfg) {
            cx.run.seen.take();
        }
        // (a called pipeline comes before its processors, whose results say the rest)
        let calls = kind == "pipeline";
        let before = cx.run.told.borrow().as_ref().map_or(0, Vec::len);
        if calls {
            cx.run.tell(kind, cfg, "success", None, None);
        }
        // (of a loop only itself is told, not each round)
        let quiet = (kind == "foreach").then(|| cx.run.told.take());
        let done = crate::api::guarded_reading(|| run_one(kind, cfg, doc, cx));
        if let Some(told) = quiet {
            *cx.run.told.borrow_mut() = told;
        }
        match done {
            Ok(step) => {
                if !calls {
                    match step {
                        Step::Drop => cx.run.tell(kind, cfg, "dropped", None, None),
                        _ => cx.run.tell(kind, cfg, "success", Some(doc), None),
                    }
                }
                if !matches!(step, Step::Next) {
                    return Ok(step);
                }
            }
            Err(e) if ends_all(&e) => return Err(e),
            Err(e) => {
                let ignored = flag(cfg, "ignore_failure", false);
                // (of a called pipeline only when it failed itself, not a processor of it)
                let own = cx
                    .run
                    .told
                    .borrow()
                    .as_ref()
                    .is_some_and(|t| t.len() == before + calls as usize);
                if own {
                    if calls {
                        cx.run.told.borrow_mut().as_mut().and_then(Vec::pop);
                    }
                    match ignored {
                        true => cx.run.tell(kind, cfg, "error_ignored", Some(doc), Some(&e)),
                        false => cx.run.tell(kind, cfg, "error", None, Some(&e)),
                    }
                }
                if ignored {
                    cx.run.origin.take();
                    continue;
                }
                cx.failed_in(kind, cfg);
                match cfg.get("on_failure").and_then(|x| x.as_array()) {
                    Some(handlers) => match handled(handlers, e, doc, cx)? {
                        Step::Next => {}
                        stop => return Ok(stop),
                    },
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
            let field = render(need_str(kind, cfg, "field")?, doc)?;
            let value = match (cfg.get("value"), opt_str(cfg, "copy_from")) {
                (Some(v), None) => render_value(v, doc, escape_of(cfg))?,
                (None | Some(J::Null), Some(from)) => match get(doc, from) {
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
            if let Some(keep) = cfg.get("keep").filter(|k| !k.is_null()) {
                let wrong = || bad("[keep] property isn't a string or a list of strings");
                let text = |x: &J| x.as_str().map(String::from);
                let keep: Vec<String> = match keep {
                    J::Array(a) => a.iter().map(text).collect::<Option<_>>().ok_or_else(wrong)?,
                    one => vec![text(one).ok_or_else(wrong)?],
                };
                let keep: Vec<String> = keep.iter().map(|k| render(k, doc)).collect::<EsResult<_>>()?;
                if let Some(src) = doc["_source"].as_object_mut() {
                    keep_only(src, "", &keep);
                }
                return Ok(Step::Next);
            }
            let fields: Vec<String> = match cfg.get("field") {
                Some(J::String(s)) => vec![s.clone()],
                Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
                _ => return Err(bad("[field] required property is missing")),
            };
            for f in fields {
                let f = render(&f, doc)?;
                check_path(&f)?;
                if matches!(f.as_str(), "_index" | "_version") {
                    return Err(failed(format!("{f} cannot be removed")));
                }
                if remove(doc, &f).is_none() && !ignore_missing {
                    return Err(missing_field(doc, &f));
                }
            }
        }
        "rename" => {
            let (from, to) = (
                render(need_str(kind, cfg, "field")?, doc)?,
                render(need_str(kind, cfg, "target_field")?, doc)?,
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
            // (what cannot go there stays where it was)
            if let Err(back) = put(doc, &to, v) {
                let (e, v) = *back;
                set(doc, &from, v)?;
                return Err(e);
            }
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
        "trim" => map_string(doc, cfg, kind, |s| {
            Ok(J::String(s.trim_matches(|c| c <= ' ').to_string()))
        })?,
        "urldecode" => map_string(doc, cfg, kind, url_decoded)?,
        "html_strip" => map_string(doc, cfg, kind, |s| Ok(J::String(crate::htmlstrip::strip(s))))?,
        "bytes" => map_string(doc, cfg, kind, size_in_bytes)?,
        "gsub" => {
            let re = cached_java(need_str(kind, cfg, "pattern")?)
                .map_err(|e| bad(format!("[pattern] Invalid regex pattern. {e}")))?;
            let replacement = java_replacement(need_str(kind, cfg, "replacement")?, re.groups());
            let missing = missing_group(&replacement, &re);
            let re = re.get();
            // (without a group in it the replacement is text, and the groups need not be found)
            let plain = (!replacement.contains('$')).then_some(replacement.as_str());
            map_string(doc, cfg, kind, |s| {
                if let Some(g) = missing.as_ref().filter(|_| re.is_match(s)) {
                    return Err(failed(format!("No group {g}")));
                }
                let mut out = String::new();
                let mut at = 0;
                let mut add = |from: usize, to: usize, with: &str| {
                    grows(out.len(), from - at + with.len());
                    out.push_str(&s[at..from]);
                    out.push_str(with);
                    at = to;
                };
                match plain {
                    Some(with) => crate::util::java_matches(s, |from| re.captures_at(s, from))
                        .filter_map(|c| c.get(0))
                        .for_each(|m| add(m.start(), m.end(), with)),
                    None => {
                        for c in crate::util::java_matches(s, |from| re.captures_at(s, from)) {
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
            let re = cached_java(need_str(kind, cfg, "separator")?)
                .map_err(|e| bad(format!("[separator] Invalid regex pattern. {e}")))?;
            // (one more than there can be: none is taken off the end)
            let keep_trailing = flag(cfg, "preserve_trailing", false);
            let field = need_str(kind, cfg, "field")?;
            if let Some(v @ J::Array(_)) = get(doc, field) {
                text_in(field, v)?;
            }
            map_string(doc, cfg, kind, |s| {
                let limit = if keep_trailing { usize::MAX } else { 0 };
                let parts = java_split(&re, s, limit);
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
                let x = match x {
                    J::Null => text(x),
                    x => crate::mustache::text_of(x),
                };
                grows(joined.len(), sep.len() + x.len());
                if i > 0 {
                    joined.push_str(sep);
                }
                joined.push_str(&x);
            }
            set(doc, opt_str(cfg, "target_field").unwrap_or(field), J::String(joined))?;
        }
        "append" => {
            let field = render(need_str(kind, cfg, "field")?, doc)?;
            let value = match (cfg.get("value"), opt_str(cfg, "copy_from")) {
                (None | Some(J::Null), Some(from)) => {
                    let v = get(doc, from).ok_or_else(|| missing_field(doc, from))?;
                    crate::memgov::made(crate::util::json_heap(v), "<ingest>");
                    v.clone()
                }
                (Some(v), _) => render_value(v, doc, escape_of(cfg))?,
                _ => return Err(bad("[value] required property is missing")),
            };
            let mut add: Vec<J> = match value {
                J::Array(a) => a,
                other => vec![other],
            };
            if flag(cfg, "ignore_empty_values", false) {
                add.retain(|v| !v.is_null() && v.as_str() != Some(""));
                if add.is_empty() {
                    return Ok(Step::Next);
                }
            }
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
                    on_time(cx.run.until)?;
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
            let unable = || unreadable_date(&v, &formats);
            let zone = match opt_str(cfg, "timezone") {
                Some(z) => crate::tz::Zone::parse(&render(z, doc)?).ok_or_else(unable)?,
                None => crate::tz::Zone::UTC,
            };
            if let Some(l) = opt_str(cfg, "locale").filter(|l| l.contains("{{")) {
                let l = render(l, doc)?;
                let all = formats.iter().copied().chain(opt_str(cfg, "output_format"));
                if !crate::ingestcheck::english(&l) && all.into_iter().any(crate::ingestcheck::has_words) {
                    return Err(failed(format!("the locale [{l}] is not supported, only English")));
                }
            }
            let (ms, rest) = parse_date_value(&v, &formats, &zone).ok_or_else(unable)?;
            let out_format = opt_str(cfg, "output_format");
            let out_format = Some(out_format.unwrap_or("yyyy-MM-dd'T'HH:mm:ss.SSSXXX"));
            let rendered = crate::datemath::format_nanos(out_format, ms, rest, &zone);
            set(
                doc,
                opt_str(cfg, "target_field").unwrap_or("@timestamp"),
                J::String(rendered),
            )?;
        }
        "script" => {
            let def = cx.srv.script_def(&script_of(cfg))?;
            let (program, params) = crate::painless::parsed_kept(&def, &crate::painless::context::INGEST)?;
            let told = doc.get("_version").is_some_and(|v| !v.is_null() && v != "-3");
            let live = cx.run.live.take();
            let ctx = match &live {
                Some(ctx) => {
                    told_of(ctx, doc);
                    ctx.clone()
                }
                None => crate::painless::V::from_json(&script_ctx(doc)),
            };
            if !told {
                ctx.set_entry("_version", Some(crate::painless::V::from_json(&json!(-3))));
            }
            let done = program.run(vec![
                ("ctx", ctx.clone()),
                ("params", crate::painless::V::params(&params)),
            ]);
            let looping = cx.run.looping.get();
            if looping {
                *cx.run.live.borrow_mut() = Some(ctx.clone());
            }
            // (what it changed stays, also when it failed then)
            let after = match looping {
                true => Ok(SCRIPTED
                    .iter()
                    .filter_map(|k| Some((k.to_string(), ctx.entry(k)?.to_json())))
                    .collect()),
                false => ctx.checked_json().and_then(|after| match after {
                    J::Object(after) => Ok(after),
                    _ => Err(failed("ctx must stay an object")),
                }),
            };
            let mut after: Map<String, J> = match (after, &done) {
                (Ok(after), _) => after,
                (Err(_), Err(e)) => return Err(e.clone()),
                (Err(e), _) => return Err(e),
            };
            if !told && after.get("_version") == Some(&json!(-3)) {
                after.shift_remove("_version");
                after.extend(doc.get("_version").map(|v| ("_version".to_string(), v.clone())));
            }
            for k in SCRIPTED {
                match after.shift_remove(k) {
                    Some(v) => doc[k] = v,
                    None => {
                        if let Some(o) = doc.as_object_mut() {
                            o.shift_remove(k);
                        }
                    }
                }
            }
            if !looping {
                doc["_source"] = J::Object(after);
            }
            done?;
        }
        "drop" => return Ok(Step::Drop),
        "terminate" => return Ok(Step::Terminate),
        "reroute" => {
            reroute(cfg, doc)?;
            return Ok(Step::Reroute);
        }
        "fail" => {
            let message = render(need_str(kind, cfg, "message")?, doc)?;
            return Err(EsError::new(500, "fail_processor_exception", message));
        }
        "pipeline" => {
            let name = render(need_str(kind, cfg, "name")?, doc)?;
            if cx.depth >= MAX_PIPELINE_DEPTH {
                return Err(failed(format!(
                    "Max pipeline depth [{MAX_PIPELINE_DEPTH}] exceeded when calling pipeline [{name}]"
                )));
            }
            match cx.srv.meta_doc("pipelines", &name) {
                Some(p) => {
                    let inner = Cx {
                        run: cx.run,
                        srv: cx.srv,
                        depth: cx.depth + 1,
                        pipeline: &name,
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
            // (each with its key, of an object)
            let items: Vec<(Option<String>, J)> = match v {
                J::Array(a) => a.iter().map(|x| (None, x.clone())).collect(),
                J::Object(o) => o.iter().map(|(k, x)| (Some(k.clone()), x.clone())).collect(),
                other => {
                    return Err(failed(format!(
                        "field [{field}] of type [{}] cannot be cast to a list or map",
                        type_name(other)
                    )))
                }
            };
            let keyed = v.is_object();
            let mut out: Vec<(J, J)> = Vec::with_capacity(items.len());
            let mut done = Ok(Step::Next);
            let around = cx.run.looping.replace(false);
            cx.run.settle(doc)?;
            // (what is there of a `foreach` around this one is back after it)
            let mut of_item = |k: &str, v: J| doc["_ingest"].as_object_mut().and_then(|o| o.insert(k.into(), v));
            let outer_value = of_item("_value", J::Null).unwrap_or(J::Null);
            let outer_key = keyed.then(|| of_item("_key", J::Null)).flatten().unwrap_or(J::Null);
            cx.run
                .looping
                .set(inner["script"].is_object() && inner["script"].get("on_failure").is_none());
            for (key, item) in items {
                if let Some(o) = doc["_ingest"].as_object_mut() {
                    o.insert("_value".into(), item);
                    if let Some(k) = key {
                        o.insert("_key".into(), J::String(k));
                    }
                }
                done = run_processors(std::slice::from_ref(inner), doc, cx);
                if let Some(o) = doc["_ingest"].as_object_mut() {
                    let value = o.insert("_value".into(), J::Null);
                    let key = keyed.then(|| o.insert("_key".into(), J::Null)).flatten();
                    out.push((key.unwrap_or(J::Null), value.unwrap_or(J::Null)));
                }
                if !matches!(done, Ok(Step::Next)) {
                    break;
                }
            }
            if let Some(o) = doc["_ingest"].as_object_mut() {
                o.insert("_value".into(), outer_value);
                if keyed {
                    o.insert("_key".into(), outer_key);
                }
            }
            // (and what one saw of the last item)
            cx.run.seen.take();
            cx.run.looping.set(around);
            cx.run.settle(doc)?;
            match done {
                Ok(Step::Next) => {}
                // the field keeps its items
                Ok(step) => return Ok(step),
                Err(e) => {
                    // (it is this processor that fails, not the one in it)
                    cx.run.origin.take();
                    return Err(e);
                }
            }
            let new = match keyed {
                false => J::Array(out.into_iter().map(|(_, v)| v).collect()),
                true => J::Object(out.into_iter().map(|(k, v)| (text(&k), v)).collect()),
            };
            set(doc, field, new)?;
        }
        "json" => {
            let field = need_str(kind, cfg, "field")?;
            let v = get(doc, field).ok_or_else(|| missing_field(doc, field))?;
            crate::memgov::made(crate::util::json_heap(v), "<ingest>");
            let strict = flag(cfg, "strict_json_parsing", true);
            let twice = flag(cfg, "allow_duplicate_keys", false);
            let parsed: J = match v {
                J::String(s) => json_of(s, strict, twice)?,
                // (anything else is read as Java prints it)
                other if prints_as_json(other) => other.clone(),
                other => json_of(&crate::mustache::text_of(other), strict, twice)?,
            };
            if flag(cfg, "add_to_root", false) {
                let J::Object(o) = parsed else {
                    return Err(failed("cannot add non-map fields to root of document"));
                };
                let merge = opt_str(cfg, "add_to_root_conflict_strategy") == Some("merge");
                for (k, x) in o {
                    if METADATA.contains(&k.as_str()) && k != "_ingest" {
                        doc[&k] = x;
                        continue;
                    }
                    let Some(root) = doc["_source"].as_object_mut() else {
                        break;
                    };
                    match root.get_mut(&k).filter(|_| merge) {
                        Some(there) => merge_into(there, x),
                        None => {
                            root.insert(k, x);
                        }
                    }
                }
            } else {
                set(doc, opt_str(cfg, "target_field").unwrap_or(field), parsed)?;
            }
        }
        "kv" => {
            let field = need_str(kind, cfg, "field")?;
            let (field_split, value_split) = (need_str(kind, cfg, "field_split")?, need_str(kind, cfg, "value_split")?);
            let fs = cached_java(field_split).map_err(|e| bad(format!("[field_split] {e}")))?;
            let vs = cached_java(value_split).map_err(|e| bad(format!("[value_split] {e}")))?;
            let field = render(field, doc)?;
            let Some(v) = read(doc, &field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let s = text_in(&field, v)?.to_string();
            let prefix = opt_str(cfg, "prefix").unwrap_or("");
            let target = opt_str(cfg, "target_field").map(|t| render(t, doc)).transpose()?;
            let wanted = |k: &str| -> bool {
                let list = |key: &str| cfg.get(key).and_then(|x| x.as_array());
                list("include_keys").is_none_or(|a| a.iter().any(|x| x.as_str() == Some(k)))
                    && !list("exclude_keys").is_some_and(|a| a.iter().any(|x| x.as_str() == Some(k)))
            };
            let trim = |key: &str| match opt_str(cfg, key).filter(|t| !t.is_empty()) {
                Some(t) => trimmer(t).map(Some).map_err(|e| bad(format!("[{key}] {e}"))),
                None => Ok(None),
            };
            let (trim_key, trim_value) = (trim("trim_key")?, trim("trim_value")?);
            let strip = flag(cfg, "strip_brackets", false);
            for (i, pair) in java_split(&fs, &s, 0).into_iter().enumerate() {
                if i % 64 == 0 {
                    on_time(cx.run.until)?;
                }
                let parts = java_split(&vs, pair, 2);
                let [k, mut val] = parts[..] else {
                    return Err(failed(format!(
                        "field [{field}] does not contain value_split [{value_split}]"
                    )));
                };
                let k = trimmed(k, trim_key.as_deref());
                if !wanted(&k) {
                    continue;
                }
                if strip {
                    val = val.strip_prefix(['(', '[', '<', '"', '\'']).unwrap_or(val);
                    val = val.strip_suffix([')', ']', '>', '"', '\'']).unwrap_or(val);
                }
                let path = match &target {
                    Some(t) => format!("{t}.{prefix}{k}"),
                    None => format!("{prefix}{k}"),
                };
                append(doc, &path, J::String(trimmed(val, trim_value.as_deref())))?;
            }
        }
        "dissect" => {
            let field = need_str(kind, cfg, "field")?;
            let pattern = need_str(kind, cfg, "pattern")?;
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let s = text_in(field, v)?.to_string();
            let pattern = crate::dissect::Dissect::parse(pattern).map_err(bad)?;
            let found = pattern.fields(&s, opt_str(cfg, "append_separator").unwrap_or(""));
            for (k, val) in found.map_err(|e| EsError::new(400, "find_match", e))? {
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
            let s = text_in(field, v)?.to_string();
            let trim = flag(cfg, "trim", false);
            let cells = csv_cells(&s, sep, quote, trim, targets.len())?;
            for (name, cell) in targets.iter().zip(cells) {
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
            let within = opt_str(cfg, "path").filter(|p| !p.is_empty());
            let before = within.map_or(String::new(), |p| format!("{p}."));
            let holder = match within {
                Some(p) => get(doc, p).ok_or_else(|| missing_field(doc, p))?,
                None => &doc["_source"],
            };
            let Some(o) = holder.as_object() else {
                return Err(failed(format!(
                    "field [{}] of type [{}] cannot be cast to [java.util.Map]",
                    within.unwrap_or(""),
                    type_name(holder)
                )));
            };
            let fields: Vec<String> = if field == "*" {
                // (a key that begins with its dot is no path)
                o.keys()
                    .filter(|k| k.find('.').is_some_and(|i| i > 0))
                    .cloned()
                    .collect()
            } else {
                o.keys().filter(|k| *k == field).cloned().collect()
            };
            let replace = flag(cfg, "override", false);
            // (they are taken out of the object at once: one by one, each would move all that come after it)
            let mut gone = std::collections::HashSet::new();
            let mut one = |doc: &mut J, f: String| -> EsResult<()> {
                on_time(cx.run.until)?;
                let path = format!("{before}{f}");
                let there = get(doc, &path).is_some();
                if !there {
                    // a value on the way is not lost for it
                    let dots = path.match_indices('.').map(|(i, _)| &path[..i]);
                    for part in dots {
                        match get(doc, part) {
                            None => break,
                            Some(J::Object(_)) => {}
                            Some(_) => {
                                return Err(failed(format!(
                                    "cannot expand [{path}], because [{part}] is not an object field, but a value field"
                                )))
                            }
                        }
                    }
                }
                check_path(&path)?;
                let holder = match within {
                    Some(p) => get_mut(doc, p),
                    None => doc.get_mut("_source"),
                };
                let Some(v) = holder.and_then(|h| h.as_object_mut()).and_then(|o| o.get_mut(&f)) else {
                    return Ok(());
                };
                let v = v.take();
                let done = match !there || replace {
                    true => put(doc, &path, v),
                    false => put_more(doc, &path, v),
                };
                done.map_err(|back| {
                    let (e, v) = *back;
                    // (what cannot go there stays where it was)
                    let holder = match within {
                        Some(p) => get_mut(doc, p),
                        None => doc.get_mut("_source"),
                    };
                    if let Some(there) = holder.and_then(|h| h.get_mut(&f)) {
                        *there = v;
                    }
                    e
                })?;
                gone.insert(f);
                Ok(())
            };
            let done = fields.into_iter().try_for_each(|f| one(doc, f));
            let holder = match within {
                Some(p) => get_mut(doc, p),
                None => doc.get_mut("_source"),
            };
            if let Some(o) = holder.and_then(|h| h.as_object_mut()) {
                o.retain(|k, _| !gone.contains(k));
            }
            done?;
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
            let whole = |v: &J| v.as_i64().map(i128::from).or_else(|| v.as_u64().map(i128::from));
            a.sort_by(|x, y| match (x.as_f64(), y.as_f64()) {
                (Some(_), Some(_)) if whole(x).is_some() && whole(y).is_some() => whole(x).cmp(&whole(y)),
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
            let custom = crate::grok::Definitions::of(cfg);
            let patterns = cfg["patterns"].as_array().into_iter().flatten();
            let mut matched = None;
            for (i, p) in patterns.enumerate() {
                let g = crate::grok::Grok::compile(p.as_str().unwrap_or_default(), &custom).map_err(failed)?;
                if let Some(caps) = g.captures(&value).map_err(failed)? {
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
            if flag(cfg, "trace_match", false) {
                set(doc, "_ingest._grok_match_index", J::String(i.to_string()))?;
            }
        }
        "redact" => {
            let field = need_str(kind, cfg, "field")?;
            let v = match get(doc, field) {
                None | Some(J::Null) if flag(cfg, "ignore_missing", true) => return Ok(Step::Next),
                None | Some(J::Null) => return Err(failed(format!("field [{field}] is null or missing"))),
                Some(v) => v,
            };
            let J::String(value) = v else {
                return Err(failed(format!(
                    "field [{field}] of type [{}] cannot be cast to [java.lang.String]",
                    type_name(v)
                )));
            };
            let patterns = crate::grok::Grok::list(cfg)?;
            let around = (
                opt_str(cfg, "prefix").unwrap_or("<"),
                opt_str(cfg, "suffix").unwrap_or(">"),
            );
            let new = crate::redact::redact(value, &patterns, around, || on_time(cx.run.until))?;
            if let Some(new) = new.filter(|n| n != value) {
                set(doc, field, J::String(new))?;
                if flag(cfg, "trace_redact", false) {
                    set(doc, "_ingest._redact", json!({"_is_redacted": true}))?;
                }
            }
        }
        "uri_parts" => {
            let field = need_str(kind, cfg, "field")?;
            let Some(v) = read(doc, field, ignore_missing)? else {
                return Ok(Step::Next);
            };
            let original = text_in(field, v)?.to_string();
            let mut parts = uri_parts(&original).ok_or_else(|| failed(format!("unable to parse URI [{original}]")))?;
            if flag(cfg, "keep_original", true) {
                parts.insert("original".into(), J::String(original));
            }
            // (before the target is there: one path may lie in the other)
            if flag(cfg, "remove_if_successful", false) {
                remove(doc, field);
            }
            set(doc, opt_str(cfg, "target_field").unwrap_or("url"), J::Object(parts))?;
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
            let prefix = render(opt_str(cfg, "index_name_prefix").unwrap_or(""), doc)?;
            let name_format = render(opt_str(cfg, "index_name_format").unwrap_or("yyyy-MM-dd"), doc)?;
            let zone_text = opt_str(cfg, "timezone").unwrap_or("UTC");
            let zone = crate::tz::Zone::parse(zone_text)
                .ok_or_else(|| failed(format!("unknown time-zone ID: {zone_text}")))?;
            let formats: Vec<String> = match cfg.get("date_formats") {
                Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
                _ => vec!["yyyy-MM-dd'T'HH:mm:ss.SSSXX".to_string()],
            };
            let refs: Vec<&str> = formats.iter().map(String::as_str).collect();
            let v = get(doc, field).cloned().ok_or_else(|| missing_field(doc, field))?;
            let (ms, _) = parse_date_value(&v, &refs, &zone).ok_or_else(|| unreadable_date(&v, &refs))?;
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
                    (Some(J::Array(a)), _) => Some(a.iter().map(|x| render(&text(x), doc)).collect::<EsResult<_>>()?),
                    (Some(J::String(one)), _) => Some(vec![render(one, doc)?]),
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
                    let nets: Vec<Internal> = nets.iter().map(|n| internal(n)).collect();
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
        "enrich" => {
            let field = render(need_str(kind, cfg, "field")?, doc)?;
            check_path(&field)?;
            let value = match get(doc, &field) {
                None if !ignore_missing => return Err(missing_field(doc, &field)),
                None | Some(J::Null) => return Ok(Step::Next),
                Some(v) => v,
            };
            let Some(found) = crate::enrich::lookup(cx.srv, cfg, value)? else {
                return Ok(Step::Next);
            };
            let target = render(need_str(kind, cfg, "target_field")?, doc)?;
            check_path(&target)?;
            if flag(cfg, "override", true) || get(doc, &target).is_none() {
                set(doc, &target, found)?;
            }
        }
        "geoip" | "ip_location" => {
            let field = need_str(kind, cfg, "field")?;
            let Some(lookup) = crate::iploc::lookup(kind, cfg)? else {
                let file = opt_str(cfg, "database_file").unwrap_or(crate::iploc::DEFAULT_FILE);
                let tag = J::String(format!("_{kind}_database_unavailable_{file}"));
                match get(doc, "tags") {
                    None => set(doc, "tags", J::Array(vec![tag]))?,
                    Some(_) => append(doc, "tags", tag)?,
                }
                return Ok(Step::Next);
            };
            check_path(field)?;
            let found = match get(doc, field) {
                None if !ignore_missing => return Err(missing_field(doc, field)),
                None | Some(J::Null) if ignore_missing => return Ok(Step::Next),
                None | Some(J::Null) => {
                    let why = format!("field [{field}] is null, cannot extract geoip information.");
                    return Err(failed(why));
                }
                Some(J::String(ip)) => J::Object(lookup.of(ip)?),
                Some(J::Array(ips)) => {
                    let first_only = flag(cfg, "first_only", true);
                    let mut all = Vec::with_capacity(ips.len());
                    for ip in ips {
                        on_time(cx.run.until)?;
                        let J::String(ip) = ip else {
                            return Err(failed(format!("array in field [{field}] should only contain strings")));
                        };
                        let one = Some(lookup.of(ip)?).filter(|m| !m.is_empty()).map(J::Object);
                        if one.is_some() && first_only {
                            all = vec![one];
                            break;
                        }
                        all.push(one);
                    }
                    match all.iter().any(Option::is_some) {
                        true if first_only => all.pop().flatten().unwrap_or(J::Null),
                        true => J::Array(all.into_iter().map(|m| m.unwrap_or(J::Null)).collect()),
                        false => J::Null,
                    }
                }
                Some(_) => {
                    let why = format!("field [{field}] should contain only string or array of strings");
                    return Err(failed(why));
                }
            };
            // (of an address nobody knows nothing is written)
            if found.as_object().is_some_and(|m| !m.is_empty()) || found.is_array() {
                set(doc, opt_str(cfg, "target_field").unwrap_or(kind), found)?;
            }
        }
        "attachment" => {
            let field = need_str(kind, cfg, "field")?;
            check_path(field)?;
            let file = match get(doc, field) {
                None if !ignore_missing => return Err(missing_field(doc, field)),
                None | Some(J::Null) if ignore_missing => return Ok(Step::Next),
                None | Some(J::Null) => return Err(failed(format!("field [{field}] is null, cannot parse."))),
                Some(J::String(s)) => crate::attachment::decode(s)?,
                Some(other) => {
                    let is = java_type(other);
                    let why = format!("Content field [{field}] of unknown type [{is}], must be string or byte array");
                    return Err(failed(why));
                }
            };
            let name = match opt_str(cfg, "resource_name") {
                Some(f) => string_of(doc, f, true)?,
                None => None,
            };
            let said = match opt_str(cfg, "indexed_chars_field") {
                Some(f) => {
                    check_path(f)?;
                    get(doc, f).filter(|v| !v.is_null()).map(|v| (f, v))
                }
                None => None,
            };
            let chars = match said {
                Some((_, J::Number(n))) if java_type(&J::Number(n.clone())) == "java.lang.Integer" => n.as_i64(),
                Some((f, v)) => {
                    let is = java_type(v);
                    let why = format!("field [{f}] of type [{is}] cannot be cast to [java.lang.Integer]");
                    return Err(failed(why));
                }
                None => cfg.get("indexed_chars").and_then(int_of),
            };
            let chars = chars.unwrap_or(crate::attachment::USUAL_CHARS);
            let found = crate::attachment::read(field, &file, name.as_deref(), chars, cx.run.until)?;
            drop(file);
            let on = cfg.get("properties").and_then(|p| p.as_array());
            let on = |p: &str| {
                let is = |x: &J| x.as_str().is_some_and(|x| x.eq_ignore_ascii_case(p));
                on.is_none_or(|on| on.iter().any(is))
            };
            let target = opt_str(cfg, "target_field").unwrap_or("attachment");
            check_path(target)?;
            set(doc, target, found.properties(on))?;
            if flag(cfg, "remove_binary", false) {
                remove(doc, field);
            }
        }
        "user_agent" => {
            let field = need_str(kind, cfg, "field")?;
            let Some(agent) = string_of(doc, field, ignore_missing)? else {
                return match ignore_missing {
                    true => Ok(Step::Next),
                    false => Err(failed(format!("field [{field}] is null, cannot parse user-agent."))),
                };
            };
            let parser = crate::uagent::parser(opt_str(cfg, "regex_file"))?;
            let on = crate::uagent::properties(cfg).map_err(bad)?;
            let with_type = flag(cfg, "extract_device_type", false);
            let out = crate::uagent::details(&parser, &agent, on, with_type, &|| on_time(cx.run.until))?;
            set(doc, opt_str(cfg, "target_field").unwrap_or("user_agent"), out)?;
        }
        other => {
            return Err(bad(format!("No processor type exists with name [{other}]")));
        }
    }
    Ok(Step::Next)
}

/// A setting that is a whole number of 32 bits, or a text with one.
pub fn int_of(v: &J) -> Option<i64> {
    let n = v.as_i64().or_else(|| v.as_str()?.parse().ok())?;
    i32::try_from(n).ok().map(i64::from)
}

/// The text a field has; `None` for null, and for a field that is not there where that is acceptable.
fn string_of(doc: &J, field: &str, ignore_missing: bool) -> EsResult<Option<String>> {
    check_path(field)?;
    match get(doc, field) {
        None if ignore_missing => Ok(None),
        None => Err(missing_field(doc, field)),
        Some(J::Null) => Ok(None),
        Some(J::String(s)) => {
            crate::memgov::made(s.len(), "<ingest>");
            Ok(Some(s.clone()))
        }
        Some(other) => Err(failed(format!(
            "field [{field}] of type [{}] cannot be cast to [java.lang.String]",
            java_type(other)
        ))),
    }
}

/// The public suffix list as httpclient's `PublicSuffixMatcher` holds it: rule → whether it is a private one.
struct Psl {
    rules: std::collections::HashMap<String, bool>,
    exceptions: std::collections::HashMap<String, bool>,
}

fn psl() -> &'static Psl {
    static PSL: rdb_common::sync::OnceLock<Psl> = rdb_common::sync::OnceLock::new();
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
    // (the root is in lower case, which may be longer than the name as it was written: it has as many dots at its end)
    let dots = root.matches('.').count();
    let end = fqdn.rmatch_indices('.').nth(dots).map_or(0, |(i, _)| i + 1);
    if let Some(sub) = fqdn[..end].strip_suffix('.').filter(|s| !s.is_empty()) {
        out.push(("subdomain", sub.to_string()));
    }
    Some(out)
}

/// An internal network of a `network_direction` processor.
pub(crate) enum Internal {
    /// one of the classes of addresses that have a name
    Class(String),
    Range(crate::ip::Addr, crate::ip::Addr),
    /// it is neither, which is told of when an address is looked up in it
    Wrong(EsError),
}

pub(crate) fn internal(network: &str) -> Internal {
    const CLASSES: [&str; 10] = [
        "loopback",
        "unicast",
        "global_unicast",
        "link_local_unicast",
        "interface_local_multicast",
        "link_local_multicast",
        "multicast",
        "private",
        "public",
        "unspecified",
    ];
    if CLASSES.contains(&network) {
        return Internal::Class(network.into());
    }
    let range = if network.contains('/') {
        crate::ip::cidr(network)
    } else {
        crate::ip::parse(network)
            .map(|a| (a, a))
            .ok_or_else(|| format!("'{network}' is not an IP string literal."))
    };
    range.map_or_else(|why| Internal::Wrong(failed(why)), |(lo, hi)| Internal::Range(lo, hi))
}

/// Whether an address is in one of the internal networks of a `network_direction` processor.
pub(crate) fn network_internal(networks: &[Internal], ip: &str) -> EsResult<bool> {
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
    let key = crate::ip::parse(ip).ok_or_else(|| failed(format!("'{ip}' is not an IP string literal.")))?;
    for n in networks {
        crate::util::paced(1);
        let class = match n {
            Internal::Class(c) => c.as_str(),
            Internal::Wrong(e) => return Err(e.clone()),
            Internal::Range(lo, hi) if *lo <= key && key <= *hi => return Ok(true),
            Internal::Range(..) => continue,
        };
        let hit = match class {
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
            _ => unspecified,
        };
        if hit {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The text that a field has to have.
fn text_in<'a>(field: &str, v: &'a J) -> EsResult<&'a str> {
    v.as_str().ok_or_else(|| {
        failed(format!(
            "field [{field}] of type [{}] cannot be cast to [java.lang.String]",
            java_type(v)
        ))
    })
}

/// Java's class name of a JSON value, as Jackson maps it.
fn java_type(v: &J) -> &'static str {
    match v {
        J::Bool(_) => "java.lang.Boolean",
        J::Number(n) if n.as_i64().is_some_and(|i| i32::try_from(i).is_ok()) => "java.lang.Integer",
        J::Number(n) if n.is_i64() || n.is_u64() => "java.lang.Long",
        J::Number(_) => "java.lang.Double",
        J::Array(_) => "java.util.ArrayList",
        J::Object(_) => "java.util.HashMap",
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
        J::Number(_) => community_int(Some(transport), "transport protocol")?,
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

/// Whether `java.net.URI` takes the text, as far as its characters go; one that it does not take has its parts as they are
/// written.
fn is_uri(s: &str) -> bool {
    let b = s.as_bytes();
    s.char_indices().all(|(i, c)| match c {
        '%' => b.get(i + 1..i + 3).is_some_and(|h| h.iter().all(u8::is_ascii_hexdigit)),
        c if c.is_ascii() => c.is_ascii_alphanumeric() || "-_.!~*'();/?:@&=+$,[]#".contains(c),
        c => !c.is_whitespace() && !c.is_control(),
    })
}

/// The text with its `%XX` as the characters they stand for.
fn percent_decoded(s: &str) -> String {
    let mut out = Vec::with_capacity(s.len());
    let mut rest = s.as_bytes();
    while let [c, after @ ..] = rest {
        let hex = after.get(..2).and_then(|h| std::str::from_utf8(h).ok());
        match hex.filter(|_| *c == b'%').and_then(|h| u8::from_str_radix(h, 16).ok()) {
            Some(b) => {
                out.push(b);
                rest = &after[2..];
            }
            None => {
                out.push(*c);
                rest = after;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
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
    let is_uri = is_uri(s);
    // (brackets may stand in the other parts only)
    let path_of = |p: &str| match is_uri && !p.contains(['[', ']']) {
        true => percent_decoded(p),
        false => p.to_string(),
    };
    let text_of = |part: &str| J::String(if is_uri { percent_decoded(part) } else { part.into() });
    let (all, fragment) = match s.split_once('#') {
        Some((r, f)) => (r, Some(f)),
        None => (s, None),
    };
    // (a colon after a slash or in the query is none of a scheme)
    let scheme = match all.find([':', '/', '?']) {
        Some(at) if all.as_bytes()[at] == b':' => Some((&all[..at], &all[at + 1..])),
        _ => None,
    };
    let rest = match scheme {
        None => all,
        Some((scheme, rest)) => {
            let of = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.');
            if !scheme.starts_with(|c: char| c.is_ascii_alphabetic()) || !scheme.chars().all(of) || rest.is_empty() {
                return None;
            }
            out.insert("scheme".into(), J::String(scheme.into()));
            rest
        }
    };
    if scheme.is_some() && !rest.starts_with('/') {
        // (`mailto:a@b`: there is nothing in it but the scheme)
        if rest.contains(' ') {
            return None;
        }
        if let Some(f) = fragment {
            out.insert("fragment".into(), text_of(f));
        }
        return Some(out);
    }
    let (rest, query) = match rest.split_once('?') {
        Some((r, q)) => (r, Some(q)),
        None => (rest, None),
    };
    let Some(rest) = rest.strip_prefix("//") else {
        // a path, with a query and a fragment
        if rest.contains(' ') {
            return None;
        }
        uri_path(&path_of(rest), &mut out);
        if let Some(q) = query {
            out.insert("query".into(), text_of(q));
        }
        if let Some(f) = fragment {
            out.insert("fragment".into(), text_of(f));
        }
        return Some(out);
    };
    if rest.is_empty() {
        return None;
    }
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
    // (`file:///x` has no host)
    if domain.is_empty() && !authority.is_empty() {
        return None;
    }
    if !domain.is_empty() {
        out.insert("domain".into(), J::String(domain.into()));
    }
    if let Some(p) = port.filter(|p| !p.is_empty()) {
        out.insert("port".into(), J::from(p.parse::<u64>().ok()?));
    }
    uri_path(&path_of(path), &mut out);
    if let Some(q) = query {
        out.insert("query".into(), text_of(q));
    }
    if let Some(f) = fragment {
        out.insert("fragment".into(), text_of(f));
    }
    if let Some(u) = user_info {
        let u = if is_uri { percent_decoded(u) } else { u.into() };
        out.insert("user_info".into(), J::String(u.clone()));
        let (name, pw) = match u.split_once(':') {
            Some((n, p)) => (n, Some(p)),
            None => (u.as_str(), None),
        };
        out.insert("username".into(), J::String(name.into()));
        if let Some(p) = pw {
            out.insert("password".into(), J::String(p.into()));
        }
    }
    Some(out)
}

/// The group a replacement names that the expression does not have.
fn missing_group(replacement: &str, re: &crate::util::Groups) -> Option<String> {
    let mut rest = replacement;
    while let Some(at) = rest.find('$') {
        rest = &rest[at + 1..];
        if let Some(r) = rest.strip_prefix('$') {
            rest = r;
        } else if let Some((name, r)) = rest.strip_prefix('{').and_then(|r| r.split_once('}')) {
            let there = match name.parse::<usize>() {
                Ok(n) => n < re.groups(),
                Err(_) => re.has_group(name),
            };
            if !there {
                return Some(name.to_string());
            }
            rest = r;
        }
    }
    None
}

fn escape_of(cfg: &J) -> Escape {
    crate::ingestcheck::escape_of(opt_str(cfg, "media_type")).unwrap_or(Escape::Json)
}

fn run_pipeline(pipeline: &J, doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    match cx.run.counts.get() {
        true => Done::of(cx.pipeline).during(|| run_steps(pipeline, doc, cx)),
        false => run_steps(pipeline, doc, cx),
    }
}

fn run_steps(pipeline: &J, doc: &mut J, cx: &Cx<'_>) -> EsResult<Step> {
    let empty = Vec::new();
    let processors = pipeline.get("processors").and_then(|x| x.as_array()).unwrap_or(&empty);
    // `_ingest.pipeline` is the one that runs, and after it the one that called it
    let put = |doc: &mut J, name: Option<J>| {
        cx.run.seen.take();
        let o = doc["_ingest"].as_object_mut()?;
        match name {
            Some(n) => o.insert("pipeline".into(), n),
            None => o.shift_remove("pipeline"),
        }
    };
    let caller = put(doc, Some(J::String(cx.pipeline.to_string())));
    let done = match run_processors(processors, doc, cx) {
        Err(e) if !ends_all(&e) => match pipeline.get("on_failure").and_then(|x| x.as_array()) {
            Some(handlers) => handled(handlers, e, doc, cx),
            None => Err(e),
        },
        done => done,
    };
    put(doc, caller);
    done
}

/// The version of a pipeline.
fn version_of(pipeline: &J) -> Option<i64> {
    let v = pipeline.get("version")?;
    let n = v.as_i64().or_else(|| v.as_str()?.parse().ok())?;
    i32::try_from(n).ok().map(i64::from)
}

/// Checks a pipeline definition: its shape, and each processor.
fn validate(srv: &Server, id: &str, def: &J) -> EsResult<()> {
    let o = def.as_object().ok_or_else(|| bad("a pipeline must be an object"))?;
    const KNOWN: [&str; 7] = [
        "description",
        "processors",
        "on_failure",
        "version",
        "_meta",
        "deprecated",
        "field_access_pattern",
    ];
    let unknown: Vec<&str> = o.keys().map(String::as_str).filter(|k| !KNOWN.contains(k)).collect();
    if !unknown.is_empty() {
        crate::memgov::made(unknown.iter().map(|k| k.len() + 2).sum(), "<ingest>");
        return Err(bad(format!(
            "pipeline [{id}] doesn't support one or more provided configuration parameters [{}]",
            unknown.join(", ")
        )));
    }
    match o.get("field_access_pattern") {
        None | Some(J::Null) => {}
        Some(J::String(s)) if s == "classic" => {}
        Some(J::String(s)) if s == "flexible" => {
            return Err(EsError::unsupported("[field_access_pattern] [flexible] of a pipeline"))
        }
        Some(J::String(s)) => {
            return Err(bad(format!(
                "pipeline [{id}] doesn't support value of [{s}] for parameter [field_access_pattern]"
            )))
        }
        Some(v) => {
            let is = type_name(v);
            return Err(bad(format!(
                "[field_access_pattern] property isn't a string, but of type [{is}]"
            )));
        }
    }
    let wrong = |k: &str, why: String| {
        let mut e = bad(format!("[{k}] property {why}"));
        e.extra.push(("property_name".into(), J::String(k.into())));
        e
    };
    for (k, v) in o.iter().filter(|(_, v)| !v.is_null()) {
        let expected = match k.as_str() {
            "description" if !v.is_string() => "a string",
            "_meta" if !v.is_object() => "a map",
            "deprecated" if !v.is_boolean() => "a boolean",
            "version" if int_of(v).is_none() => {
                return Err(wrong(k, format!("cannot be converted to an int [{}]", text(v))))
            }
            _ => continue,
        };
        let is = type_name(v);
        return Err(wrong(k, format!("isn't {expected}, but of type [{is}]")));
    }
    fn check(srv: &Server, list: Option<&J>, what: &str) -> EsResult<()> {
        let Some(list) = list.filter(|l| !l.is_null()) else {
            return Ok(());
        };
        let a = list.as_array().ok_or_else(|| {
            let is = type_name(list);
            let mut e = bad(format!("[{what}] property isn't a list, but of type [{is}]"));
            e.extra.push(("property_name".into(), J::String(what.into())));
            e
        })?;
        for p in a {
            let (kind, cfg) = p
                .as_object()
                .filter(|o| o.len() == 1)
                .and_then(|o| o.iter().next())
                .ok_or_else(|| bad("a processor must be an object with exactly one key"))?;
            if crate::ingestcheck::options(kind).is_none() {
                return Err(bad(format!("No processor type exists with name [{kind}]")).with_processor(kind));
            }
            if !cfg.is_object() {
                let why = match cfg {
                    J::Null => "processor config cannot be [null]".to_string(),
                    other => format!("property isn't a map, but of type [{}]", type_name(other)),
                };
                return Err(bad(why).with_processor(kind));
            }
            let tagged = |e: EsError| {
                let mut e = e.with_processor(kind);
                if let Some(tag) = opt_str(cfg, "tag") {
                    e.extra.push(("processor_tag".into(), J::String(tag.into())));
                }
                e
            };
            if kind == "enrich" {
                crate::enrich::check(srv, cfg).map_err(tagged)?;
            }
            // a processor is checked when the pipeline is stored, not when a document reaches it
            let required: &[&str] = match kind.as_str() {
                "set" | "lowercase" | "uppercase" | "trim" | "html_strip" | "urldecode" | "bytes" | "json" | "sort"
                | "dot_expander" => &["field"],
                "rename" => &["field", "target_field"],
                "split" | "join" => &["field", "separator"],
                "append" => &["field"],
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
                "grok" | "redact" => &["field", "patterns"],
                "uri_parts" => &["field"],
                "fingerprint" => &["fields"],
                "registered_domain" | "user_agent" | "geoip" | "ip_location" | "attachment" => &["field"],
                _ => &[],
            };
            if let Some(missing) = required.iter().find(|k| cfg.get(**k).is_none_or(|v| v.is_null())) {
                let mut e = bad(format!("[{missing}] required property is missing"));
                if matches!(
                    kind.as_str(),
                    "grok"
                        | "redact"
                        | "fingerprint"
                        | "registered_domain"
                        | "date_index_name"
                        | "user_agent"
                        | "geoip"
                        | "ip_location"
                        | "attachment"
                ) {
                    e.extra.push(("property_name".into(), J::String(missing.to_string())));
                }
                return Err(e.with_processor(kind));
            }
            // (what every processor has is read before the processor is known)
            crate::ingestcheck::check(kind, cfg).map_err(|e| match crate::ingestcheck::is_common(&e) {
                true => e,
                false => tagged(e),
            })?;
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
                    cfg.get("internal_networks").is_some_and(|v| !v.is_null()),
                    cfg.get("internal_networks_field").is_some_and(|v| !v.is_null()),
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
                if let Some(seed) = cfg.get("seed").filter(|s| !s.is_null()) {
                    let n = seed.as_i64().or_else(|| seed.as_str().and_then(|x| x.parse().ok()));
                    if !n.is_some_and(|n| (0..=65535).contains(&n)) {
                        let mut e = bad("[seed] must be a value between 0 and 65535");
                        e.extra.push(("property_name".into(), J::String("seed".into())));
                        return Err(e.with_processor(kind));
                    }
                }
            }
            match cfg.get("if") {
                None | Some(J::Null) => {}
                Some(J::String(c)) => {
                    let made = crate::painless::compile(c, &crate::painless::context::CONDITION);
                    made.map_err(|e| e.with_processor(kind))?;
                }
                Some(def @ J::Object(o)) => {
                    crate::painless::shape(def).map_err(|mut e| {
                        // (it is written anew before it is read)
                        e.at = None;
                        e.reason = e.reason.replace("{pos}", "1:2");
                        e
                    })?;
                    if !o.contains_key("id") {
                        crate::painless::parse(def, &crate::painless::context::CONDITION)?;
                    }
                }
                Some(other) => {
                    let is = type_name(other);
                    let mut e = bad(format!("[script] property isn't a map or string, but of type [{is}]"));
                    e.extra.push(("property_name".into(), "script".into()));
                    return Err(e.with_processor("conditional"));
                }
            }
            if kind == "script" && cfg.get("id").is_none() {
                crate::painless::parse(&script_of(cfg), &crate::painless::context::INGEST)?;
            }
            if kind == "foreach" {
                check(srv, cfg.get("processor").map(|p| json!([p])).as_ref(), "processor")?;
            }
            check(srv, cfg.get("on_failure"), "on_failure")?;
        }
        Ok(())
    }
    if o.get("processors").is_none_or(|p| p.is_null()) {
        return Err(bad("[processors] required property is missing"));
    }
    if o.get("on_failure")
        .and_then(|x| x.as_array())
        .is_some_and(|a| a.is_empty())
    {
        return Err(bad("pipeline cannot have an empty on_failure option defined"));
    }
    if o.get("version").is_some_and(|v| !v.is_null()) && version_of(def).is_none() {
        return Err(bad(format!(
            "[version] property cannot be converted to an int [{}]",
            text(&o["version"])
        )));
    }
    check(srv, o.get("processors"), "processors")?;
    check(srv, o.get("on_failure"), "on_failure")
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
    let settings = srv.with_templates(|t| t.plain_settings(name));
    (
        pick(settings.get("index.default_pipeline")),
        pick(settings.get("index.final_pipeline")),
    )
}

/// The pipelines a document goes through: each with whether it is a final one.
type Pipelines = std::collections::VecDeque<(String, bool)>;

/// The pipelines that apply to a document written to `index`: the one named in the request (or the index's
/// `default_pipeline`), then the index's `final_pipeline`. `index` may be an alias, a data stream or an index
/// the write is about to create.
fn pipelines_for(srv: &Server, requested: Option<&str>, index: &str) -> Pipelines {
    let (default, final_) = pipeline_settings(srv, index);
    let first = match requested {
        Some("_none") => None,
        Some(p) => Some(p.to_string()),
        None => default,
    };
    let first = first.map(|p| (p, false));
    first.into_iter().chain(final_.map(|p| (p, true))).collect()
}

/// Whether a document written to `index` goes through a pipeline without one being named: the index has one, or the
/// template it will be made of. The others are not looked at, there may be thousands.
pub fn has_pipeline(srv: &Server, index: &str) -> bool {
    !pipelines_for(srv, None, index).is_empty()
}

/// The configurations of the processors of a kind that stand by themselves in the pipelines of a write to `index`.
pub fn processors(srv: &Server, requested: Option<&str>, index: &str, kind: &str) -> Vec<J> {
    let mut out = Vec::new();
    for (name, _) in pipelines_for(srv, requested, index) {
        let Some(p) = srv.meta_doc("pipelines", &name) else {
            continue;
        };
        let list = p["processors"].as_array().into_iter().flatten();
        for cfg in list.filter_map(|p| p.get(kind)) {
            crate::memgov::made(crate::util::json_heap(cfg), "<ingest>");
            out.push(cfg.clone());
        }
    }
    out
}

/// Runs the pipelines that apply to one document.
pub fn apply(
    srv: &Server,
    requested: Option<&str>,
    index: &str,
    id: Option<&str>,
    routing: Option<&str>,
    source: &[u8],
) -> EsResult<Ingested> {
    // (it changes nothing but the document)
    crate::api::guarded_reading(|| {
        let queue = pipelines_for(srv, requested, index);
        if queue.is_empty() {
            return Ok(Ingested::Unchanged);
        }
        DONE.total.during(|| run(srv, queue, index, id, routing, source))
    })
}

fn run(
    srv: &Server,
    mut queue: Pipelines,
    index: &str,
    id: Option<&str>,
    routing: Option<&str>,
    source: &[u8],
) -> EsResult<Ingested> {
    let src: J = crate::jsonin::from_slice(source)
        .map_err(|e| EsError::document_parsing(format!("[1:{}] failed to parse: {e}", e.column())))?;
    let mut doc = new_doc(index, id, src);
    if let Some(r) = routing {
        doc["_routing"] = r.into();
    }
    let run = Run::new();
    run.counts.set(true);
    let state = |why: String| EsError::new(500, "illegal_state_exception", why);
    let id = id.unwrap_or("null");
    let mut seen = vec![index.to_string()];
    while let Some((name, is_final)) = queue.pop_front() {
        let p = srv
            .meta_doc("pipelines", &name)
            .ok_or_else(|| EsError::illegal(format!("pipeline with id [{name}] does not exist")))?;
        let cx = Cx {
            srv,
            depth: 0,
            pipeline: &name,
            run: &run,
        };
        let step = run_pipeline(&p, &mut doc, &cx)?;
        if matches!(step, Step::Drop) {
            return Ok(Ingested::Dropped);
        }
        let from = seen.last().map_or("", String::as_str);
        let Some(to) = doc["_index"].as_str().filter(|to| *to != from) else {
            continue;
        };
        if is_final {
            return Err(state(format!(
                "final pipeline [{name}] can't change the target index (from [{from}] to [{to}]) for document [{id}]"
            )));
        }
        let again = seen.iter().any(|s| s == to);
        seen.push(to.to_string());
        if again {
            return Err(state(format!(
                "index cycle detected while processing pipeline [{name}] for document [{id}]: [{}]",
                seen.join(", ")
            )));
        }
        // what is left of the pipelines of the index it leaves does not run: those of the new one do, the default one
        // only where a `reroute` sent it there
        queue = pipelines_for(srv, None, &crate::dmname::resolve(to)?);
        if !matches!(step, Step::Reroute) {
            queue.retain(|(_, is_final)| *is_final);
        }
    }
    // the write path does not take these from a pipeline: refuse rather than drop them silently
    for k in SCRIPTED.into_iter().filter(|k| !matches!(*k, "_index" | "_id")) {
        let given = routing.filter(|_| k == "_routing");
        let now = doc.get(k).filter(|v| !v.is_null());
        if now.is_some() != given.is_some() || given.is_some_and(|r| now.and_then(|v| v.as_str()) != Some(r)) {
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
    // (the one the request gave was looked at before)
    if id.as_deref() == Some("") {
        return Err(EsError::illegal("if _id is specified it must not be empty"));
    }
    Server::check_id(id.as_deref())?;
    crate::util::check_source(&doc["_source"])?;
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
            validate(srv, id, &body)?;
            let expected = match req.param("if_version") {
                None => None,
                Some(v) => Some(v.parse::<i32>().map(i64::from).map_err(|_| {
                    EsError::illegal(format!(
                        "invalid value [{v}] specified for [if_version]. must be an integer value"
                    ))
                })?),
            };
            // (against what is there when it is put: others may change it, too)
            for _ in 0..50 {
                let stored = srv.meta_doc("pipelines", id);
                let mut body = body.clone();
                if let Some(v) = expected {
                    let conflict = |but: String| {
                        EsError::illegal(format!(
                            "version conflict, required version [{v}] for pipeline [{id}] but {but}"
                        ))
                    };
                    let there = stored
                        .as_ref()
                        .ok_or_else(|| conflict("no pipeline was found".into()))?;
                    let there = version_of(there);
                    if there != Some(v) {
                        let there = there.map_or("null".to_string(), |c| c.to_string());
                        return Err(conflict(format!("current version is [{there}]")));
                    }
                    match version_of(&body) {
                        Some(new) if new == v => {
                            return Err(EsError::illegal(format!(
                                "cannot update pipeline [{id}] with the same version [{v}]"
                            )))
                        }
                        Some(_) => {}
                        None => body["version"] = json!(v + 1),
                    }
                }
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
                // the times it was first stored and last changed are kept with it
                let now = crate::util::now_ms() as u64;
                let created = stored.as_ref().and_then(|p| p["created_date_millis"].as_u64());
                body["created_date_millis"] = json!(created.unwrap_or(now));
                body["modified_date_millis"] = json!(now);
                if srv.meta_replace("pipelines", id, stored.as_deref(), Some(body))? {
                    return ok(json!({"acknowledged": true}));
                }
            }
            Err(EsError::new(
                503,
                "process_cluster_event_timeout_exception",
                format!("the pipeline [{id}] is being changed by others all the time"),
            ))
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
        _ => Ok(crate::methods::no_handler(req)),
    }
}

/// A document of `_simulate` as it is answered: what is beside its fields is told as texts.
fn shown(mut doc: J) -> J {
    for k in SCRIPTED {
        if let Some(v) = doc.get_mut(k).filter(|v| !v.is_null() && !v.is_string()) {
            *v = J::String(crate::mustache::text_of(v));
        }
    }
    doc
}

/// A document that a `_simulate` names.
fn given_doc(d: &J) -> EsResult<J> {
    if !d.is_object() {
        return Err(EsError::illegal(
            "malformed [docs] section, should include an inner object",
        ));
    }
    let of = |k: &str| d.get(k).filter(|v| !v.is_null());
    let not = |k: &str, what: &str, v: &J| bad(format!("[{k}] property isn't {what}, but of type [{}]", type_name(v)));
    let source = match of("_source") {
        None => return Err(bad("[_source] required property is missing")),
        Some(v) if !v.is_object() => return Err(not("_source", "a map", v)),
        Some(v) => v.clone(),
    };
    let name = |k: &str| match of(k) {
        None => Ok(None),
        Some(J::String(s)) => Ok(Some(s.clone())),
        Some(v) if v.is_i64() => Ok(Some(v.to_string())),
        Some(v) => Err(not(k, "a string or int", v)),
    };
    let number = |k: &str| match of(k) {
        None => Ok(None),
        Some(J::String(s)) => s.parse::<i64>().map(Some).map_err(|_| {
            let why = format!("For input string: \"{s}\"");
            EsError::new(400, "number_format_exception", why)
        }),
        Some(v) => v.as_i64().map(Some).ok_or_else(|| not(k, "a string or long", v)),
    };
    let (index, id) = (name("_index")?, name("_id")?);
    let id = id.as_deref().unwrap_or("_id");
    let mut doc = new_doc(index.as_deref().unwrap_or("_index"), Some(id), source);
    if let Some(r) = name("_routing")? {
        doc["_routing"] = r.into();
    }
    doc["_version"] = number("_version")?.map_or(json!("-3"), J::from);
    if let Some(t) = of("_version_type") {
        let t = t.as_str().ok_or_else(|| not("_version_type", "a string", t))?;
        if !matches!(t, "internal" | "external" | "external_gte") {
            return Err(EsError::illegal(format!("No version type match [{t}]")));
        }
        doc["_version_type"] = t.into();
    }
    for k in ["_if_seq_no", "_if_primary_term"] {
        if let Some(n) = number(k)? {
            doc[k] = n.into();
        }
    }
    if let Some(t) = of("_dynamic_templates") {
        if !t.is_object() {
            return Err(not("_dynamic_templates", "a map", t));
        }
        doc["_dynamic_templates"] = t.clone();
    }
    Ok(doc)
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
            validate(srv, "_simulate_pipeline", p)?;
            rdb_common::sync::Arc::new(p.clone())
        }
        (None, None) => return Err(bad("required property [pipeline] is missing")),
    };
    let docs = match body.get("docs") {
        None | Some(J::Null) => return Err(bad("[docs] required property is missing")),
        Some(J::Array(a)) if a.is_empty() => {
            return Err(EsError::illegal("must specify at least one document in [docs]"));
        }
        Some(J::Array(a)) => a,
        Some(v) => {
            return Err(bad(format!(
                "[docs] property isn't a list, but of type [{}]",
                type_name(v)
            )))
        }
    };
    let docs: Vec<J> = docs.iter().map(given_doc).collect::<EsResult<_>>()?;
    let run = Run::new();
    let verbose = req.flag("verbose");
    let cx = Cx {
        srv,
        depth: 0,
        pipeline: id.unwrap_or("_simulate_pipeline"),
        run: &run,
    };
    let mut out = Vec::with_capacity(docs.len());
    for mut doc in docs {
        run.seen.take();
        run.origin.take();
        if verbose {
            *run.told.borrow_mut() = Some(Vec::new());
            // (a failure is the result of its processor)
            match run_pipeline(&pipeline, &mut doc, &cx) {
                Err(e) if ends_all(&e) => return Err(e),
                _ => {}
            }
            let told = run.told.take().unwrap_or_default();
            out.push(crate::util::object([("processor_results", told.into())]));
            continue;
        }
        out.push(match run_pipeline(&pipeline, &mut doc, &cx) {
            Ok(Step::Drop) => J::Null,
            Ok(Step::Next | Step::Terminate | Step::Reroute) => crate::util::object([("doc", shown(doc))]),
            Err(e) => json!({ "error": e.to_json()["error"] }),
        });
    }
    ok(crate::util::object([("docs", out.into())]))
}

/// A date of the `date` / `date_index_name` processors: the first of `formats` that parses it. Milliseconds, and the
/// nanoseconds after them.
fn parse_date_value(v: &J, formats: &[&str], zone: &crate::tz::Zone) -> Option<(i64, u32)> {
    let s = match v {
        J::String(s) => s.clone(),
        J::Number(n) => n.to_string(),
        _ => return None,
    };
    formats.iter().find_map(|f| match *f {
        "UNIX" => crate::util_fmt::parse_java_double(&s).map(|x| ((x * 1000.0) as i64, 0)),
        "UNIX_MS" => s.trim().parse::<i64>().ok().map(|ms| (ms, 0)),
        "TAI64N" => {
            let hex = s.strip_prefix('@').unwrap_or(&s);
            let part = |from: usize, to: usize| i64::from_str_radix(hex.get(from..to)?, 16).ok();
            // (ten seconds, as TAI and UTC were apart in 1970)
            let (seconds, nanos) = (part(1, 16)?, part(16, 24)?);
            let ms = seconds.checked_mul(1000)?.checked_sub(10_000)?;
            Some((ms.checked_add(nanos / 1_000_000)?, 0))
        }
        "ISO8601" => crate::datemath::parse_nanos(&s, "strict_date_optional_time", zone),
        f => crate::datemath::parse_nanos(&s, f, zone),
    })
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
        assert_eq!(
            render("{{name}} in {{{_index}}} {{missing}}!", &doc).unwrap(),
            "Ann in other !"
        );
        assert_eq!(render("no template", &doc).unwrap(), "no template");
    }
}
