//! Index templates: composable (`_index_template`), component (`_component_template`) and legacy
//! (`_template`).
//!
//! A template supplies settings, mappings and aliases to an index created with a matching name — explicitly
//! or by a write to a missing index. Resolution follows Elasticsearch:
//!
//! * among the composable templates whose patterns match, the one with the highest `priority` wins; its
//!   component templates are merged in `composed_of` order, then its own `template`, then the body of the
//!   create request on top;
//! * legacy templates apply only when no composable template matches: all matching ones, merged by
//!   ascending `order`.
use crate::btree::BTreeMap;
use crate::error::{EsError, EsResult};
use crate::index::Docs;
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Kind {
    Index,
    Component,
    Legacy,
}

/// All templates of the cluster. Stored in the catalog (single node) or in the cluster state.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Templates {
    // (shared bodies: a copy is made to read them without the lock)
    #[serde(default)]
    pub index: Docs,
    #[serde(default)]
    pub component: Docs,
    #[serde(default)]
    pub legacy: Docs,
}

/// The field of the time of a data stream has to be a date that is indexed, and of every document.
pub(crate) fn check_time(def: &J) -> EsResult<()> {
    let wrong = |what: String| {
        Err(EsError::illegal(format!(
            "data stream timestamp field [@timestamp] {what}"
        )))
    };
    let Some(def) = def.as_object() else { return Ok(()) };
    let is = |k: &str, v: bool| def.get(k).and_then(crate::sparse::boolean) == Some(v);
    match def.get("type").and_then(J::as_str) {
        None | Some("object" | "nested") => return wrong("does not exist".into()),
        Some("date" | "date_nanos") => {}
        Some(t) => return wrong(format!("is of type [{t}], but [date,date_nanos] is expected")),
    }
    if is("index", false) {
        return wrong("indexing can't be explicitly disabled".into());
    }
    if is("doc_values", false) {
        return wrong("doesn't have doc values".into());
    }
    if is("ignore_malformed", true) {
        return wrong("has disallowed [ignore_malformed] attribute specified".into());
    }
    if def.contains_key("null_value") {
        return wrong("has disallowed [null_value] attribute specified".into());
    }
    const MAY: [&str; 7] = [
        "type",
        "meta",
        "format",
        "locale",
        "index",
        "doc_values",
        "ignore_malformed",
    ];
    let more: Vec<&str> = def.keys().map(String::as_str).filter(|k| !MAY.contains(k)).collect();
    match more.is_empty() {
        true => Ok(()),
        false => wrong(format!("has disallowed attributes: [{}]", more.join(", "))),
    }
}

impl Templates {
    /// Stands for all of them, the same on every node.
    pub fn digest(&self) -> String {
        struct Into(sha1::Sha1);
        impl std::io::Write for Into {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                sha1::Digest::update(&mut self.0, b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        // (the text itself is as large as all of them)
        let mut to = std::io::BufWriter::new(Into(sha1::Digest::new()));
        let _ = serde_json::to_writer(&mut to, self);
        let hash = match to.into_inner() {
            Ok(to) => sha1::Digest::finalize(to.0),
            Err(_) => Default::default(),
        };
        hash.iter().map(|b| format!("{b:02x}")).collect()
    }
}

fn patterns(body: &J) -> Vec<String> {
    names(body.get("index_patterns"))
}

/// The texts of a list, or the one that stands for a list.
fn names(v: Option<&J>) -> Vec<String> {
    let text = |x: &J| match x {
        J::String(s) => Some(s.clone()),
        J::Number(_) | J::Bool(_) => Some(x.to_string()),
        _ => None,
    };
    match v {
        Some(J::Array(a)) => a.iter().filter_map(text).collect(),
        Some(v) => text(v).into_iter().collect(),
        None => vec![],
    }
}

/// `what`, with the error it comes from.
fn because(what: String, e: &EsError) -> EsError {
    let mut out = EsError::illegal(what);
    out.extra.push(("caused_by".into(), J::Object(e.cause())));
    out
}

/// A mapping as Elasticsearch prints it: `dynamic` is a word, and an object with fields does not say that it is one.
fn shown_mapping(m: &J) -> J {
    let J::Object(o) = m else { return m.clone() };
    let one = |(k, v): (&String, &J)| {
        let v = match (k.as_str(), v) {
            ("dynamic", J::Bool(b)) => J::String(b.to_string()),
            ("properties", J::Object(f)) => J::Object(f.iter().map(|(n, d)| (n.clone(), shown_mapping(d))).collect()),
            _ => v.clone(),
        };
        (k.clone(), v)
    };
    let has_fields = o
        .get("properties")
        .and_then(|p| p.as_object())
        .is_some_and(|p| !p.is_empty());
    let needless = |k: &String, v: &J| has_fields && k == "type" && v == "object";
    J::Object(o.iter().filter(|(k, v)| !needless(k, v)).map(one).collect())
}

/// Settings under their full names, as Elasticsearch prints them.
fn shown_settings<'a>(settings: impl IntoIterator<Item = (&'a String, &'a J)>) -> J {
    let mut flat = BTreeMap::new();
    for (k, v) in settings {
        crate::mapping::dotted(k, v, &mut flat);
    }
    crate::mapping::nest_settings(&flat)
}

/// A template as it is shown: what was not given of it stands there with its default.
fn shown(kind: Kind, mut t: J) -> J {
    if let (Kind::Legacy, J::Object(o)) = (kind, &mut t) {
        let mut all = Map::new();
        all.insert("order".into(), o.remove("order").unwrap_or_else(|| 0.into()));
        for k in ["version", "index_patterns"] {
            all.extend(o.remove(k).map(|v| (k.to_string(), v)));
        }
        for k in ["settings", "mappings", "aliases"] {
            all.insert(k.into(), o.remove(k).unwrap_or_else(|| json!({})));
        }
        all.append(o);
        *o = all;
    }
    let part = match kind {
        Kind::Legacy => Some(&mut t),
        _ => t.get_mut("template"),
    };
    if let Some(s) = part.and_then(|p| p.get_mut("settings")).filter(|s| s.is_object()) {
        *s = shown_settings(&flat_settings(s));
    }
    if let (Kind::Index, J::Object(o)) = (kind, &mut t) {
        o.entry("composed_of").or_insert_with(|| json!([]));
        if let Some(J::Object(d)) = o.get_mut("data_stream") {
            for k in ["hidden", "allow_custom_routing"] {
                d.entry(k).or_insert(J::Bool(false));
            }
        }
    }
    t
}

/// How the parser of Elasticsearch calls a value.
pub(crate) fn token(v: &J) -> &'static str {
    match v {
        J::Null => "VALUE_NULL",
        J::Bool(_) => "VALUE_BOOLEAN",
        J::Number(_) => "VALUE_NUMBER",
        J::String(_) => "VALUE_STRING",
        J::Array(_) => "START_ARRAY",
        J::Object(_) => "START_OBJECT",
    }
}

/// The body of a request to put a template, with lists where one name may stand and numbers for texts of them; an error
/// when Elasticsearch does not read it.
pub fn read(kind: Kind, mut body: J) -> EsResult<J> {
    let Some(o) = body.as_object_mut() else {
        return Err(EsError::parsing("template body must be an object"));
    };
    if kind == Kind::Legacy {
        read_legacy(o)?;
        return Ok(body);
    }
    let what = match kind {
        Kind::Component => "component_template",
        _ => "index_template",
    };
    for (k, v) in o.iter_mut() {
        let wrong = |v: &J| {
            let why = format!("[{{pos}}] [{what}] {k} doesn't support values of type: {}", token(v));
            Err(EsError::x_content(why).at_value(k))
        };
        let failed_by = |why: EsError| {
            let mut e = EsError::x_content(format!("[{{pos}}] [{what}] failed to parse field [{k}]")).at_value(k);
            e.extra.push(("caused_by".into(), J::Object(why.cause())));
            Err(e)
        };
        let failed = |why: String| failed_by(EsError::illegal(why));
        match (k.as_str(), kind) {
            ("template", _) => match v {
                J::Object(t) => read_template(what, t)?,
                _ => return wrong(v),
            },
            ("version", _) | ("priority", Kind::Index) => match v {
                J::Number(_) | J::String(_) => match whole(v) {
                    Some(n) => *v = n.into(),
                    None => {
                        return match &*v {
                            J::String(s) if s.trim().parse::<f64>().is_ok_and(f64::is_finite) => {
                                failed(format!("Value [{s}] is out of range for a long"))
                            }
                            J::String(s) => failed(format!("For input string: \"{s}\"")),
                            n => failed_by(EsError::x_content(format!(
                                "Numeric value ({n}) out of range of long ({} - {})",
                                i64::MIN,
                                i64::MAX
                            ))),
                        }
                    }
                },
                _ => return wrong(v),
            },
            ("_meta", _) => {
                if !v.is_object() {
                    return wrong(v);
                }
            }
            ("deprecated", _) | ("allow_auto_create", Kind::Index) => match v {
                J::Bool(_) => {}
                J::String(s) if s == "true" || s == "false" => *v = (s == "true").into(),
                J::String(s) => {
                    return failed(format!(
                        "Failed to parse value [{s}] as only [true] or [false] are allowed."
                    ))
                }
                _ => return wrong(v),
            },
            ("index_patterns" | "composed_of" | "ignore_missing_component_templates", Kind::Index) => match v {
                J::String(_) => *v = json!([v]),
                J::Array(a) => {
                    if let Some(x) = a.iter().find(|x| x.is_null() || x.is_object() || x.is_array()) {
                        return failed(format!("Expected text but found {}", token(x)));
                    }
                    *v = json!(names(Some(v)));
                }
                _ => return wrong(v),
            },
            ("data_stream", Kind::Index) => {
                if !v.is_object() {
                    return wrong(v);
                }
            }
            ("created_date_millis" | "modified_date_millis", _) => {
                return Err(EsError::new(
                    400,
                    "action_request_validation_exception",
                    format!("Validation Failed: 1: Provided a template property which is managed by the system: {k};"),
                ))
            }
            _ => return Err(EsError::x_content(format!("[{{pos}}] [{what}] unknown field [{k}]")).at_key(k)),
        }
    }
    if kind == Kind::Component && !o.contains_key("template") {
        return Err(EsError::illegal("Required [template]"));
    }
    Ok(body)
}

/// The `template` of a template.
fn read_template(what: &str, t: &mut Map<String, J>) -> EsResult<()> {
    let within = |e: EsError| EsError::wrapped(e, &format!("[{what}] failed to parse field [template]"));
    for (k, v) in t.iter_mut() {
        match k.as_str() {
            "lifecycle" if v.is_object() => {
                let l =
                    crate::dslife::read("lifecycle_template", v.as_object().unwrap_or(&Map::new())).map_err(|e| {
                        within(EsError::wrapped(
                            e,
                            "[{pos}] [template] failed to parse field [lifecycle]",
                        ))
                    })?;
                *v = J::Object(l);
            }
            "mappings" => {
                if !v.is_object() {
                    let why = "[{pos}] [template] failed to parse field [mappings]";
                    return Err(within(EsError::x_content(why).at_value(k)));
                }
            }
            "settings" | "aliases" | "lifecycle" | "data_stream_options" => {
                let Some(o) = v.as_object() else {
                    let why = format!("[{{pos}}] [template] {k} doesn't support values of type: {}", token(v));
                    return Err(within(EsError::x_content(why).at_value(k)));
                };
                // (what is not done is not to be promised)
                let off = |v: &J| {
                    v.is_null()
                        || v.as_object()
                            .is_some_and(|f| f.len() == 1 && f.get("enabled").is_some_and(is_false))
                };
                if k == "data_stream_options" {
                    if let Some((x, _)) = o.iter().find(|(x, v)| *x != "failure_store" || !off(v)) {
                        return Err(EsError::unsupported(format!("[{x}] of [{k}] of a template")));
                    }
                }
            }
            _ => {
                let why = format!("[{{pos}}] [template] unknown field [{k}]");
                return Err(within(EsError::x_content(why).at_key(k)));
            }
        }
    }
    Ok(())
}

fn read_legacy(o: &mut Map<String, J>) -> EsResult<()> {
    for (k, v) in o.iter_mut() {
        match k.as_str() {
            "index_patterns" => match v {
                J::String(_) => *v = json!([v]),
                J::Array(a) if !a.iter().any(|x| x.is_null() || x.is_object() || x.is_array()) => {
                    *v = json!(names(Some(v)))
                }
                _ => {
                    return Err(EsError::illegal(
                        "Malformed [index_patterns] value, should be a string or a list of strings",
                    ))
                }
            },
            "order" => {
                let n: i32 = match &*v {
                    J::Number(n) if n.is_f64() => return Err(EsError::illegal(format!("{n} is not an integer value"))),
                    J::Number(n) => n
                        .as_i64()
                        .and_then(|n| n.try_into().ok())
                        .ok_or_else(|| EsError::new(400, "arithmetic_exception", "integer overflow"))?,
                    J::String(s) => s.trim().parse().map_err(|_| {
                        EsError::new(400, "number_format_exception", format!("For input string: \"{s}\""))
                    })?,
                    _ => return Err(EsError::illegal("Malformed [order] value, should be an integer")),
                };
                *v = n.into();
            }
            "version" => {
                if v.as_i64().is_none() {
                    return Err(EsError::illegal("Malformed [version] value, should be an integer"));
                }
            }
            "settings" | "mappings" | "aliases" => {
                if !v.is_object() {
                    return Err(EsError::illegal(format!(
                        "Malformed [{k}] section, should include an inner object"
                    )));
                }
                if k == "mappings" && only_key(v) == Some("_doc") {
                    return Err(EsError::illegal(
                        "The mapping definition cannot be nested under a type [_doc].",
                    ));
                }
                if k == "aliases" {
                    if let Some((_, _)) = v.as_object().into_iter().flatten().find(|(_, d)| !d.is_object()) {
                        return Err(EsError::illegal("No alias is specified"));
                    }
                }
            }
            _ => {
                return Err(EsError::new(
                    400,
                    "parse_exception",
                    format!("unknown key [{k}] in the template "),
                ))
            }
        }
    }
    Ok(())
}

fn priority(body: &J) -> u64 {
    body.get("priority").and_then(whole).map_or(0, |p| p.max(0) as u64)
}

/// A whole number, also given as text; a fraction is cut off, as Elasticsearch does it.
fn whole(v: &J) -> Option<i64> {
    // (2^63 as a float is the first one that is too large)
    let cut = |f: f64| (f >= i64::MIN as f64 && f < i64::MAX as f64).then_some(f as i64);
    match v {
        J::Number(n) => n.as_i64().or_else(|| n.as_f64().and_then(cut)),
        J::String(s) => {
            let s = s.trim();
            s.parse().ok().or_else(|| s.parse().ok().and_then(cut))
        }
        _ => None,
    }
}

/// Whether the patterns of a template have this name among them. What is for all indices (`*`) is not for hidden ones.
fn fits(t: &J, index: &str, hidden: bool) -> bool {
    let all: &[J] = match t.get("index_patterns") {
        Some(J::Array(a)) => a,
        Some(one) => std::slice::from_ref(one),
        None => &[],
    };
    if hidden && is_for_all(t) {
        return false;
    }
    all.iter().any(|p| match p {
        J::String(p) => crate::util::named(p, index),
        // (a number is the name it is written as)
        p => crate::util::named(&p.to_string(), index),
    })
}

fn is_for_all(t: &J) -> bool {
    match t.get("index_patterns") {
        Some(J::Array(a)) => a.iter().any(|p| p == "*"),
        p => p.is_some_and(|p| p == "*"),
    }
}

/// What settings say of `index.hidden`, in any of the ways to write it.
fn hides(settings: Option<&J>) -> Option<bool> {
    let s = settings?;
    let all = [&s["index.hidden"], &s["hidden"], &s["index"]["hidden"]];
    all.into_iter().find_map(crate::sparse::boolean)
}

/// Refuses a `priority` that is none.
fn check_priority(body: &J) -> EsResult<()> {
    let Some(p) = body.get("priority").filter(|p| !p.is_null()) else {
        return Ok(());
    };
    match whole(p) {
        Some(p) if p >= 0 => Ok(()),
        Some(_) => Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: index template priority must be >= 0;",
        )),
        None => Err(EsError::parsing("[index_template] failed to parse field [priority]").at_value("priority")),
    }
}

/// [`any_intersect`] of one change takes no more steps than this (less than a second).
const MOST_STEPS: usize = 200_000_000;

/// Whether one of `a` and one of `b` match the same name; None: it would take more than `steps`.
fn any_intersect(a: &[String], b: &[String], steps: &mut usize) -> Option<bool> {
    let fixed = |p: &str| p.find('*').unwrap_or(p.len());
    for x in a {
        for y in b {
            // (most differ before their first `*`)
            let n = fixed(x).min(fixed(y));
            *steps = steps.checked_sub(8 + n)?;
            if x.as_bytes()[..n] != y.as_bytes()[..n] {
                continue;
            }
            *steps = steps.checked_sub((x.len() + 1) * (y.len() + 1))?;
            if globs_intersect(x, y) {
                return Some(true);
            }
        }
    }
    Some(false)
}

/// Whether some string matches both wildcard patterns (only `*` is special in index patterns).
/// (dynamic programming over suffix pairs: O(len(a) * len(b)), no recursion)
fn globs_intersect(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let (n, m) = (a.len(), b.len());
    // ok[j]: the suffixes a[i..] and b[j..] share a match; `after`: the same for a[i + 1..]
    let mut after = vec![false; m + 1];
    let mut ok = vec![false; m + 1];
    for i in (0..=n).rev() {
        for j in (0..=m).rev() {
            ok[j] = match (a.get(i), b.get(j)) {
                (None, None) => true,
                (Some(b'*'), _) => after[j] || (j < m && ok[j + 1]),
                (_, Some(b'*')) => ok[j + 1] || (i < n && after[j]),
                (Some(x), Some(y)) if x == y => after[j + 1],
                _ => false,
            };
        }
        std::mem::swap(&mut ok, &mut after);
    }
    after[0]
}

#[cfg(test)]
mod glob_tests {
    #[test]
    fn intersect() {
        assert!(super::globs_intersect("logs-*", "*-2024"));
        assert!(!super::globs_intersect("a*", "b*"));
        let of = |l: &[&str]| l.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let any = |a: &[&str], b: &[&str]| super::any_intersect(&of(a), &of(b), &mut 1000);
        assert_eq!(any(&["x", "logs-*"], &["y", "*-2024"]), Some(true));
        assert_eq!(any(&["logs-a", "logs"], &["logs-b*", "log"]), Some(false));
        assert_eq!(any(&["*a"; 100], &["*b"; 100]), None);
        assert!(super::globs_intersect("abc", "a*c"));
        let long = "*a".repeat(200) + "b";
        assert!(!super::globs_intersect(&long, &("*a".repeat(200) + "c")));
    }
}

/// Settings in the one shape they are merged in: flat keys with the `index.` prefix, those of the analysis as one
/// object under `index.analysis`, as an index keeps them.
fn flat_settings(v: &J) -> Map<String, J> {
    let mut out = BTreeMap::new();
    if v.is_object() {
        crate::mapping::flatten_settings("", v, &mut out);
        // (a template of an older version may have them by their dotted names)
        if let Err(e) = crate::ixsettings::gather_analysis(&mut out) {
            // (the templates are read for each index that is made: each reason once)
            static TOLD: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
            let mut told = TOLD.lock().unwrap_or_else(|p| p.into_inner());
            if told.len() < 100 && !told.contains(&e.reason) {
                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "analysis settings of a template are not read"; error = e.reason.as_str());
                told.push(e.reason);
            }
        }
    }
    out.into_iter().collect()
}

/// Deep merge of JSON objects: `over` wins on conflicts, objects are merged key by key.
fn merge(base: &mut J, over: &J) {
    merge_by(base, over, &|_, _| None);
}

/// [`merge`], where `lists` may say what two lists make together (otherwise the later one stays).
fn merge_by(base: &mut J, over: &J, lists: &dyn Fn(&[J], &[J]) -> Option<Vec<J>>) {
    match (base, over) {
        (J::Object(b), J::Object(o)) => {
            for (k, v) in o {
                match (b.get_mut(k), v) {
                    (Some(slot @ J::Object(_)), J::Object(_)) => merge_by(slot, v, lists),
                    (Some(J::Array(a)), J::Array(more)) => match lists(a, more) {
                        Some(both) => *a = both,
                        None => a.clone_from(more),
                    },
                    _ => {
                        b.insert(k.clone(), v.clone());
                    }
                }
            }
        }
        (b, o) => *b = o.clone(),
    }
}

/// The only key of an object with one.
fn only_key(v: &J) -> Option<&str> {
    let o = v.as_object().filter(|o| o.len() == 1)?;
    o.keys().next().map(String::as_str)
}

/// Two lists of a mapping as the layers of a template join them. Named objects (`dynamic_templates`) are joined by the
/// name, in the place of the first; `later_first`: as legacy templates do it, where those of the later one lead.
/// Other values are those of both, each once.
fn joined(before: &[J], after: &[J], later_first: bool) -> Vec<J> {
    let named = before.iter().chain(after).all(|v| only_key(v).is_some());
    let mut out: Vec<J> = Vec::with_capacity(before.len() + after.len());
    if named {
        let mut at: std::collections::HashMap<String, usize> = Default::default();
        let mut add = |v: &J, over: bool, within: bool| {
            let name = only_key(v).unwrap_or_default();
            match at.get(name) {
                None => {
                    at.insert(name.to_string(), out.len());
                    out.push(v.clone());
                }
                Some(i) if !within => out[*i] = v.clone(),
                Some(i) if over => merge_by(&mut out[*i], v, &|a, b| Some(joined(a, b, later_first))),
                Some(i) => {
                    let first = std::mem::replace(&mut out[*i], v.clone());
                    merge_by(&mut out[*i], &first, &|a, b| Some(joined(a, b, later_first)));
                }
            }
        };
        match later_first {
            true => {
                after.iter().for_each(|v| add(v, true, false));
                before.iter().for_each(|v| add(v, false, true));
            }
            false => {
                before.iter().for_each(|v| add(v, true, false));
                after.iter().for_each(|v| add(v, true, true));
            }
        }
        return out;
    }
    let (first, then) = if later_first { (before, after) } else { (after, before) };
    let mut seen: std::collections::HashSet<&J> = first.iter().collect();
    out.extend_from_slice(first);
    out.extend(then.iter().filter(|v| seen.insert(v)).cloned());
    out
}

/// Whether the definition of a field is that of an object: one of a later layer adds to its fields.
fn holds_fields(def: &J) -> bool {
    def.is_object()
        && match def.get("type") {
            None => true,
            Some(t) => matches!(t.as_str(), Some("object" | "nested")),
        }
}

/// Adds the `properties` of a later layer: the definition of a field replaces the one before, that of an object keeps
/// the fields it had. `whole`: names with dots are names (`subobjects: false`).
fn add_fields(base: &mut Map<String, J>, over: &Map<String, J>, whole: bool, depth: usize) {
    for (name, def) in over {
        match name.split_once('.') {
            // (a name that is none is refused where the mapping is read; so is one of too many parts)
            Some((first, rest))
                if !whole && depth < crate::util::MAX_KEPT_DEPTH && !name.split('.').any(str::is_empty) =>
            {
                add_field(base, first, &json!({"properties": {rest: def}}), depth)
            }
            _ => add_field(base, name, def, depth),
        }
    }
}

fn add_field(base: &mut Map<String, J>, name: &str, def: &J, depth: usize) {
    let Some(o) = def.as_object().filter(|_| holds_fields(def)) else {
        base.insert(name.to_string(), def.clone());
        return;
    };
    let mut new = Map::new();
    if let Some(J::Object(mut before)) = base.get_mut(name).filter(|b| holds_fields(b)).map(J::take) {
        for k in ["properties", "subobjects"] {
            if let Some(v) = before.remove(k) {
                new.insert(k.into(), v);
            }
        }
    }
    for (k, v) in o {
        if k != "properties" || !(v.is_object() || v.as_array().is_some_and(Vec::is_empty)) {
            new.insert(k.clone(), v.clone());
        }
    }
    if let Some(J::Object(fields)) = o.get("properties") {
        let whole = new.get("subobjects").is_some_and(is_false);
        let mut all = match new.remove("properties") {
            Some(J::Object(p)) => p,
            _ => Map::new(),
        };
        add_fields(&mut all, fields, whole, depth + 1);
        new.insert("properties".into(), J::Object(all));
    }
    base.insert(name.to_string(), J::Object(new));
}

fn is_false(v: &J) -> bool {
    *v == J::Bool(false) || v == "false"
}

/// What an index gets from templates and its request, layer after layer.
struct Layers {
    settings: Map<String, J>,
    mappings: J,
    aliases: J,
    lifecycle: Option<Map<String, J>>,
    /// `data_stream_options`
    options: Option<Map<String, J>>,
    /// of legacy templates: their mappings are joined as texts are, whatever they define
    legacy: bool,
}

impl Layers {
    fn new(legacy: bool) -> Layers {
        Layers {
            settings: Map::new(),
            mappings: json!({}),
            aliases: json!({}),
            lifecycle: None,
            options: None,
            legacy,
        }
    }

    /// Adds one layer: an object with `settings`, `mappings` and `aliases`.
    fn add(&mut self, part: &J) {
        self.add_settings(part);
        self.add_others(part);
    }

    fn add_settings(&mut self, part: &J) {
        if let Some(s) = part.get("settings") {
            for (k, v) in flat_settings(s) {
                match self.settings.get_mut(&k).filter(|_| k == "index.analysis") {
                    // (each option of the analysis is a setting of its own)
                    Some(before) => merge(before, &v),
                    // (as if no layer had said it)
                    None if v.is_null() => {
                        self.settings.remove(&k);
                    }
                    None => {
                        self.settings.insert(k, v);
                    }
                }
            }
        }
    }

    fn add_others(&mut self, part: &J) {
        if let Some(m) = part.get("mappings") {
            let m = m.get("_doc").filter(|_| only_key(m).is_some()).unwrap_or(m);
            if let J::Object(m) = m {
                self.add_mappings(m);
            }
        }
        if let Some(J::Object(l)) = part.get("lifecycle") {
            let all = self.lifecycle.get_or_insert_with(Map::new);
            all.extend(l.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
        if let Some(J::Object(l)) = part.get("data_stream_options") {
            let all = self.options.get_or_insert_with(Map::new);
            for (k, v) in l {
                match v.is_null() {
                    true => drop(all.shift_remove(k)),
                    false => drop(all.insert(k.clone(), v.clone())),
                }
            }
        }
        if let (Some(J::Object(a)), J::Object(all)) = (part.get("aliases"), &mut self.aliases) {
            // (an alias is defined as a whole)
            all.extend(a.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
    }

    fn add_mappings(&mut self, m: &Map<String, J>) {
        let J::Object(all) = &mut self.mappings else { return };
        let legacy = self.legacy;
        for (k, v) in m {
            match (k.as_str(), all.get_mut(k), v) {
                // (an empty list is no fields, as an empty object)
                ("properties", slot, J::Array(none)) if none.is_empty() => {
                    if slot.is_none() {
                        all.insert(k.clone(), json!({}));
                    }
                }
                ("properties", slot, J::Object(fields)) if !legacy => {
                    let mut now = match slot.map(J::take) {
                        Some(J::Object(p)) => p,
                        _ => Map::new(),
                    };
                    let whole = m.get("subobjects").is_some_and(is_false);
                    add_fields(&mut now, fields, whole, 0);
                    all.insert(k.clone(), J::Object(now));
                }
                (_, Some(slot @ J::Object(_)), J::Object(_)) => merge_by(slot, v, &|a, b| Some(joined(a, b, legacy))),
                (_, Some(J::Array(a)), J::Array(more)) => *a = joined(a, more, legacy),
                _ => {
                    all.insert(k.clone(), v.clone());
                }
            }
        }
    }

    /// The body of a request for such an index.
    fn body(&self) -> J {
        json!({"settings": self.settings, "mappings": self.mappings, "aliases": self.aliases})
    }
}

/// An answer of [`Templates::get`] with the settings as dotted names (`flat_settings=true`).
pub fn flat(kind: Kind, mut answer: J) -> J {
    let part = |t: &mut J| {
        if let Some(s) = t.get_mut("settings").filter(|s| s.is_object()) {
            let mut out = BTreeMap::new();
            for (k, v) in flat_settings(s) {
                crate::mapping::dotted(&k, &v, &mut out);
            }
            *s = J::Object(out.into_iter().collect());
        }
    };
    let (list, body) = match kind {
        Kind::Index => ("index_templates", "index_template"),
        Kind::Component => ("component_templates", "component_template"),
        Kind::Legacy => {
            answer.as_object_mut().into_iter().flatten().for_each(|(_, t)| part(t));
            return answer;
        }
    };
    for t in answer[list].as_array_mut().into_iter().flatten() {
        if let Some(p) = t.get_mut(body).and_then(|b| b.get_mut("template")) {
            part(p);
        }
    }
    answer
}

impl Templates {
    fn map(&self, kind: Kind) -> &Docs {
        match kind {
            Kind::Index => &self.index,
            Kind::Component => &self.component,
            Kind::Legacy => &self.legacy,
        }
    }

    fn map_mut(&mut self, kind: Kind) -> &mut Docs {
        match kind {
            Kind::Index => &mut self.index,
            Kind::Component => &mut self.component,
            Kind::Legacy => &mut self.legacy,
        }
    }

    /// The templates that are kept under the name `field`.
    pub(crate) fn of(&mut self, field: &str) -> Option<&mut Docs> {
        match field {
            "index" => Some(&mut self.index),
            "component" => Some(&mut self.component),
            "legacy" => Some(&mut self.legacy),
            _ => None,
        }
    }

    /// Whether there is a template `name` under the name `field` of [`Templates::of`].
    pub(crate) fn has(&self, field: &str, name: &str) -> bool {
        match field {
            "index" => self.index.contains_key(name),
            "component" => self.component.contains_key(name),
            "legacy" => self.legacy.contains_key(name),
            _ => false,
        }
    }

    /// Names matching a comma-separated expression with wildcards.
    fn matching(&self, kind: Kind, expr: &str) -> Vec<String> {
        self.map(kind)
            .keys()
            .filter(|n| expr.split(',').any(|p| crate::util::named(p, n)))
            .cloned()
            .collect()
    }

    pub fn put(&mut self, kind: Kind, name: &str, body: impl Into<Arc<J>>, create: bool) -> EsResult<()> {
        let body: Arc<J> = body.into();
        let invalid = |what: String| EsError::new(400, "invalid_index_template_exception", what);
        if name.is_empty() || name.contains([' ', ',', '#', '*']) || name.starts_with('_') {
            return Err(invalid(format!("index_template [{name}] invalid, cause [name must not contain a space, a comma, '#', '*' or start with '_']")));
        }
        if !body.is_object() {
            return Err(EsError::parsing("template body must be an object"));
        }
        // (two of these are compared step by step while the catalog is locked; no index has a longer name)
        if let Some(p) = patterns(&body).iter().find(|p| p.len() > 255) {
            let start: String = p.chars().take(40).collect();
            return Err(invalid(format!(
                "index_template [{name}] invalid, cause [index pattern [{start}...] is longer than 255 bytes]"
            )));
        }
        let made = if kind == Kind::Legacy {
            &*body
        } else {
            &body["template"]
        };
        crate::api::check_read_block(&made["settings"])?;
        for a in made["aliases"].as_object().into_iter().flatten() {
            crate::api::valid_alias_name(a.0)?;
        }
        if create && self.map(kind).contains_key(name) {
            return Err(EsError::illegal(format!(
                "{} [{name}] already exists",
                if kind == Kind::Component {
                    "component template"
                } else {
                    "index template"
                }
            )));
        }
        match kind {
            Kind::Component => {
                if !body.get("template").is_some_and(|t| t.is_object()) {
                    return Err(EsError::parsing("[component_template] requires a [template] object"));
                }
            }
            Kind::Index | Kind::Legacy => {
                let pats = patterns(&body);
                if pats.is_empty() {
                    return Err(invalid(format!(
                        "index_template [{name}] invalid, cause [index patterns are missing]"
                    )));
                }
                let never = [' ', ',', '#', '"', ':', '?', '\\', '/', '|', '<', '>'];
                if let Some(bad) = pats
                    .iter()
                    .find(|p| p.is_empty() || p.contains(never) || p.starts_with('_'))
                {
                    return Err(invalid(format!(
                        "index_template [{name}] invalid, cause [index_pattern [{bad}] must not contain a space, a comma, '\"', ':', '#', '?', '\\', '/', '|', '<' or '>' or start with '_']"
                    )));
                }
            }
        }
        if kind == Kind::Index {
            check_priority(&body)?;
            if let Some(ds) = body.get("data_stream") {
                // the options that change how a stream works are not implemented
                for (k, v) in ds.as_object().into_iter().flatten() {
                    match (k.as_str(), v) {
                        ("hidden", v) if matches!(crate::mapping::json_word(v).as_str(), "true" | "false") => {}
                        ("allow_custom_routing", J::Bool(false)) => {}
                        _ => return Err(EsError::unsupported(format!("data stream option [{k}]"))),
                    }
                }
            }
            let may_miss = names(body.get("ignore_missing_component_templates"));
            let may_miss: std::collections::HashSet<String> = may_miss.into_iter().collect();
            let mut missing = names(body.get("composed_of"));
            missing.retain(|c| !self.component.contains_key(c) && !may_miss.contains(c));
            if !missing.is_empty() {
                return Err(invalid(format!(
                    "index_template [{name}] invalid, cause [index template [{name}] specifies component templates [{}] that do not exist]",
                    missing.join(", ")
                )));
            }
            if body.get("data_stream").is_none() {
                for (k, of) in [
                    ("lifecycle", "lifecycle configuration"),
                    ("data_stream_options", "data stream options"),
                ] {
                    if body["template"].get(k).is_some() {
                        return Err(EsError::illegal(format!(
                            "index template [{name}] specifies {of} that can only be used in combination with a data stream"
                        )));
                    }
                }
            }
            // two templates of equal priority must not be able to match the same index name
            let mine = patterns(&body);
            // (each with each, while nothing else changes the catalog)
            let mut steps = MOST_STEPS;
            for (other, ob) in &self.index {
                if other != name
                    && priority(ob) == priority(&body)
                    && any_intersect(&patterns(ob), &mine, &mut steps).ok_or_else(|| {
                        invalid(format!(
                            "index_template [{name}] invalid, cause [there are too many index patterns of the priority [{}] to compare them]",
                            priority(&body)
                        ))
                    })?
                {
                    return Err(EsError::illegal(format!(
                        "index template [{name}] has index patterns [{}] matching patterns from existing templates [{other}] with patterns ({other} => [{}]) that have the same priority [{}], multiple index templates may not match during index creation, please use a different priority",
                        mine.join(", "),
                        patterns(ob).join(", "),
                        priority(&body)
                    )));
                }
            }
        }
        self.map_mut(kind).insert(name.to_string(), body);
        Ok(())
    }

    /// Removes one template, those of one pattern or all of several names: as in Elasticsearch `*` may find nothing, a
    /// pattern beside other names is a name, and a legacy template has only one.
    pub fn delete(&mut self, kind: Kind, expr: &str) -> EsResult<()> {
        let given: Vec<&str> = match kind {
            Kind::Legacy => vec![expr],
            _ => expr.split(',').collect(),
        };
        let all = self.map(kind);
        let (found, missing) = match given[..] {
            [one] => {
                let found: Vec<String> = all.keys().filter(|n| crate::util::named(one, n)).cloned().collect();
                let none = found.is_empty() && one != "*";
                (found, if none { vec![one] } else { vec![] })
            }
            _ => {
                let mut seen = std::collections::HashSet::new();
                let given = given.into_iter().filter(|n| seen.insert(*n));
                let (there, missing): (Vec<&str>, Vec<&str>) = given.partition(|n| all.contains_key(*n));
                (there.into_iter().map(String::from).collect(), missing)
            }
        };
        if !missing.is_empty() {
            let missing = missing.join(",");
            return Err(match kind {
                Kind::Component => EsError::new(404, "resource_not_found_exception", missing),
                _ => EsError::new(
                    404,
                    "index_template_missing_exception",
                    format!("index_template [{missing}] missing"),
                ),
            });
        }
        if kind == Kind::Component {
            for n in &found {
                let users: Vec<&str> = self
                    .index
                    .iter()
                    // (one that may miss it does without)
                    .filter(|(_, b)| {
                        names(b.get("composed_of")).contains(n)
                            && !names(b.get("ignore_missing_component_templates")).contains(n)
                    })
                    .map(|(k, _)| k.as_str())
                    .collect();
                if !users.is_empty() {
                    return Err(EsError::illegal(format!(
                        "component templates [{n}] cannot be removed as they are still in use by index templates [{}]",
                        users.join(", ")
                    )));
                }
            }
        }
        for n in found {
            self.map_mut(kind).remove(&n);
        }
        Ok(())
    }

    pub fn exists(&self, kind: Kind, expr: &str) -> bool {
        !self.matching(kind, expr).is_empty()
    }

    /// The body of `GET`: all templates of the kind, or those matching the expression.
    pub fn get(&self, kind: Kind, expr: Option<&str>) -> EsResult<J> {
        let names = match expr {
            Some(e) => self.matching(kind, e),
            None => self.map(kind).keys().cloned().collect(),
        };
        // a name without wildcards that matches nothing is an error; a pattern is an empty list
        if let Some(e) = expr.filter(|e| names.is_empty() && !e.contains('*')) {
            return Err(match kind {
                Kind::Index => EsError::new(
                    404,
                    "resource_not_found_exception",
                    format!("index template matching [{e}] not found"),
                ),
                Kind::Component => EsError::new(
                    404,
                    "resource_not_found_exception",
                    format!("component template matching [{e}] not found"),
                ),
                Kind::Legacy => EsError::new(
                    404,
                    "index_template_missing_exception",
                    format!("index_template [{e}] missing"),
                ),
            });
        }
        let get = |n: &String| self.map(kind).get(n).map_or(J::Null, |t| shown(kind, (**t).clone()));
        Ok(match kind {
            Kind::Index => json!({
                "index_templates": names.iter().map(|n| json!({"name": n, "index_template": get(n)})).collect::<Vec<_>>()
            }),
            Kind::Component => json!({
                "component_templates": names.iter().map(|n| json!({"name": n, "component_template": get(n)})).collect::<Vec<_>>()
            }),
            Kind::Legacy => J::Object(names.iter().map(|n| (n.clone(), get(n))).collect()),
        })
    }

    /// The composable template that applies to an index name: the matching one of the highest priority.
    fn winner(&self, index: &str, hidden: bool) -> Option<(&String, &Arc<J>)> {
        self.index
            .iter()
            .filter(|(_, b)| fits(b, index, hidden))
            .max_by_key(|(n, b)| (priority(b), std::cmp::Reverse((*n).clone())))
    }

    /// The template of a data stream of this name: the composable template that applies, when it declares
    /// `data_stream`.
    pub fn data_stream_template(&self, name: &str) -> Option<String> {
        self.winner(name, false)
            .filter(|(_, t)| t.get("data_stream").is_some())
            .map(|(n, _)| n.clone())
    }

    /// What a new data stream takes from its template, besides the mappings and settings of its indices.
    pub fn of_data_stream(&self, template: &str) -> Map<String, J> {
        let mut out = Map::new();
        let Some(t) = self.index.get(template) else { return out };
        if crate::mapping::json_word(&t["data_stream"]["hidden"]) == "true" {
            out.insert("hidden".into(), true.into());
        }
        let all = self.composed(t);
        if let Some(l) = all.lifecycle {
            out.insert("lifecycle".into(), J::Object(l));
        }
        if let Some(o) = all.options.filter(|o| !o.is_empty()) {
            out.insert(crate::dschange::OPTIONS.into(), J::Object(o));
        }
        out
    }

    /// The template of the data stream `name` as it is now: another one may have come to match it since it was made.
    pub(crate) fn template_of_stream(&self, name: &str, ds: &J) -> String {
        let made = || ds["template"].as_str().unwrap_or_default().to_string();
        self.data_stream_template(name).unwrap_or_else(made)
    }

    /// What the next index of the data stream `name` is made with: its template, and over it the settings and mappings of
    /// the stream itself.
    pub(crate) fn of_next_index(&self, name: &str, ds: &J) -> J {
        self.apply(name, &crate::dschange::own_layer(ds))
    }

    /// The same as it is shown. `own`: what of it is new, and is checked.
    pub(crate) fn of_stream(&self, name: &str, ds: &J, own: Option<&J>) -> Result<J, (bool, Box<EsError>)> {
        let template = self.template_of_stream(name, ds);
        let Some(t) = self.index.get(&template) else {
            return Ok(json!({}));
        };
        let layer = crate::dschange::own_layer(ds);
        if let Some(own) = own {
            let mut all = self.composed(t);
            all.add(&layer);
            let body = all.body();
            crate::api::check_index_body(&body, own)?;
            let wrong = |e: EsError| (false, Box::new(e));
            check_time(&body["mappings"]["properties"]["@timestamp"]).map_err(wrong)?;
            if crate::sparse::boolean(&body["mappings"]["_routing"]["required"]) == Some(true) {
                return Err(wrong(EsError::illegal("contradicting `_routing.required` settings")));
            }
        }
        Ok(self.shown_body(t, Some(&layer)).0)
    }

    /// The settings that a template gives, by their whole names, and its `_meta`.
    /// `over`: what is laid over them.
    pub fn settings_and_meta(&self, template: &str, over: &J) -> (Map<String, J>, Option<J>) {
        let Some(t) = self.index.get(template) else {
            return Default::default();
        };
        let mut all = self.composed(t);
        all.add_settings(over);
        (all.settings, t.get("_meta").cloned())
    }

    /// What a composable template and its components give.
    fn composed(&self, t: &J) -> Layers {
        self.composed_by(t, |all, part| all.add(part))
    }

    fn composed_by(&self, t: &J, add: impl Fn(&mut Layers, &J)) -> Layers {
        let mut out = Layers::new(false);
        // (one that is named again is laid over the others once, where it comes last)
        let mut of = names(t.get("composed_of"));
        let mut seen = std::collections::HashSet::new();
        of.reverse();
        of.retain(|c| seen.insert(c.clone()));
        for c in of.into_iter().rev() {
            crate::util::in_time();
            if let Some(part) = self.component.get(&c).and_then(|c| c.get("template")) {
                add(&mut out, part);
            }
        }
        if let Some(part) = t.get("template") {
            add(&mut out, part);
        }
        out
    }

    /// What the templates contribute to an index of this name, and the name of the composable template used.
    /// `hidden`: what the request says of `index.hidden`.
    fn resolve(&self, index: &str, hidden: Option<bool>) -> (Layers, Option<String>) {
        self.resolve_by(index, hidden, |all, part| all.add(part))
    }

    /// The settings of an index of this name, without those of the analysis. (It is asked for each document of an index
    /// that is not there yet: nothing else of the templates is put together.)
    pub fn plain_settings(&self, index: &str) -> Map<String, J> {
        fn plain(o: &Map<String, J>) -> Map<String, J> {
            let others = o.iter().filter(|(k, _)| !k.contains("analysis"));
            let of = |(k, v): (&String, &J)| match v {
                J::Object(below) if k == "index" => (k.clone(), J::Object(plain(below))),
                _ => (k.clone(), v.clone()),
            };
            others.map(of).collect()
        }
        let add = |all: &mut Layers, part: &J| {
            if let Some(J::Object(s)) = part.get("settings") {
                all.add_settings(&json!({"settings": plain(s)}));
            }
        };
        self.resolve_by(index, None, add).0.settings
    }

    fn resolve_by(&self, index: &str, hidden: Option<bool>, add: impl Fn(&mut Layers, &J)) -> (Layers, Option<String>) {
        if let Some((name, t)) = self.winner(index, hidden == Some(true)) {
            return (self.composed_by(t, add), Some(name.clone()));
        }
        let mut legacy: Vec<(&String, &Arc<J>)> = self
            .legacy
            .iter()
            .filter(|(_, b)| fits(b, index, hidden == Some(true)))
            .collect();
        legacy.sort_by_key(|(n, b)| (b.get("order").and_then(whole).unwrap_or(0), (*n).clone()));
        // (a template may hide the index, too: the last one that says it)
        let by_template = || legacy.iter().rev().find_map(|(_, t)| hides(t.get("settings")));
        if hidden.is_none() && by_template() == Some(true) {
            legacy.retain(|(_, t)| !is_for_all(t));
        }
        let mut out = Layers::new(true);
        for (_, t) in legacy {
            add(&mut out, t);
        }
        (out, None)
    }

    /// The template from which a new index of this name gets the alias.
    pub(crate) fn giving_alias(&self, index: &str, alias: &str) -> Option<String> {
        let (all, winner) = self.resolve(index, None);
        all.aliases.get(alias)?;
        let of = |(_, b): &(&String, &Arc<J>)| b["aliases"].get(alias).is_some() && fits(b, index, false);
        winner.or_else(|| self.legacy.iter().find(of).map(|(n, _)| n.clone()))
    }

    /// Whether what `body` of this kind and name gives can make an index, alone and, for a component, with the index
    /// templates that are composed of it.
    pub fn check(&self, kind: Kind, name: &str, body: &J) -> EsResult<()> {
        let alone = |part: &J| {
            let mut l = Layers::new(kind == Kind::Legacy);
            l.add(part);
            crate::api::check_index_body(&l.body(), part).map_err(|(_, e)| *e)
        };
        let own = match kind {
            Kind::Legacy => body.get("settings"),
            _ => body["template"].get("settings"),
        };
        if kind != Kind::Component && is_for_all(body) && hides(own).is_some() {
            let why = "templates may not specify the setting index.hidden;";
            return Err(match kind {
                Kind::Legacy => EsError::new(
                    400,
                    "invalid_index_template_exception",
                    format!("index_template [{name}] invalid, cause [Validation Failed: 1: global {why}]"),
                ),
                _ => EsError::new(
                    400,
                    "action_request_validation_exception",
                    format!("Validation Failed: 1: global composable {why}"),
                ),
            });
        }
        match kind {
            Kind::Legacy => alone(body),
            Kind::Index => self.check_composed(name, body, &body["template"]),
            Kind::Component => {
                alone(&body["template"])?;
                let users = self
                    .index
                    .iter()
                    .filter(|(_, t)| names(t.get("composed_of")).iter().any(|c| c == name));
                let mut with = Templates {
                    component: self.component.clone(),
                    ..Default::default()
                };
                with.component.insert(name.to_string(), Arc::new(body.clone()));
                for (user, t) in users {
                    with.check_composed(user, t, &J::Null).map_err(|e| {
                        because(
                            format!("updating component template [{name}] results in invalid composable template [{user}] after templates are merged"),
                            &e,
                        )
                    })?;
                }
                Ok(())
            }
        }
    }

    fn check_composed(&self, name: &str, t: &J, own: &J) -> EsResult<()> {
        let body = self.composed(t).body();
        let time = || match t.get("data_stream") {
            Some(_) => check_time(&body["mappings"]["properties"]["@timestamp"]).map_err(|e| (true, Box::new(e))),
            None => Ok(()),
        };
        crate::api::check_index_body(&body, own)
            .and_then(|()| time())
            .map_err(|(of_mapping, e)| {
                let e = match of_mapping {
                    true => because(format!("invalid composite mappings for [{name}]"), &e),
                    false => *e,
                };
                let of = names(t.get("composed_of"));
                let of = match of.is_empty() {
                    true => String::new(),
                    false => format!(" with component templates [{}]", of.join(", ")),
                };
                because(
                    format!("composable template [{name}] template after composition{of} is invalid"),
                    &e,
                )
            })
    }

    /// Those of the data streams that no template makes.
    fn without_template<'a>(&self, streams: &'a [String]) -> Vec<&'a str> {
        let made = |s: &&String| self.data_stream_template(s).is_none();
        streams.iter().filter(made).map(String::as_str).collect()
    }

    /// Refuses the change that made these templates of `before` when it leaves a data stream without its template: its
    /// next index would be made without mappings.
    pub fn check_streams(&self, before: &Templates, streams: &[String], what: impl Fn(&str) -> String) -> EsResult<()> {
        let mut left = self.without_template(streams);
        // (one that had none is not in the way of anything)
        let had = before.without_template(streams);
        left.retain(|s| !had.contains(s));
        match left.is_empty() {
            true => Ok(()),
            false => Err(EsError::illegal(what(&left.join(", ")))),
        }
    }

    /// The error of a write that would make an index whose template says it is not made so.
    pub fn check_auto_create(&self, index: &str) -> EsResult<()> {
        match self.winner(index, false) {
            Some((_, t)) if t.get("allow_auto_create").is_some_and(is_false) => {
                let mut e = EsError::index_not_found(index);
                e.reason = format!(
                    "no such index [{index}] and composable template [{}] forbids index auto creation",
                    patterns(t).join(", ")
                );
                Err(e)
            }
            _ => Ok(()),
        }
    }

    /// The body an index of this name is created with: the templates, then the request on top.
    /// A request to an index no template matches is returned unchanged.
    pub fn apply(&self, index: &str, request: &J) -> J {
        if self.index.is_empty() && self.legacy.is_empty() {
            return request.clone();
        }
        let (mut all, _) = self.resolve(index, hides(request.get("settings")));
        if all.settings.is_empty() && all.mappings == json!({}) && all.aliases == json!({}) {
            return request.clone();
        }
        all.add(request);
        let Layers {
            settings,
            mappings,
            aliases,
            ..
        } = all;
        let mut out = match request {
            J::Object(o) => o.clone(),
            _ => Map::new(),
        };
        if !settings.is_empty() {
            out.insert("settings".into(), J::Object(settings));
        }
        if mappings != json!({}) {
            out.insert("mappings".into(), mappings);
        }
        if aliases != json!({}) {
            out.insert("aliases".into(), aliases);
        }
        J::Object(out)
    }

    /// `POST /_index_template/_simulate_index/{name}`: what an index of this name would get.
    /// `more`: a template that is looked at as if it was put; `stream`: the data stream of this name.
    pub fn simulate_index(&self, index: &str, more: Option<J>, stream: Option<&J>) -> EsResult<J> {
        if let Some(body) = more {
            let made = format!("simulate_index_template_{}", crate::util::uuid().to_lowercase());
            return self.with(&made, body)?.simulate_index(index, None, stream);
        }
        match self.winner(index, false) {
            Some((name, t)) => self.simulated(name, t, stream.map(crate::dschange::own_layer).as_ref()),
            None => Ok(json!({})),
        }
    }

    /// `POST /_index_template/_simulate[/{name}]`: what the template of this name gives, or the one of the request, which
    /// is then taken as if it was put.
    pub fn simulate(&self, name: Option<&str>, body: Option<J>) -> EsResult<J> {
        let Some(body) = body else {
            let name = name.unwrap_or_default();
            let Some(t) = self.index.get(name) else {
                return Err(EsError::illegal(format!(
                    "unable to simulate template [{name}] that does not exist"
                )));
            };
            return self.simulated(name, t, None);
        };
        let made = format!("simulate_template_{}", crate::util::uuid().to_lowercase());
        let name = name.unwrap_or(&made);
        let with = self.with(name, body)?;
        match with.index.get(name) {
            Some(t) => with.simulated(name, t, None),
            None => Ok(json!({})),
        }
    }

    /// These templates and one more.
    fn with(&self, name: &str, body: J) -> EsResult<Templates> {
        let mut with = Templates {
            index: self.index.clone(),
            component: self.component.clone(),
            legacy: self.legacy.clone(),
        };
        with.check(Kind::Index, name, &body)?;
        with.put(Kind::Index, name, body, false)?;
        Ok(with)
    }

    /// The `template` that a template and its components make, with `over` laid over it, as it is shown; and its lifecycle
    /// and options.
    fn shown_body(&self, t: &J, over: Option<&J>) -> (J, Option<Map<String, J>>, Option<Map<String, J>>) {
        let of_stream = t.get("data_stream").is_some();
        let mut all = self.composed(t);
        if let Some(over) = over {
            all.add(over);
        }
        let tier = if of_stream { "data_hot" } else { "data_content" };
        all.settings
            .entry("index.routing.allocation.include._tier_preference")
            .or_insert_with(|| tier.into());
        let mut template = json!({"settings": shown_settings(&all.settings), "aliases": all.aliases});
        if of_stream {
            let m = &mut all.mappings;
            m["_data_stream_timestamp"] = json!({"enabled": true});
            if m["properties"].get("@timestamp").is_none() {
                m["properties"]["@timestamp"] = json!({"type": "date"});
            }
        }
        if all.mappings != json!({}) {
            template["mappings"] = shown_mapping(&all.mappings);
        }
        (template, all.lifecycle, all.options)
    }

    fn simulated(&self, name: &str, t: &J, over: Option<&J>) -> EsResult<J> {
        let mine = patterns(t);
        let (mut template, lifecycle, options) = self.shown_body(t, over);
        if let Some(mut l) = lifecycle {
            l.retain(|_, v| !v.is_null());
            template["lifecycle"] = J::Object(l);
        }
        if let Some(o) = options {
            template["data_stream_options"] = J::Object(o);
        }
        let mut steps = MOST_STEPS;
        let mut overlapping = Vec::new();
        for (n, b) in self.legacy.iter().chain(self.index.iter().filter(|(n, _)| *n != name)) {
            let theirs = patterns(b);
            let meet = any_intersect(&theirs, &mine, &mut steps)
                .ok_or_else(|| EsError::illegal("there are too many index patterns to compare them"))?;
            if meet {
                overlapping.push(json!({"name": n, "index_patterns": theirs}));
            }
        }
        Ok(json!({"template": template, "overlapping": overlapping}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Templates {
        let mut t = Templates::default();
        t.put(Kind::Component, "base", json!({"template": {"settings": {"number_of_shards": 2}, "mappings": {"properties": {"ts": {"type": "date"}}}}}), false).unwrap();
        t.put(
            Kind::Component,
            "extra",
            json!({"template": {"settings": {"index": {"number_of_shards": 3, "refresh_interval": "5s"}}}}),
            false,
        )
        .unwrap();
        t.put(
            Kind::Index,
            "logs",
            json!({"index_patterns": ["logs-*"], "priority": 10, "composed_of": ["base", "extra"],
                   "template": {"mappings": {"properties": {"msg": {"type": "text"}}}, "aliases": {"all-logs": {}}}}),
            false,
        )
        .unwrap();
        t.put(Kind::Index, "logs-app", json!({"index_patterns": "logs-app-*", "priority": 20, "template": {"settings": {"index.number_of_shards": 1}}}), false).unwrap();
        t
    }

    /// The pipelines of an index that is not there yet are found by these names (see `ingest::has_pipeline`).
    #[test]
    fn pipelines_are_found_in_every_spelling() {
        let with = |b: J| {
            let mut t = Templates::default();
            let mut all = json!({"index_patterns": ["a*"]});
            all.as_object_mut().unwrap().extend(b.as_object().unwrap().clone());
            t.put(Kind::Index, "t", all, false).unwrap();
            let s = t.plain_settings("a1");
            s.get("index.default_pipeline")
                .or(s.get("index.final_pipeline"))
                .cloned()
        };
        let p = Some(json!("p"));
        assert_eq!(
            with(json!({"template": {"settings": {"index.default_pipeline": "p"}}})),
            p
        );
        assert_eq!(
            with(json!({"template": {"settings": {"index": {"final_pipeline": "p"}}}})),
            p
        );
        assert_eq!(with(json!({"template": {"settings": {"default_pipeline": "p"}}})), p);
        let other =
            json!({"_meta": {"note": "no default_pipeline here"}, "template": {"settings": {"index.priority": 1}}});
        assert_eq!(with(other), None);
        let other = json!({"_meta": {"default_pipeline": "x"}, "template": {"mappings": {"properties": {"final_pipeline": {"type": "long"}}}}});
        assert_eq!(with(other), None);
    }

    /// The body of a request as it is kept, or what it was refused with.
    fn read_as(kind: Kind, body: J) -> Result<J, (String, String)> {
        let text = |v: &J| v.as_str().unwrap_or_default().to_string();
        read(kind, body).map_err(|e| {
            let c = J::Object(e.cause());
            match c["caused_by"].is_object() {
                true => (text(&c["caused_by"]["type"]), text(&c["caused_by"]["reason"])),
                false => (e.typ, e.reason),
            }
        })
    }

    /// (asked of Elasticsearch 9.5.7, which answers the order that is too large with 500)
    #[test]
    fn numbers_have_their_ranges() {
        let of = |p: J| {
            read_as(Kind::Index, json!({"index_patterns": ["a*"], "priority": p})).map(|b| b["priority"].clone())
        };
        assert_eq!((of(json!("1.5")), of(json!(1.5))), (Ok(json!(1)), Ok(json!(1))));
        let long = "out of range of long (-9223372036854775808 - 9223372036854775807)";
        let typ = || "x_content_parse_exception".to_string();
        assert_eq!(
            of(json!(1e30)),
            Err((
                typ(),
                format!("Numeric value (1e30) {long}").replace("1e30", &json!(1e30).to_string())
            ))
        );
        assert_eq!(
            of(json!(1u64 << 63)),
            Err((typ(), format!("Numeric value (9223372036854775808) {long}")))
        );
        let illegal = |t: &str| Err(("illegal_argument_exception".to_string(), t.to_string()));
        assert_eq!(of(json!("1e30")), illegal("Value [1e30] is out of range for a long"));
        assert_eq!(of(json!("x")), illegal("For input string: \"x\""));
        let of =
            |p: J| read_as(Kind::Legacy, json!({"index_patterns": ["a*"], "order": p})).map(|b| b["order"].clone());
        assert_eq!((of(json!(7)), of(json!("-7"))), (Ok(json!(7)), Ok(json!(-7))));
        assert_eq!(of(json!(3_000_000_000u64)).unwrap_err().1, "integer overflow");
        assert_eq!(of(json!(1.5)).unwrap_err().1, "1.5 is not an integer value");
        assert_eq!(of(json!("1.5")).unwrap_err().0, "number_format_exception");
    }

    #[test]
    fn a_template_for_all_indices_is_not_for_hidden_ones() {
        let mut t = Templates::default();
        t.put(
            Kind::Index,
            "all",
            json!({"index_patterns": ["*"], "template": {"settings": {"index.number_of_shards": 3}}}),
            false,
        )
        .unwrap();
        let shards = |t: &Templates, settings: J| {
            t.apply("h", &json!({"settings": settings}))["settings"]["index.number_of_shards"].clone()
        };
        assert_eq!(shards(&t, json!({"index.refresh_interval": "5s"})), 3);
        for hidden in [
            json!({"index.hidden": true}),
            json!({"index": {"hidden": "true"}}),
            json!({"hidden": true}),
        ] {
            assert_eq!(shards(&t, hidden), J::Null);
        }
        let mut t = Templates::default();
        t.put(
            Kind::Legacy,
            "all",
            json!({"index_patterns": ["*"], "settings": {"index.number_of_shards": 3}}),
            false,
        )
        .unwrap();
        assert_eq!(shards(&t, json!({"index.hidden": false})), 3);
        assert_eq!(shards(&t, json!({"index.hidden": true})), J::Null);
        t.put(
            Kind::Legacy,
            "hides",
            json!({"index_patterns": ["h*"], "settings": {"index.hidden": true}}),
            false,
        )
        .unwrap();
        assert_eq!(shards(&t, json!({"index.hidden": false})), 3);
        assert_eq!(shards(&t, json!({"index.refresh_interval": "5s"})), J::Null);
        let refused = |kind, body: J| t.check(kind, "x", &body).unwrap_err().reason;
        assert_eq!(
            refused(
                Kind::Index,
                json!({"index_patterns": ["a", "*"], "template": {"settings": {"index": {"hidden": true}}}})
            ),
            "Validation Failed: 1: global composable templates may not specify the setting index.hidden;"
        );
        assert_eq!(
            refused(Kind::Legacy, json!({"index_patterns": ["*"], "settings": {"index.hidden": false}})),
            "index_template [x] invalid, cause [Validation Failed: 1: global templates may not specify the setting index.hidden;]"
        );
    }

    #[test]
    fn a_legacy_template_is_shown_with_its_defaults() {
        let mut t = Templates::default();
        t.put(Kind::Legacy, "t", json!({"index_patterns": ["x-*"]}), false)
            .unwrap();
        assert_eq!(
            t.get(Kind::Legacy, Some("t")).unwrap().to_string(),
            r#"{"t":{"order":0,"index_patterns":["x-*"],"settings":{},"mappings":{},"aliases":{}}}"#
        );
    }

    #[test]
    fn components_template_and_request_are_layered() {
        let t = sample();
        let body = t.apply(
            "logs-2026",
            &json!({"settings": {"number_of_replicas": 0}, "mappings": {"properties": {"msg": {"type": "keyword"}}}}),
        );
        // the later component overrides the earlier one; the request overrides the template
        assert_eq!(body["settings"]["index.number_of_shards"], json!(3));
        assert_eq!(body["settings"]["index.refresh_interval"], json!("5s"));
        assert_eq!(body["settings"]["index.number_of_replicas"], json!(0));
        assert_eq!(body["mappings"]["properties"]["ts"]["type"], json!("date"));
        assert_eq!(body["mappings"]["properties"]["msg"]["type"], json!("keyword"));
        assert!(body["aliases"]["all-logs"].is_object());
        // the highest priority wins alone: its components are its own
        let app = t.apply("logs-app-1", &J::Null);
        assert_eq!(app["settings"]["index.number_of_shards"], json!(1));
        assert!(app.get("mappings").is_none() && app.get("aliases").is_none());
        // nothing matches: the request is untouched
        let req = json!({"settings": {"number_of_shards": 5}});
        assert_eq!(t.apply("metrics", &req), req);
        assert_eq!(Templates::default().apply("logs-1", &J::Null), J::Null);
    }

    #[test]
    fn legacy_templates_apply_by_order_unless_a_composable_one_matches() {
        let mut t = Templates::default();
        t.put(
            Kind::Legacy,
            "b",
            json!({"index_patterns": ["m-*"], "order": 1, "settings": {"number_of_shards": 4}}),
            false,
        )
        .unwrap();
        t.put(Kind::Legacy, "a", json!({"index_patterns": ["m-*"], "order": 5, "settings": {"number_of_shards": 6}, "mappings": {"properties": {"x": {"type": "long"}}}}), false).unwrap();
        let body = t.apply("m-1", &J::Null);
        assert_eq!(body["settings"]["index.number_of_shards"], json!(6));
        assert_eq!(body["mappings"]["properties"]["x"]["type"], json!("long"));
        t.put(
            Kind::Index,
            "new",
            json!({"index_patterns": ["m-*"], "template": {"settings": {"number_of_shards": 2}}}),
            false,
        )
        .unwrap();
        let body = t.apply("m-1", &J::Null);
        assert_eq!(body["settings"]["index.number_of_shards"], json!(2));
        assert!(body.get("mappings").is_none());
    }

    #[test]
    fn validation() {
        let mut t = sample();
        assert_eq!(
            t.put(Kind::Index, "x", json!({"template": {}}), false)
                .unwrap_err()
                .status,
            400
        );
        assert_eq!(
            t.put(
                Kind::Index,
                "x",
                json!({"index_patterns": ["a*"], "composed_of": ["nope"]}),
                false
            )
            .unwrap_err()
            .status,
            400
        );
        // the same priority and overlapping patterns
        let e = t
            .put(
                Kind::Index,
                "clash",
                json!({"index_patterns": ["logs-2*"], "priority": 10}),
                false,
            )
            .unwrap_err();
        assert!(e.reason.contains("same priority"), "{}", e.reason);
        assert!(t
            .put(
                Kind::Index,
                "ok",
                json!({"index_patterns": ["logs-2*"], "priority": 11}),
                false
            )
            .is_ok());
        // replacing a template does not clash with itself
        assert!(t
            .put(
                Kind::Index,
                "logs",
                json!({"index_patterns": ["logs-*"], "priority": 10}),
                false
            )
            .is_ok());
        assert_eq!(
            t.put(Kind::Index, "logs", json!({"index_patterns": ["z*"]}), true)
                .unwrap_err()
                .status,
            400
        );
        assert_eq!(
            t.put(Kind::Index, "bad name", json!({"index_patterns": ["z*"]}), false)
                .unwrap_err()
                .status,
            400
        );
        assert_eq!(
            t.put(
                Kind::Index,
                "ds",
                json!({"index_patterns": ["z*"], "data_stream": {"allow_custom_routing": true}}),
                false
            )
            .unwrap_err()
            .status,
            400
        );
        assert_eq!(t.put(Kind::Component, "c", json!({}), false).unwrap_err().status, 400);
    }

    #[test]
    fn get_delete_and_simulate() {
        let mut t = sample();
        assert_eq!(
            t.get(Kind::Index, None).unwrap()["index_templates"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        assert_eq!(
            t.get(Kind::Index, Some("logs-a*")).unwrap()["index_templates"][0]["name"],
            json!("logs-app")
        );
        assert_eq!(t.get(Kind::Index, Some("zz*")).unwrap()["index_templates"], json!([]));
        assert_eq!(t.get(Kind::Index, Some("zz")).unwrap_err().status, 404);
        assert_eq!(
            t.get(Kind::Component, Some("base")).unwrap()["component_templates"][0]["name"],
            json!("base")
        );
        assert!(t.exists(Kind::Index, "logs") && !t.exists(Kind::Legacy, "logs"));
        // a component in use cannot be removed
        assert_eq!(t.delete(Kind::Component, "base").unwrap_err().status, 400);
        assert_eq!(t.delete(Kind::Index, "nope").unwrap_err().status, 404);
        // (recorded from Elasticsearch 9.5.7: of several names all or none, and patterns only alone)
        for (names, missing) in [
            ("logs,nope", "nope"),
            ("nope,logs,no", "nope,no"),
            ("logs*,logs", "logs*"),
        ] {
            let e = t.delete(Kind::Index, names).unwrap_err();
            assert_eq!(e.reason, format!("index_template [{missing}] missing"));
        }
        assert_eq!(t.delete(Kind::Component, "base,nope").unwrap_err().reason, "nope");
        assert_eq!(
            t.delete(Kind::Legacy, "a,b").unwrap_err().reason,
            "index_template [a,b] missing"
        );
        assert_eq!(t.delete(Kind::Legacy, "a*").unwrap_err().status, 404);
        t.delete(Kind::Legacy, "*").unwrap();
        let sim = t.simulate_index("logs-app-7", None, None).unwrap();
        assert_eq!(sim["template"]["settings"]["index"]["number_of_shards"], json!("1"));
        assert_eq!(sim["overlapping"][0]["name"], json!("logs"));
        t.delete(Kind::Index, "logs*").unwrap();
        assert!(t.index.is_empty());
        t.delete(Kind::Component, "base,extra").unwrap();
        assert!(t.component.is_empty());
    }

    #[test]
    fn pattern_intersection() {
        assert!(globs_intersect("logs-*", "logs-2*"));
        assert!(globs_intersect("*-prod", "logs-*"));
        assert!(globs_intersect("a*c", "ab*"));
        assert!(!globs_intersect("logs-*", "metrics-*"));
        assert!(!globs_intersect("a", "b"));
        assert!(globs_intersect("*", "anything"));
    }
}
