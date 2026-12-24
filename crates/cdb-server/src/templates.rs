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
use cdb_common::sync::Arc;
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
    match body.get("index_patterns") {
        Some(J::String(s)) => vec![s.clone()],
        Some(J::Array(a)) => a.iter().filter_map(|x| x.as_str().map(String::from)).collect(),
        _ => vec![],
    }
}

fn priority(body: &J) -> u64 {
    body.get("priority").and_then(whole).map_or(0, |p| p.max(0) as u64)
}

/// A whole number, also given as text; a fraction is cut off, as Elasticsearch does it.
fn whole(v: &J) -> Option<i64> {
    match v {
        J::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        J::String(s) => s.trim().parse().ok(),
        _ => None,
    }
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

/// Settings in the one shape they are merged in: flat keys with the `index.` prefix.
fn flat_settings(v: &J) -> Map<String, J> {
    fn walk(prefix: &str, v: &J, out: &mut Map<String, J>) {
        match v {
            J::Object(o) if !o.is_empty() => {
                for (k, x) in o {
                    let key = if prefix.is_empty() {
                        k.clone()
                    } else {
                        format!("{prefix}.{k}")
                    };
                    walk(&key, x, out);
                }
            }
            x => {
                let key = if prefix.starts_with("index.") {
                    prefix.to_string()
                } else {
                    format!("index.{prefix}")
                };
                out.insert(key, x.clone());
            }
        }
    }
    let mut out = Map::new();
    if v.is_object() {
        walk("", v, &mut out);
    }
    out
}

/// Deep merge of JSON objects: `over` wins on conflicts, objects are merged key by key.
fn merge(base: &mut J, over: &J) {
    match (base, over) {
        (J::Object(b), J::Object(o)) => {
            for (k, v) in o {
                match b.get_mut(k) {
                    Some(slot) if slot.is_object() && v.is_object() => merge(slot, v),
                    _ => {
                        b.insert(k.clone(), v.clone());
                    }
                }
            }
        }
        (b, o) => *b = o.clone(),
    }
}

/// Adds one layer (`settings` / `mappings` / `aliases`) to what is accumulated so far.
fn layer(settings: &mut Map<String, J>, mappings: &mut J, aliases: &mut J, part: &J) {
    if let Some(s) = part.get("settings") {
        for (k, v) in flat_settings(s) {
            settings.insert(k, v);
        }
    }
    if let Some(m) = part.get("mappings").filter(|m| m.is_object()) {
        merge(mappings, m);
    }
    if let Some(a) = part.get("aliases").filter(|a| a.is_object()) {
        merge(aliases, a);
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
        part(&mut t[body]["template"]);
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
                if let Some(bad) = pats
                    .iter()
                    .find(|p| p.is_empty() || p.contains([' ', ',', '#', '"', ':']) || p.starts_with('_'))
                {
                    return Err(invalid(format!(
                        "index_template [{name}] invalid, cause [index_pattern [{bad}] must not contain a space, a comma, '\"', ':' or '#' or start with '_']"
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
                        ("hidden" | "allow_custom_routing", J::Bool(false)) => {}
                        _ => return Err(EsError::unsupported(format!("data stream option [{k}]"))),
                    }
                }
            }
            let missing: Vec<&str> = body
                .get("composed_of")
                .and_then(|c| c.as_array())
                .into_iter()
                .flatten()
                .filter_map(|c| c.as_str())
                .filter(|c| !self.component.contains_key(*c))
                .collect();
            if !missing.is_empty() {
                return Err(invalid(format!(
                    "index template [{name}] specifies component templates [{}] that do not exist",
                    missing.join(", ")
                )));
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

    pub fn delete(&mut self, kind: Kind, expr: &str) -> EsResult<()> {
        let names = self.matching(kind, expr);
        if names.is_empty() {
            return Err(match kind {
                Kind::Component => EsError::new(404, "resource_not_found_exception", expr.to_string()),
                _ => EsError::new(
                    404,
                    "index_template_missing_exception",
                    format!("index_template [{expr}] missing"),
                ),
            });
        }
        if kind == Kind::Component {
            for n in &names {
                let users: Vec<&str> = self
                    .index
                    .iter()
                    .filter(|(_, b)| {
                        b.get("composed_of")
                            .and_then(|c| c.as_array())
                            .is_some_and(|c| c.iter().any(|x| x.as_str() == Some(n)))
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
        for n in names {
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
        let get = |n: &String| self.map(kind).get(n).map_or(J::Null, |t| (**t).clone());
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
    fn winner(&self, index: &str) -> Option<(&String, &Arc<J>)> {
        self.index
            .iter()
            .filter(|(_, b)| patterns(b).iter().any(|p| crate::util::wildcard(p, index)))
            .max_by_key(|(n, b)| (priority(b), std::cmp::Reverse((*n).clone())))
    }

    /// The template of a data stream of this name: the composable template that applies, when it declares
    /// `data_stream`.
    pub fn data_stream_template(&self, name: &str) -> Option<String> {
        self.winner(name)
            .filter(|(_, t)| t.get("data_stream").is_some())
            .map(|(n, _)| n.clone())
    }

    /// What the templates contribute to an index of this name: (settings, mappings, aliases), and the name
    /// of the composable template used.
    fn resolve(&self, index: &str) -> (Map<String, J>, J, J, Option<String>) {
        let (mut settings, mut mappings, mut aliases) = (Map::new(), json!({}), json!({}));
        if let Some((name, t)) = self.winner(index) {
            for c in t.get("composed_of").and_then(|c| c.as_array()).into_iter().flatten() {
                if let Some(part) = c
                    .as_str()
                    .and_then(|c| self.component.get(c))
                    .and_then(|c| c.get("template"))
                {
                    layer(&mut settings, &mut mappings, &mut aliases, part);
                }
            }
            if let Some(part) = t.get("template") {
                layer(&mut settings, &mut mappings, &mut aliases, part);
            }
            return (settings, mappings, aliases, Some(name.clone()));
        }
        let mut legacy: Vec<(&String, &Arc<J>)> = self
            .legacy
            .iter()
            .filter(|(_, b)| patterns(b).iter().any(|p| crate::util::wildcard(p, index)))
            .collect();
        legacy.sort_by_key(|(n, b)| (b.get("order").and_then(|x| x.as_i64()).unwrap_or(0), (*n).clone()));
        for (_, t) in legacy {
            layer(&mut settings, &mut mappings, &mut aliases, t);
        }
        (settings, mappings, aliases, None)
    }

    /// Whether any template sets a default or final pipeline (a pre-check the write paths run per request, so
    /// it only looks at keys and allocates nothing). May say yes for a field of that name, never a wrong no.
    pub fn mentions_pipeline(&self) -> bool {
        fn has(v: &J) -> bool {
            match v {
                J::Object(o) => o
                    .iter()
                    .any(|(k, x)| k.ends_with("default_pipeline") || k.ends_with("final_pipeline") || has(x)),
                _ => false,
            }
        }
        self.index
            .values()
            .chain(self.component.values())
            .chain(self.legacy.values())
            .any(|t| has(t))
    }

    /// The body an index of this name is created with: the templates, then the request on top.
    /// A request to an index no template matches is returned unchanged.
    pub fn apply(&self, index: &str, request: &J) -> J {
        if self.index.is_empty() && self.legacy.is_empty() {
            return request.clone();
        }
        let (mut settings, mut mappings, mut aliases, _) = self.resolve(index);
        if settings.is_empty() && mappings == json!({}) && aliases == json!({}) {
            return request.clone();
        }
        layer(&mut settings, &mut mappings, &mut aliases, request);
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
    pub fn simulate(&self, index: &str) -> J {
        let (settings, mappings, aliases, used) = self.resolve(index);
        let overlapping: Vec<J> = self
            .index
            .iter()
            .filter(|(n, b)| Some(*n) != used.as_ref() && patterns(b).iter().any(|p| crate::util::wildcard(p, index)))
            .map(|(n, b)| json!({"name": n, "index_patterns": patterns(b)}))
            .collect();
        json!({
            "template": {"settings": J::Object(settings), "mappings": mappings, "aliases": aliases},
            "overlapping": overlapping,
        })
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

    #[test]
    fn mentions_pipeline_finds_every_spelling() {
        let with = |b: J| {
            Templates {
                index: [("t".to_string(), Arc::new(b))].into(),
                ..Default::default()
            }
            .mentions_pipeline()
        };
        assert!(with(json!({"template": {"settings": {"index.default_pipeline": "p"}}})));
        assert!(with(
            json!({"template": {"settings": {"index": {"final_pipeline": "p"}}}})
        ));
        assert!(with(json!({"template": {"settings": {"default_pipeline": "p"}}})));
        assert!(!with(
            json!({"_meta": {"note": "no default_pipeline here"}, "template": {"settings": {"a": 1}}})
        ));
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
        let sim = t.simulate("logs-app-7");
        assert_eq!(sim["template"]["settings"]["index.number_of_shards"], json!(1));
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
