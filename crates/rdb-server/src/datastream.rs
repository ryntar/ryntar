//! Data streams: a name that writes go to and searches read from, backed by hidden indices
//! `.ds-<name>-<yyyy.MM.dd>-<generation>`. Writes go to the newest backing index and must create documents
//! that have an `@timestamp`; `_rollover` adds a backing index. A data stream is created by the first write
//! to a name an index template with `data_stream` matches, or by `PUT _data_stream/<name>`.
//!
//! The streams are kept as cluster-wide documents of the section `data_streams`:
//! `{"template", "generation", "indices": [...]}`; what else may be in them: [`crate::dschange`], [`crate::dslife`].

use rdb_common::sync::Arc;

use serde_json::{json, Value as J};

use crate::api::Server;
use crate::error::{EsError, EsResult};
use crate::index::Index;

pub(crate) const SECTION: &str = "data_streams";
/// By index: when it was rolled over, by the stream or alias it was the write index of. The age of an index in its
/// lifecycle counts from there.
pub(crate) const ROLLOVERS: &str = "rollovers";

/// `yyyy.MM.dd` of the current day (UTC).
pub(crate) fn today() -> String {
    let days = (crate::util::now_ms() / 86_400_000) as i64;
    // civil date from days since 1970-01-01 (Howard Hinnant's algorithm)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}.{m:02}.{d:02}")
}

fn backing_name(name: &str, generation: u64) -> String {
    format!(".ds-{name}-{}-{generation:06}", today())
}

/// The stream of this name, if there is one. (From the catalog, which gets a stream and its indices at once: a node hears
/// of a new cluster state a moment before its catalog is made of it, and would know a stream without its index.)
pub fn get(srv: &Server, name: &str) -> Option<Arc<J>> {
    srv.cat().meta.get(SECTION)?.get(name).cloned()
}

/// Whether `meta` has a stream of this name.
pub(crate) fn is_in(meta: &crate::index::MetaDocs, name: &str) -> bool {
    meta.get(SECTION).is_some_and(|s| s.contains_key(name))
}

/// Every stream: name → state (from the catalog, as [`get`]).
pub fn all(srv: &Server) -> crate::index::Docs {
    srv.cat().meta.get(SECTION).cloned().unwrap_or_default()
}

/// The stream that has the index, how many indices it has, and whether it writes to this one.
pub(crate) fn stream_of(srv: &Server, index: &str) -> Option<(String, usize, bool)> {
    let cat = srv.cat();
    let found = cat.meta.get(SECTION)?.iter().find_map(|(name, ds)| {
        let list = ds["indices"].as_array()?;
        let at = list.iter().position(|i| i == index)?;
        Some((name.clone(), list.len(), at + 1 == list.len()))
    });
    found
}

/// Whether wildcards leave out the stream `name`: its template says so, or its name begins with a dot.
pub(crate) fn is_hidden(name: &str, ds: &J) -> bool {
    ds["hidden"].as_bool().unwrap_or_else(|| name.starts_with('.'))
}

pub(crate) fn indices_of(ds: &J) -> Vec<String> {
    ds["indices"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|x| x.as_str().map(String::from))
        .collect()
}

/// Creates a backing index of a stream from the stream's template, with `@timestamp` mapped as a date.
/// `old`: the write index until now. The aliases of a stream are those of its indices: the new one gets them, too.
fn create_backing(srv: &Server, name: &str, index: &str, with: Option<J>, old: Option<&str>) -> EsResult<Arc<Index>> {
    let mut body = match get(srv, name) {
        Some(ds) => srv.templates().of_next_index(name, &ds),
        None => srv.templates().apply(name, &J::Null),
    };
    if !body.is_object() {
        body = json!({});
    }
    let props = body
        .as_object_mut()
        .map(|o| o.entry("mappings").or_insert_with(|| json!({})))
        .and_then(|m| m.as_object_mut())
        .map(|m| m.entry("properties").or_insert_with(|| json!({})));
    if let Some(J::Object(p)) = props {
        p.entry("@timestamp").or_insert_with(|| json!({"type": "date"}));
    }
    let cat = srv.cat();
    for (alias, m) in old
        .iter()
        .flat_map(|old| cat.aliases.iter().filter_map(|(a, m)| Some((a, m.get(*old)?))))
    {
        let mut def = json!({});
        let parts = [
            ("filter", m.filter.as_ref().map(|f| (**f).clone())),
            ("index_routing", m.index_routing.as_ref().map(|r| json!(&**r))),
            ("search_routing", m.search_routing.as_ref().map(|r| json!(&**r))),
            ("is_hidden", m.is_hidden.map(J::Bool)),
        ];
        // (which of them is written to is not said again: writes go to the last index of the stream)
        for (k, v) in parts {
            if let Some(v) = v {
                def[k] = v;
            }
        }
        body["aliases"][alias.as_str()] = def;
    }
    drop(cat);
    // (only the template of the stream counts, not those that match the name of the index)
    let how = crate::cluster::Making {
        moves: with,
        composed: true,
        rolls: None,
    };
    match srv.node.get() {
        Some(n) => crate::cluster::create_index_with(n, index, &body, how),
        None => crate::index::more_changes(2, || srv.keep_index(index, &body, true)),
    }
}

/// The document `now` of a stream with one more index at its end, the generation being that of `next`.
pub(crate) fn with_index(now: &J, next: &J, index: &str) -> J {
    let mut d = now.clone();
    d["generation"] = json!(now["generation"].as_u64().max(next["generation"].as_u64()));
    let mut all = indices_of(now);
    if !all.iter().any(|i| i == index) {
        all.push(index.to_string());
    }
    d["indices"] = json!(all);
    d
}

/// Creates the backing index `index` of the stream `name`, whose document is `doc` from then on; `old`: the write
/// index until now, which rolled over. Both or neither where the masters can do that. Where the index was made and the
/// stream was not told of it (the node stopped between the two), the empty index is taken.
fn add_backing(srv: &Server, name: &str, index: &str, doc: J, old: Option<&str>) -> EsResult<Arc<Index>> {
    let at = crate::util::now_ms() as u64;
    let told = || get(srv, name).is_some_and(|d| indices_of(&d).iter().any(|i| i == index));
    // (a stream that rolls over is there: only its new index is added to what it is by then)
    let rolls = doc["generation"].as_u64().is_some_and(|g| g > 1);
    let with = srv.node.get().filter(|n| n.masters_know(1)).map(|n| {
        let rolled: Vec<J> = old.iter().map(|o| json!([o, name, at])).collect();
        let mut stream = vec![json!(SECTION), json!(name), doc.clone()];
        if rolls && n.masters_know(2) {
            stream.push(json!(index));
        }
        json!({"meta": [stream], "rolled": rolled})
    });
    let made = match create_backing(srv, name, index, with, old) {
        Err(e) if e.typ == "resource_already_exists_exception" => {
            // (one with documents was not made for the stream just now)
            let full = |i: &Arc<Index>| srv.rollover_measure(i).is_ok_and(|m| m.0 > 0);
            let there = srv.cat().indices.get(index).cloned();
            if there.as_ref().is_some_and(full) && !told() {
                return Err(e);
            }
            // (another request made it and is about to tell the stream)
            let wait = std::time::Duration::from_secs(if srv.node.get().is_some() { 30 } else { 1 });
            let end = std::time::Instant::now() + wait;
            while !told() && std::time::Instant::now() < end {
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            let left = srv.cat().indices.get(index).cloned();
            match left {
                Some(i) if !told() && srv.rollover_measure(&i)?.0 == 0 => i,
                _ => return Err(e),
            }
        }
        r => r?,
    };
    if told() {
        return Ok(made);
    }
    // (before the stream moves on: without the date the old index would be as old as its creation)
    if let Some(old) = old {
        note_rollover(srv, old, name, at)?;
    }
    let told = srv.meta_change(SECTION, name, |now| match now {
        Some(now) if rolls => Ok(with_index(now, &doc, index)),
        None if rolls => Err(EsError::index_not_found(name)),
        _ => Ok(doc.clone()),
    });
    if told.as_ref().is_err_and(|e| e.typ == "index_not_found_exception") {
        // (the stream was deleted meanwhile: this index is of nobody)
        srv.delete_this_index(&made)?;
    }
    told.map(|()| made)
}

pub(crate) fn valid_stream_name(name: &str) -> EsResult<()> {
    const BAD: [char; 10] = [' ', '"', '*', ',', '/', '<', '>', '?', '\\', '|'];
    let wrong = |what: &str| Err(EsError::illegal(format!("data_stream [{name}] {what}")));
    match name {
        _ if name.chars().any(char::is_uppercase) => return wrong("must be lowercase"),
        "." | ".." => return wrong("must not be '.' or '..'"),
        _ if name.contains('#') => return wrong("must not contain '#'"),
        _ if name.contains(':') => return wrong("must not contain ':'"),
        _ if name.starts_with(['_', '-', '+']) => return wrong("must not start with '_', '-', or '+'"),
        _ if name.starts_with(".ds-") => return wrong("must not start with '.ds-'"),
        _ if name.len() > 255 => return wrong(&format!("index name is too long, ({} > 255)", name.len())),
        _ => {}
    }
    if name.contains(BAD) {
        return Err(EsError::illegal(format!(
            "data_stream [{name}] must not contain the following characters [' ','\"','*',',','/','<','>','?','\\','|']"
        )));
    }
    Ok(())
}

/// Refuses the name of a stream that an index or an alias has: writes would go to one of them and searches to the other.
pub(crate) fn name_is_free(cat: &crate::index::Catalog, name: &str) -> EsResult<()> {
    let what = match () {
        _ if cat.indices.contains_key(name) => format!("data stream [{name}] conflicts with index"),
        _ if cat.aliases.contains_key(name) => format!("{name} (alias) conflicts with data stream"),
        _ if crate::esql::view::is_in(&cat.meta, name) => return Err(is_a_view(name)),
        _ => return Ok(()),
    };
    Err(name_taken(&what))
}

/// (as Elasticsearch 9.5.7 says it)
pub(crate) fn is_a_view(name: &str) -> EsError {
    EsError::new(
        400,
        "resource_already_exists_exception",
        format!("data_stream [{name}] already exists as an ESQL view"),
    )
}

pub(crate) fn name_taken(what: &str) -> EsError {
    EsError::new(
        400,
        "illegal_state_exception",
        format!(
            "index, alias and data stream names need to be unique, but the following duplicates were found [{what}]"
        ),
    )
}

/// Creates the stream `name`; its template must exist and declare `data_stream`.
pub fn create(srv: &Server, name: &str) -> EsResult<Arc<Index>> {
    let exists = || {
        EsError::new(
            400,
            "resource_already_exists_exception",
            format!("data_stream [{name}] already exists"),
        )
    };
    if get(srv, name).is_some() {
        return Err(exists());
    }
    let no_template = || EsError::illegal(format!("no matching index template found for data stream [{name}]"));
    let Some(template) = srv.with_templates(|t| t.data_stream_template(name)) else {
        return Err(no_template());
    };
    valid_stream_name(name)?;
    name_is_free(&srv.cat(), name)?;
    let backing = backing_name(name, 1);
    let mut doc = json!({"template": template, "generation": 1, "indices": [backing]});
    if let J::Object(doc) = &mut doc {
        doc.extend(srv.with_templates(|t| t.of_data_stream(&template)));
    }
    let made = add_backing(srv, name, &backing, doc.clone(), None).map_err(|e| match e.typ.as_str() {
        // (made by another request meanwhile)
        "resource_already_exists_exception" if get(srv, name).is_some() => exists(),
        _ => e,
    })?;
    // (an index or an alias made meanwhile; one made from here on is refused for the stream. The masters look at both
    // at once)
    // (its template may have gone meanwhile: it is kept only for the streams that there are)
    let templated = || match srv.with_templates(|t| t.data_stream_template(name)) {
        Some(_) => Ok(()),
        None => Err(no_template()),
    };
    let taken = name_is_free(&srv.cat(), name);
    let taken = taken.and_then(|()| templated());
    if taken.is_err() && srv.meta_replace(SECTION, name, Some(&doc), None)? {
        srv.delete_this_index(&made)?;
        return taken.map(|()| made);
    }
    Ok(made)
}

/// Of a stream that is to roll over with its next write: the generation it had when that was asked.
const LAZY: &str = "lazy_rollover";

/// Whether the next write to the stream makes its next index.
fn rolls_on_write(ds: &J) -> bool {
    ds[LAZY].is_u64() && ds[LAZY] == ds["generation"]
}

/// The indices of the stream are other ones: its next generation. A rollover that waits for the next write still does.
pub(crate) fn next_generation(ds: &mut J) {
    let waits = rolls_on_write(ds);
    ds["generation"] = json!(ds["generation"].as_u64().unwrap_or(1) + 1);
    if waits {
        ds[LAZY] = ds["generation"].clone();
    }
}

/// Whether the request asks for a rollover with the next write.
pub(crate) fn lazy(req: &crate::http::Request, stream: bool, conditions: &[Condition]) -> EsResult<bool> {
    if !req.param("lazy").map_or(Ok(false), crate::snapshot::boolean)? {
        return Ok(false);
    }
    if !stream {
        return Err(EsError::illegal(
            "Lazy rollover can be applied only on a data stream. Please remove the query parameter 'lazy'.",
        ));
    }
    if !conditions.is_empty() {
        return Err(EsError::illegal(
            "Lazy rollover can be used only without any conditions. Please remove the conditions from the request body \
             or the query parameter 'lazy'.",
        ));
    }
    Ok(true)
}

/// (a stream whose write index may not be changed keeps it)
fn may_roll_over(write: &Index) -> EsResult<()> {
    write.check_blocks(&["read_only", "metadata"])
}

/// `POST <stream>/_rollover?lazy`: the next write to the stream makes its next index.
pub(crate) fn rollover_later(srv: &Server, name: &str, dry_run: bool) -> EsResult<J> {
    let ds = get(srv, name).ok_or_else(|| EsError::index_not_found(name))?;
    newest(srv, &ds).map_or(Ok(()), |w| may_roll_over(&w))?;
    if !dry_run {
        srv.meta_change(SECTION, name, |now| {
            let mut ds = now.cloned().ok_or_else(|| EsError::index_not_found(name))?;
            ds[LAZY] = ds["generation"].clone();
            Ok(ds)
        })?;
    }
    Ok(json!({
        "acknowledged": !dry_run, "shards_acknowledged": false, "old_index": indices_of(&ds).last(),
        "new_index": backing_name(name, ds["generation"].as_u64().unwrap_or(1) + 1),
        "rolled_over": false, "dry_run": dry_run, "lazy": true, "conditions": {}
    }))
}

/// The index a write to `name` goes to when `name` is a data stream (or would become one): `None` when it is
/// not one. Only document creation is allowed, and the document must have an `@timestamp`.
pub fn write_index(srv: &Server, name: &str, create_op: bool, source: Option<&[u8]>) -> EsResult<Option<Arc<Index>>> {
    let existing = get(srv, name);
    if existing.is_none() && (srv.cat().indices.contains_key(name) || srv.cat().aliases.contains_key(name)) {
        return Ok(None);
    }
    if existing.is_none() && srv.with_templates(|t| t.data_stream_template(name)).is_none() {
        return Ok(None);
    }
    check_doc(name, create_op, source)?;
    let ds = match existing {
        Some(ds) if rolls_on_write(&ds) => {
            let done = rollover(srv, name, false, &[]);
            let ds = get(srv, name).ok_or_else(|| EsError::index_not_found(name))?;
            // (another write may have done it meanwhile)
            match done {
                Err(e) if rolls_on_write(&ds) => return Err(e),
                _ => ds,
            }
        }
        Some(ds) => ds,
        None => {
            srv.with_templates(|t| t.check_auto_create(name))?;
            match create(srv, name) {
                Ok(_) => get(srv, name).unwrap_or_default(),
                Err(e) if e.typ == "resource_already_exists_exception" => get(srv, name).unwrap_or_default(),
                Err(e) => return Err(e),
            }
        }
    };
    newest(srv, &ds).map(Some).ok_or_else(|| EsError::index_not_found(name))
}

/// The backing index the documents of a stream go to.
fn newest(srv: &Server, ds: &J) -> Option<Arc<Index>> {
    let last = ds["indices"].as_array()?.last()?.as_str()?;
    srv.cat().indices.get(last).cloned()
}

/// The same of the stream `name`, if there is one.
pub(crate) fn current(srv: &Server, name: &str) -> Option<Arc<Index>> {
    newest(srv, &*get(srv, name)?)
}

/// Whether the text of a document has a value of `@timestamp`: found without a tree of the document, which takes many
/// times its text.
fn has_timestamp(src: &[u8]) -> bool {
    use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};
    /// a key: whether it is the one
    struct Key(bool);
    impl<'de> Deserialize<'de> for Key {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Key, D::Error> {
            struct V;
            impl Visitor<'_> for V {
                type Value = Key;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("a key")
                }
                fn visit_str<E>(self, k: &str) -> Result<Key, E> {
                    Ok(Key(k == "@timestamp"))
                }
            }
            d.deserialize_str(V)
        }
    }
    struct Doc(bool);
    impl<'de> Deserialize<'de> for Doc {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Doc, D::Error> {
            struct V;
            impl<'de> Visitor<'de> for V {
                type Value = Doc;
                fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                    f.write_str("an object")
                }
                fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Doc, A::Error> {
                    let mut has = false;
                    while let Some(Key(it)) = m.next_key()? {
                        match it {
                            // (the last one counts)
                            true => has = m.next_value::<Option<IgnoredAny>>()?.is_some(),
                            false => drop(m.next_value::<IgnoredAny>()?),
                        }
                    }
                    Ok(Doc(has))
                }
            }
            d.deserialize_map(V)
        }
    }
    // (what cannot be read is refused by the parser of documents, which tells why)
    crate::jsonin::from_slice::<Doc>(src).map_or(true, |d| d.0)
}

/// What a data stream asks of a document written to it.
fn check_doc(name: &str, create_op: bool, source: Option<&[u8]>) -> EsResult<()> {
    if !create_op {
        let mut e = EsError::illegal("only write ops with an op_type of create are allowed in data streams");
        let mut c = EsError::index_not_found(name);
        c.extra.push(("excluded_ds".into(), J::String("true".into())));
        e.extra.push(("caused_by".into(), J::Object(c.cause())));
        return Err(e);
    }
    if let Some(src) = source {
        if !has_timestamp(src) {
            let why = "data stream timestamp field [@timestamp] is missing";
            // (the position is where the parser stands after the document: its end)
            let text = String::from_utf8_lossy(src);
            let line = text.trim_end().lines().count().max(1);
            let col = text.trim_end().lines().last().map_or(0, |l| l.chars().count());
            let mut e = EsError::document_parsing(format!("[{line}:{col}] failed to parse: {why}"));
            e.extra.push(("failure_store".into(), J::String("not_enabled".into())));
            e.extra
                .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
            return Err(e);
        }
    }
    Ok(())
}

/// The streams that a bulk request could not create: tried once, not for each of its documents (it may take long).
#[derive(Default)]
pub struct Failed(std::collections::HashMap<String, EsError>);

impl Failed {
    /// Why the document cannot be written, when its stream could not be created.
    pub fn check(&self, name: &str, create_op: bool, source: Option<&[u8]>) -> EsResult<()> {
        let Some(e) = self.0.get(name) else { return Ok(()) };
        check_doc(name, create_op, source)?;
        Err(e.clone())
    }

    /// `e`: what a write to `name` gave.
    pub fn note(&mut self, srv: &Server, name: &str, create_op: bool, source: Option<&[u8]>, e: &EsError) {
        if get(srv, name).is_none() && check_doc(name, create_op, source).is_ok() {
            self.0.insert(name.to_string(), e.clone());
        }
    }

    /// Creates the stream `name` for the first of its documents that it takes (`docs`: the action and the source).
    pub fn create<'a>(&mut self, srv: &Server, name: &str, mut docs: impl Iterator<Item = (bool, Option<&'a [u8]>)>) {
        if get(srv, name).is_some() || srv.with_templates(|t| t.data_stream_template(name)).is_none() {
            return;
        }
        if docs.any(|(create_op, source)| check_doc(name, create_op, source).is_ok()) {
            match create(srv, name) {
                Err(e) if get(srv, name).is_none() => {
                    self.0.insert(name.to_string(), e);
                }
                _ => {}
            }
        }
    }
}

/// A rollover condition: its name (`max_docs`, ...) and limit (a count, milliseconds or bytes).
pub struct Condition {
    name: String,
    limit: u64,
    /// `-1`: no limit, which every index has reached
    none: bool,
}

const COUNT: [&str; 4] = [
    "max_docs",
    "max_primary_shard_docs",
    "min_docs",
    "min_primary_shard_docs",
];
const AGE: [&str; 2] = ["max_age", "min_age"];
const SIZE: [&str; 4] = [
    "max_size",
    "max_primary_shard_size",
    "min_size",
    "min_primary_shard_size",
];

/// The `conditions` of a `_rollover` body.
pub fn parse_conditions(body: &J) -> EsResult<Vec<Condition>> {
    let Some(o) = body.as_object() else { return Ok(vec![]) };
    for k in o.keys() {
        if !matches!(k.as_str(), "conditions" | "mappings" | "settings" | "aliases" | "lazy") {
            return Err(EsError::x_content(format!("[{{pos}}] [rollover] unknown field [{k}]")).at_key(k));
        }
    }
    let Some(c) = o.get("conditions") else {
        return Ok(vec![]);
    };
    let c = c
        .as_object()
        .ok_or_else(|| EsError::x_content("[rollover] failed to parse field [conditions]"))?;
    let fail = |k: &str, why: String| {
        let mut e = EsError::x_content(format!("[{{pos}}] [rollover_conditions] failed to parse field [{k}]"));
        e.extra
            .push(("caused_by".into(), J::Object(EsError::illegal(why).cause())));
        EsError::wrapped(e.at_value(k), "[rollover] failed to parse field [conditions]")
    };
    let mut out = Vec::new();
    for (k, v) in c {
        let text = v.as_str().map(String::from).unwrap_or_else(|| v.to_string());
        let given = match k.as_str() {
            k if AGE.contains(&k) => limit_of(&text, false),
            k if SIZE.contains(&k) => limit_of(&text, true),
            _ => None,
        };
        let none = given == Some(None);
        let given = given.map(Option::unwrap_or_default);
        // (a number of documents may be a text, and less than none is what every index has)
        let count = || {
            let n = v.as_f64().or_else(|| v.as_str()?.trim().parse().ok())?;
            let whole = v.as_i64().or_else(|| v.as_str()?.trim().parse().ok());
            whole.or((n.abs() < 9e15).then_some(n as i64))
        };
        if let Some(n) = count().filter(|n| *n < 0 && COUNT.contains(&k.as_str())) {
            out.push(Condition {
                name: k.clone(),
                limit: n.unsigned_abs(),
                none: true,
            });
            continue;
        }
        let limit = if COUNT.contains(&k.as_str()) {
            count()
                .map(|n| n as u64)
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                .ok_or_else(|| fail(k, format!("For input string: \"{text}\"")))?
        } else if AGE.contains(&k.as_str()) {
            given.ok_or_else(|| {
                fail(
                    k,
                    format!("failed to parse setting [{k}] with value [{text}] as a time value: unit is missing or unrecognized"),
                )
            })?
        } else if SIZE.contains(&k.as_str()) {
            given.ok_or_else(|| {
                fail(
                    k,
                    format!("failed to parse setting [{k}] with value [{text}] as a size in bytes: unit is missing or unrecognized"),
                )
            })?
        } else {
            let all: Vec<&str> = COUNT.iter().chain(AGE.iter()).chain(SIZE.iter()).copied().collect();
            let hint = crate::query::did_you_mean(k, &all);
            let e = EsError::x_content(format!("[{{pos}}] [rollover_conditions] unknown field [{k}]{hint}")).at_key(k);
            // (the parser has moved on to the value when the field is reported)
            return Err(EsError::wrapped(e, "[rollover] failed to parse field [conditions]").at_value(k));
        };
        out.push(Condition {
            name: k.clone(),
            limit,
            none,
        });
    }
    if out.iter().any(|c| c.name.starts_with("min_")) && !out.iter().any(|c| c.name.starts_with("max_")) {
        return Err(EsError::new(
            400,
            "action_request_validation_exception",
            "Validation Failed: 1: at least one max_* rollover condition must be set when using min_* conditions;",
        ));
    }
    Ok(out)
}

/// A limit of a rollover in milliseconds, or in bytes if it is one of `size`; `Some(None)`: `-1`, which is no limit.
pub(crate) fn limit_of(text: &str, size: bool) -> Option<Option<u64>> {
    match text.trim() {
        "0" => Some(Some(0)),
        "-1" => Some(None),
        "-1b" if size => Some(None),
        t if size => byte_size(t).map(Some),
        t => crate::util::parse_duration(t).map(|d| Some(d.as_millis() as u64)),
    }
}

/// `1gb`, `10mb`, `512b`, ... in bytes.
pub(crate) fn byte_size(s: &str) -> Option<u64> {
    let s = s.trim().to_ascii_lowercase();
    let at = s.find(|c: char| !c.is_ascii_digit() && c != '.')?;
    let (n, u) = s.split_at(at);
    let n: f64 = n.parse().ok()?;
    // (`256 mb` is a size, too)
    let m: f64 = match u.trim() {
        "b" => 1.0,
        "kb" | "k" => 1024.0,
        "mb" | "m" => 1024f64.powi(2),
        "gb" | "g" => 1024f64.powi(3),
        "tb" | "t" => 1024f64.powi(4),
        "pb" | "p" => 1024f64.powi(5),
        _ => return None,
    };
    Some((n * m) as u64)
}

/// A value as Elasticsearch prints a `TimeValue` / `ByteSizeValue`: the largest unit it reaches, one decimal.
fn human(v: u64, units: &[(&str, u64)]) -> String {
    let (u, size) = units
        .iter()
        .find(|(_, s)| v >= *s)
        .copied()
        .unwrap_or(*units.last().unwrap_or(&("", 1)));
    let x = (v as u128 * 10 / size as u128) as f64 / 10.0; // (cut, not rounded)
    let t = format!("{x:.1}");
    format!("{}{u}", t.strip_suffix(".0").unwrap_or(&t))
}

impl Condition {
    fn key(&self) -> String {
        let shown = if self.none {
            match self.name.as_str() {
                n if AGE.contains(&n) => "-1".to_string(),
                n if COUNT.contains(&n) => format!("-{}", self.limit),
                _ => "-1b".into(),
            }
        } else if AGE.contains(&self.name.as_str()) {
            if self.limit == 0 {
                "0s".to_string()
            } else {
                human(
                    self.limit,
                    &[
                        ("d", 86_400_000),
                        ("h", 3_600_000),
                        ("m", 60_000),
                        ("s", 1000),
                        ("ms", 1),
                    ],
                )
            }
        } else if SIZE.contains(&self.name.as_str()) {
            human(
                self.limit,
                &[
                    ("pb", 1 << 50),
                    ("tb", 1 << 40),
                    ("gb", 1 << 30),
                    ("mb", 1 << 20),
                    ("kb", 1 << 10),
                    ("b", 1),
                ],
            )
        } else {
            self.limit.to_string()
        };
        format!("[{}: {shown}]", self.name)
    }

    /// Whether the write index meets the condition.
    /// Whether the condition holds for an index of `docs` documents and the given rollover numbers.
    fn met_with(&self, index: &crate::index::Index, docs: u64, numbers: (u64, u64, u64)) -> bool {
        let (bytes, shard_bytes, shard_docs) = numbers;
        let age = {
            let created: u128 = index
                .settings
                .read()
                .map(|s| s.creation.parse().unwrap_or(0))
                .unwrap_or(0);
            crate::util::now_ms().saturating_sub(created) as u64
        };
        let v = match self.name.trim_start_matches("max_").trim_start_matches("min_") {
            "docs" => docs,
            "primary_shard_docs" => shard_docs,
            "age" => age,
            "size" => bytes,
            "primary_shard_size" => shard_bytes,
            _ => 0,
        };
        v >= self.limit
    }
}

/// Whether an index meets rollover conditions (one of the `max_*` ones and all of the `min_*` ones; no
/// conditions — always), and what each condition gave.
pub fn conditions_met(
    srv: &Server,
    index: Option<&crate::index::Index>,
    conditions: &[Condition],
) -> EsResult<(bool, serde_json::Map<String, J>)> {
    let numbers = match index {
        Some(w) if !conditions.is_empty() => {
            let (docs, n) = srv.rollover_measure(w)?;
            Some((w, docs, n))
        }
        _ => None,
    };
    Ok(conditions_met_with(numbers, conditions))
}

/// `conditions_met` with the numbers of the index given (in cluster mode, gathered from the nodes).
pub fn conditions_met_with(
    index: Option<(&crate::index::Index, u64, (u64, u64, u64))>,
    conditions: &[Condition],
) -> (bool, serde_json::Map<String, J>) {
    let mut results = serde_json::Map::new();
    if conditions.is_empty() {
        return (true, results);
    }
    let met: Vec<(bool, bool)> = conditions
        .iter()
        .map(|c| {
            let m = index.is_some_and(|(w, docs, n)| c.met_with(w, docs, n));
            results.insert(c.key(), J::Bool(m));
            (c.name.starts_with("max_"), m)
        })
        .collect();
    let go = met.iter().any(|(max, m)| *max && *m) && met.iter().all(|(max, m)| *max || *m);
    (go, results)
}

/// The write index of an alias and whether the alias names it as such (a single member is the write index
/// without being named one).
pub fn write_of(srv: &Server, alias: &str) -> EsResult<(String, bool)> {
    let cat = srv.cat();
    let members = cat.aliases.get(alias).ok_or_else(|| {
        EsError::new(
            404,
            "resource_not_found_exception",
            format!("rollover target [{alias}] does not exist"),
        )
    })?;
    written_to(members)
        .map(|(w, named)| (w.clone(), named))
        .ok_or_else(|| EsError::illegal(format!("rollover target [{alias}] does not point to a write index")))
}

/// [`write_of`] for the members of an alias.
pub(crate) fn written_to(members: &crate::btree::BTreeMap<String, crate::index::AliasMeta>) -> Option<(&String, bool)> {
    let write = members.iter().find(|(_, m)| m.is_write == Some(true));
    // (the only member is written to unless the alias says that it is not)
    let mut only = members
        .iter()
        .filter(|(_, m)| members.len() == 1 && m.is_write.is_none());
    write.map(|w| (w.0, true)).or_else(|| only.next().map(|w| (w.0, false)))
}

/// Another rollover has moved the alias on since its write index was looked up.
pub(crate) fn moved_on() -> EsError {
    EsError::new(409, MOVED_ON, "the alias has another write index by now")
}

const MOVED_ON: &str = "rollover_conflict_exception";

/// Creates the index an alias rolls over to and gives it the alias, both or neither: an index left without the alias
/// would be in the way of every later rollover, which wants the same name.
pub fn create_rolled(srv: &Server, alias: &str, old: &str, new: &str, explicit_write: bool, body: &J) -> EsResult<()> {
    let at = crate::util::now_ms() as u64;
    if let Some(t) = srv.with_templates(|t| t.giving_alias(new, alias)) {
        return Err(EsError::illegal(format!(
            "Rollover alias [{alias}] can point to multiple indices, found duplicated alias [[{alias}]] in index template [{t}]"
        )));
    }
    let i = match srv.node.get() {
        Some(n) if !n.masters_know(1) => crate::cluster::create_index_with(n, new, body, Default::default())?,
        Some(n) => {
            let moves = {
                let cat = srv.cat();
                let was = cat
                    .aliases
                    .get(alias)
                    .and_then(|m| m.get(old))
                    .cloned()
                    .unwrap_or_default();
                let is_write = |w: Option<bool>| crate::index::AliasMeta {
                    is_write: w,
                    ..was.clone()
                };
                let mut set = vec![json!([alias, new, is_write(explicit_write.then_some(true))])];
                let mut remove = Vec::new();
                match explicit_write {
                    true => set.push(json!([alias, old, is_write(Some(false))])),
                    false => remove.push(json!([alias, old])),
                }
                json!({"set": set, "remove": remove, "rolled": [[old, alias, at]]})
            };
            let how = crate::cluster::Making {
                moves: Some(moves),
                composed: false,
                rolls: Some([alias.to_string(), old.to_string()]),
            };
            let i = crate::cluster::create_index_with(n, new, body, how)?;
            if srv.cat().aliases.get(alias).is_some_and(|m| m.contains_key(new)) {
                return Ok(());
            }
            // (this node is behind)
            i
        }
        // (the index and its alias in one step, also on the disk)
        None => {
            let before = std::cell::RefCell::new(None);
            let moves = |cat: &mut crate::index::Catalog| {
                *before.borrow_mut() = cat.aliases.get(alias).cloned();
                move_in(&mut cat.aliases, alias, old, new, explicit_write)?;
                record_rollover(&mut cat.meta, old, alias, at);
                Ok(())
            };
            let back = |cat: &mut crate::index::Catalog| {
                if let Some(members) = before.take() {
                    cat.aliases.insert(alias.to_string(), members);
                }
                if let Some(m) = cat.meta.get_mut(ROLLOVERS) {
                    m.remove(old);
                }
            };
            return crate::index::more_changes(1, || srv.keep_index_with(new, body, false, &moves, &back)).map(|_| ());
        }
    };
    move_alias(srv, alias, old, new, explicit_write).inspect_err(|_| {
        let _ = srv.delete_this_index(&i);
    })?;
    note_rollover(srv, old, alias, at)
}

/// [`record_rollover`] by itself, where it did not come with the rollover.
fn note_rollover(srv: &Server, index: &str, target: &str, at: u64) -> EsResult<()> {
    srv.meta_change(ROLLOVERS, index, |of| {
        let mut of = of.cloned().unwrap_or_else(|| json!({}));
        of[target] = json!(at);
        Ok(of)
    })
}

/// Moves an alias from the old write index to the new one, in the catalog of this node.
pub fn move_alias(srv: &Server, alias: &str, old: &str, new: &str, explicit_write: bool) -> EsResult<()> {
    srv.change_aliases(|cat| {
        let mut aliases = cat.aliases.clone();
        move_in(&mut aliases, alias, old, new, explicit_write)?;
        Ok((aliases, Vec::new()))
    })
}

fn move_in(aliases: &mut crate::api::Aliases, alias: &str, old: &str, new: &str, explicit_write: bool) -> EsResult<()> {
    // (deleted meanwhile: the next look tells that)
    let members = aliases.get_mut(alias).ok_or_else(moved_on)?;
    if written_to(members).is_none_or(|w| w.0 != old) {
        return Err(moved_on());
    }
    let mut meta = members.get(old).cloned().unwrap_or_default();
    if explicit_write {
        if let Some(m) = members.get_mut(old) {
            m.is_write = Some(false);
        }
    } else {
        members.remove(old);
    }
    meta.is_write = if explicit_write { Some(true) } else { None };
    members.insert(new.to_string(), meta);
    Ok(())
}

/// Takes deleted indices out of the lists of their data streams.
pub(crate) fn forget<'a>(meta: &mut crate::index::MetaDocs, gone: impl IntoIterator<Item = &'a str>) {
    let gone: std::collections::HashSet<&str> = gone.into_iter().collect();
    let goes = |i: &J| i.as_str().is_some_and(|i| gone.contains(i));
    for ds in meta.get_mut(SECTION).into_iter().flat_map(|m| m.values_mut()) {
        // (only the streams that have them: the body may be shared)
        let has = ds["indices"].as_array().is_some_and(|l| l.iter().any(goes));
        if let Some(l) = has.then(|| Arc::make_mut(ds)["indices"].as_array_mut()).flatten() {
            l.retain(|i| !goes(i));
        }
    }
    if let Some(m) = meta.get_mut(ROLLOVERS) {
        gone.iter().for_each(|i| drop(m.remove(*i)));
    }
}

/// The stream of each index that is of one, and whether the stream writes to it.
pub(crate) fn streams_of(meta: &crate::index::MetaDocs) -> std::collections::HashMap<&str, (&String, bool)> {
    let mut out = std::collections::HashMap::new();
    for (name, ds) in meta.get(SECTION).into_iter().flatten() {
        let list = ds["indices"].as_array().map_or(&[][..], |l| l);
        for (k, i) in list.iter().enumerate() {
            if let Some(i) = i.as_str() {
                out.insert(i, (name, k + 1 == list.len()));
            }
        }
    }
    out
}

/// Notes that `index` was rolled over as the write index of `target` (a stream or an alias) at `at`.
pub(crate) fn record_rollover(meta: &mut crate::index::MetaDocs, index: &str, target: &str, at: u64) {
    let of = meta.entry(ROLLOVERS.to_string()).or_default();
    let doc = of.entry(index.to_string()).or_insert_with(|| Arc::new(json!({})));
    Arc::make_mut(doc)[target] = json!(at);
}

/// When `index` was rolled over as the write index of `target`.
pub(crate) fn rolled_over_at(srv: &Server, index: &str, target: &str) -> Option<u64> {
    srv.meta_doc(ROLLOVERS, index)?.get(target)?.as_u64()
}

/// Refuses to delete the index a data stream writes to: every write to the stream would fail after it.
pub(crate) fn check_no_write_index(cat: &crate::index::Catalog, gone: &[Arc<Index>]) -> EsResult<()> {
    if gone.is_empty() {
        return Ok(());
    }
    let streams = streams_of(&cat.meta);
    for i in gone {
        if let Some((ds, true)) = streams.get(i.name.as_str()) {
            return Err(EsError::illegal(format!(
                "index [{}] is the write index for data stream [{ds}] and cannot be deleted",
                i.name
            )));
        }
    }
    Ok(())
}

/// What `DELETE /<expr>` deletes, as names of indices: a wildcard leaves data streams alone, and a write index is
/// refused. None: nothing matches the wildcard.
pub(crate) fn deletable(srv: &Server, expr: &str) -> EsResult<Option<String>> {
    crate::util::check_destructive(expr)?;
    names_to_delete(srv, expr)
}

/// [`deletable`] without the check that wildcards are allowed.
pub(crate) fn names_to_delete(srv: &Server, expr: &str) -> EsResult<Option<String>> {
    let cat = srv.cat();
    if !cat.meta.get(SECTION).is_some_and(|m| !m.is_empty()) {
        return Ok(Some(expr.to_string()));
    }
    let mut list = cat.resolve_own(expr, true)?;
    let named: Vec<&str> = expr.split(',').map(str::trim).collect();
    let streams = streams_of(&cat.meta);
    let named: std::collections::HashSet<&str> = named.into_iter().collect();
    let wild = |i: &Index| {
        let ds = streams.get(i.name.as_str());
        ds.is_some_and(|(n, _)| !named.contains(i.name.as_str()) && !named.contains(n.as_str()))
    };
    list.retain(|i| !wild(i));
    check_no_write_index(&cat, &list)?;
    let names: Vec<&str> = list.iter().map(|i| i.name.as_str()).collect();
    if names.is_empty() {
        if !crate::util::may_name_nothing(expr) {
            return Err(EsError::index_not_found(expr));
        }
        return Ok(None);
    }
    Ok(Some(names.join(",")))
}

/// The index an alias rolls over to: the number at the end of the name, plus one, in six digits.
pub fn next_name(old: &str) -> EsResult<String> {
    let bad = || EsError::illegal(format!("index name [{old}] does not match pattern '^.*-\\d+$'"));
    let (prefix, n) = old.rsplit_once('-').ok_or_else(bad)?;
    if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let n: u64 = n.parse().map_err(|_| bad())?;
    Ok(format!("{prefix}-{:06}", n.checked_add(1).ok_or_else(bad)?))
}

/// What a rollover of a data stream may not bring: its next index is made by the template.
pub(crate) fn check_rollover(body: &J) -> EsResult<()> {
    let given = |k: &str| body[k].as_object().is_some_and(|o| !o.is_empty());
    match ["aliases", "mappings", "settings"].into_iter().any(given) {
        true => Err(EsError::illegal(
            "aliases, mappings, and index settings may not be specified when rolling over a data stream",
        )),
        false => Ok(()),
    }
}

/// `POST <alias>/_rollover[/<new_index>]`: a new index takes over the alias (as its write index when the
/// alias has one; otherwise the alias moves).
pub fn rollover_alias(
    srv: &Server,
    alias: &str,
    new_name: Option<&str>,
    body: &J,
    dry_run: bool,
    conditions: &[Condition],
) -> EsResult<J> {
    crate::mapcheck::settings(&body["settings"])?;
    crate::mapcheck::check(&body["mappings"])?;
    rollover_alias_of(srv, alias, new_name, body, dry_run, conditions, None)
}

/// Rolls the alias over if it still writes to `old`; whether it did.
pub(crate) fn rollover_alias_from(srv: &Server, alias: &str, old: &str) -> EsResult<bool> {
    let r = rollover_alias_of(srv, alias, None, &J::Null, false, &[], Some(old))?;
    Ok(r["rolled_over"] == true)
}

fn rollover_alias_of(
    srv: &Server,
    alias: &str,
    new_name: Option<&str>,
    body: &J,
    dry_run: bool,
    conditions: &[Condition],
    from: Option<&str>,
) -> EsResult<J> {
    // (as one after the other: when another rollover was first, this one looks again at the index that is written to now)
    const TRIES: usize = 50;
    let catch_up = || {
        srv.node.get().map(|n| n.catch_up());
    };
    let alone = srv.node.get().is_none() && !dry_run;
    let _one = alone.then(|| srv.rollovers.wait());
    for _ in 0..TRIES {
        if from.is_some_and(|old| write_of(srv, alias).is_ok_and(|w| w.0 != old)) {
            return Ok(json!({"rolled_over": false}));
        }
        match rollover_once(srv, alias, new_name, body, dry_run, conditions) {
            Err(e) if e.typ == MOVED_ON => catch_up(),
            r => return r,
        }
    }
    Err(moved_on())
}

fn rollover_once(
    srv: &Server,
    alias: &str,
    new_name: Option<&str>,
    body: &J,
    dry_run: bool,
    conditions: &[Condition],
) -> EsResult<J> {
    let (old, explicit_write) = write_of(srv, alias)?;
    let new = match new_name {
        Some(n) => n.to_string(),
        None => next_name(&old)?,
    };
    let write = srv.cat().indices.get(&old).cloned();
    let numbers = match &write {
        Some(w) if !conditions.is_empty() => {
            let (docs, n) = srv.rollover_measure(w)?;
            Some((w.as_ref(), docs, n))
        }
        _ => None,
    };
    let (go, results) = conditions_met_with(numbers, conditions);
    let done = !dry_run && go;
    if done {
        let mut create = serde_json::Map::new();
        for k in ["settings", "mappings", "aliases"] {
            if let Some(v) = body.get(k) {
                create.insert(k.into(), v.clone());
            }
        }
        // (the index gets it with the rollover)
        if let Some(J::Object(aliases)) = create.get_mut("aliases") {
            aliases.shift_remove(alias);
        }
        let made = create_rolled(srv, alias, &old, &new, explicit_write, &J::Object(create));
        let exists = made
            .as_ref()
            .is_err_and(|e| e.typ == "resource_already_exists_exception");
        // (the other one took the next name, which was meant here, too)
        if exists && new_name.is_none() {
            srv.node.get().map(|n| n.catch_up());
            if write_of(srv, alias).is_ok_and(|w| w.0 != old) {
                return Err(moved_on());
            }
        }
        made?;
    }
    Ok(json!({
        "acknowledged": done, "shards_acknowledged": done, "old_index": old, "new_index": new,
        "rolled_over": done, "dry_run": dry_run, "lazy": false, "conditions": results
    }))
}

/// `POST <stream>/_rollover`: a new backing index becomes the write index (when the conditions, if any, are
/// met: one of the `max_*` ones and all of the `min_*` ones).
pub fn rollover(srv: &Server, name: &str, dry_run: bool, conditions: &[Condition]) -> EsResult<J> {
    rollover_with(srv, name, dry_run, conditions, &|w| srv.rollover_measure(w))
}

/// `rollover` with the numbers of the write index taken from `measure` (in cluster mode, from the nodes).
#[allow(clippy::type_complexity)]
pub fn rollover_with(
    srv: &Server,
    name: &str,
    dry_run: bool,
    conditions: &[Condition],
    measure: &dyn Fn(&Index) -> EsResult<(u64, (u64, u64, u64))>,
) -> EsResult<J> {
    rollover_stream_of(srv, name, dry_run, conditions, measure, None)
}

/// Rolls the stream over if it still writes to `old`; whether it did.
pub(crate) fn rollover_from(srv: &Server, name: &str, old: &str) -> EsResult<bool> {
    let measure = |w: &Index| srv.rollover_measure(w);
    let r = rollover_stream_of(srv, name, false, &[], &measure, Some(old))?;
    Ok(r["rolled_over"] == true)
}

#[allow(clippy::type_complexity)]
fn rollover_stream_of(
    srv: &Server,
    name: &str,
    dry_run: bool,
    conditions: &[Condition],
    measure: &dyn Fn(&Index) -> EsResult<(u64, (u64, u64, u64))>,
    from: Option<&str>,
) -> EsResult<J> {
    // (as with an alias: one after the other, and when another was first, this one looks again)
    const TRIES: usize = 50;
    let alone = srv.node.get().is_none() && !dry_run;
    let _one = alone.then(|| srv.rollovers.wait());
    for _ in 0..TRIES {
        let now = || get(srv, name).and_then(|ds| indices_of(&ds).pop());
        if from.is_some_and(|old| now().as_deref() != Some(old)) {
            return Ok(json!({"rolled_over": false}));
        }
        match rollover_stream(srv, name, dry_run, conditions, measure) {
            Err(e) if e.typ == MOVED_ON => {}
            r => return r,
        }
    }
    Err(moved_on())
}

#[allow(clippy::type_complexity)]
fn rollover_stream(
    srv: &Server,
    name: &str,
    dry_run: bool,
    conditions: &[Condition],
    measure: &dyn Fn(&Index) -> EsResult<(u64, (u64, u64, u64))>,
) -> EsResult<J> {
    let ds = get(srv, name).ok_or_else(|| EsError::index_not_found(name))?;
    let mut indices = indices_of(&ds);
    let old = indices.last().cloned().unwrap_or_default();
    let generation = ds["generation"].as_u64().unwrap_or(1) + 1;
    let new = backing_name(name, generation);
    let write = srv.cat().indices.get(&old).cloned();
    write.as_ref().map_or(Ok(()), |w| may_roll_over(w))?;
    let numbers = match &write {
        Some(w) if !conditions.is_empty() => {
            let (docs, n) = measure(w)?;
            Some((w.as_ref(), docs, n))
        }
        _ => None,
    };
    let (go, results) = conditions_met_with(numbers, conditions);
    if !dry_run && go {
        indices.push(new.clone());
        let mut next = (*ds).clone();
        next["generation"] = json!(generation);
        next["indices"] = json!(indices);
        let made = add_backing(srv, name, &new, next, write.is_some().then_some(old.as_str()));
        if made
            .as_ref()
            .is_err_and(|e| e.typ == "resource_already_exists_exception")
        {
            srv.node.get().map(|n| n.catch_up());
            if get(srv, name).is_some_and(|ds| indices_of(&ds).last() != Some(&old)) {
                return Err(moved_on());
            }
        }
        made?;
    }
    let done = !dry_run && go;
    Ok(json!({
        "acknowledged": done, "shards_acknowledged": done, "old_index": old, "new_index": new,
        "rolled_over": done, "dry_run": dry_run, "lazy": false, "conditions": results
    }))
}

/// The streams that `expr` names, with the options of the request. An alias is refused.
pub(crate) fn named(srv: &Server, expr: &str) -> EsResult<Vec<(String, Arc<J>)>> {
    found(srv, expr, true)
}

/// [`named`]; without `strict` an alias is passed over, as an index is.
pub(crate) fn found(srv: &Server, expr: &str, strict: bool) -> EsResult<Vec<(String, Arc<J>)>> {
    let o = crate::ixopts::now();
    let cat = srv.cat();
    let mut out = crate::btree::BTreeMap::new();
    for p in expr.split(',').filter(|p| !p.is_empty()) {
        let (p, out_of) = match p.strip_prefix('-') {
            Some(p) if !out.is_empty() => (p, true),
            _ => (p, false),
        };
        let p = if p == "_all" { "*" } else { p };
        if p.contains('*') && o.expands() {
            let mut any = false;
            for (n, ds) in cat.streams_like(p, &o) {
                any = true;
                match out_of {
                    true => drop(out.remove(n)),
                    false => drop(out.insert(n.clone(), ds.clone())),
                }
            }
            if !any && !out_of && !o.allow_no_indices {
                return Err(EsError::index_not_found(p));
            }
        } else if out_of {
            out.remove(p);
        } else {
            match cat.meta.get(SECTION).and_then(|d| d.get(p)) {
                Some(ds) => drop(out.insert(p.to_string(), ds.clone())),
                None if o.ignore_unavailable => {}
                None if strict && cat.aliases.contains_key(p) => {
                    return Err(EsError::illegal(format!(
                        "The provided expression [{p}] matches an alias, specify the corresponding concrete indices \
                         instead."
                    )))
                }
                // (what is there, but is no stream, is passed over)
                None if cat.indices.contains_key(p) || cat.aliases.contains_key(p) => {}
                None => return Err(EsError::index_not_found(p)),
            }
        }
    }
    Ok(out.into_iter().collect())
}

/// `GET _data_stream[/<expr>]`.
pub fn describe(srv: &Server, expr: Option<&str>, req: &crate::http::Request) -> EsResult<J> {
    let mut out = Vec::new();
    for (name, ds) in named(srv, expr.unwrap_or("*"))? {
        let list = indices_of(&ds);
        let status = srv.health_of(&list).to_ascii_uppercase();
        let (template, (settings, meta)) = srv.with_templates(|t| {
            let template = t.template_of_stream(&name, &ds);
            let of = t.settings_and_meta(&template, &crate::dschange::own_layer(&ds));
            (template, of)
        });
        let prefer_ilm = crate::dslife::prefers_ilm(settings.get("index.lifecycle.prefer_ilm"));
        let policy = settings.get("index.lifecycle.name").filter(|n| !n.is_null());
        let set = |i: &Arc<Index>, k: &str| i.settings.read().ok().and_then(|s| s.raw.get(k).cloned());
        let indices: Vec<J> = list
            .iter()
            .map(|i| {
                let i_now = srv.cat().indices.get(i).cloned();
                let uuid = i_now.as_ref().map(|x| x.uuid.clone()).unwrap_or_default();
                let policy = i_now.as_ref().and_then(|x| set(x, "index.lifecycle.name"));
                let prefer = i_now.as_ref().and_then(|x| set(x, "index.lifecycle.prefer_ilm"));
                let prefer = crate::dslife::prefers_ilm(prefer.as_ref());
                let mut o = json!({
                    "index_name": i, "index_uuid": uuid, "prefer_ilm": prefer, "index_mode": "standard",
                    "managed_by": crate::dslife::manager(&ds, policy.is_some(), prefer)
                });
                if let Some(p) = policy {
                    o["ilm_policy"] = p;
                }
                o
            })
            .collect();
        let mut o = json!({
            "name": name,
            "timestamp_field": {"name": "@timestamp"},
            "indices": indices,
            "generation": ds["generation"],
            "status": status,
            "template": template,
            "next_generation_managed_by": crate::dslife::manager(&ds, policy.is_some(), prefer_ilm),
            "prefer_ilm": prefer_ilm,
            "hidden": is_hidden(&name, &ds),
            "system": false,
            "allow_custom_routing": false,
            "replicated": false,
            "rollover_on_write": rolls_on_write(&ds),
            "index_mode": "standard",
            "settings": crate::dschange::own_settings(&ds),
            "mappings": crate::dschange::own_mappings(&ds),
            "failure_store": {"enabled": false, "rollover_on_write": true, "indices": []}
        });
        if let Some(m) = meta {
            o["_meta"] = m;
        }
        if let Some(p) = policy {
            o["ilm_policy"] = p.clone();
        }
        if let Some(l) = crate::dslife::shown(&ds, req.flag("include_defaults")) {
            o["lifecycle"] = l;
        }
        if req.flag("verbose") {
            o["maximum_timestamp"] = newest_time(srv, &name)?.into();
        }
        out.push(o);
    }
    Ok(json!({ "data_streams": out }))
}

/// The latest `@timestamp` of a stream, 0 for an empty one.
fn newest_time(srv: &Server, name: &str) -> EsResult<i64> {
    let body = json!({"size": 0, "track_total_hits": false, "aggs": {"m": {"max": {"field": "@timestamp"}}}});
    let all = vec![("expand_wildcards".to_string(), "all".to_string())];
    let r = srv.dispatch(
        "POST",
        &format!("/{}/_search", crate::util::url_encode(name)),
        all,
        &body,
    )?;
    Ok(r["aggregations"]["m"]["value"].as_f64().unwrap_or(0.0) as i64)
}

/// `GET _data_stream[/<expr>]/_stats`.
pub fn stats(srv: &Server, expr: Option<&str>, req: &crate::http::Request) -> EsResult<J> {
    let (mut out, mut all_bytes, mut backing) = (Vec::new(), 0, 0);
    let (mut total, mut good) = (0, 0);
    let human = req.flag("human");
    for (name, ds) in named(srv, expr.unwrap_or("*"))? {
        let list = indices_of(&ds);
        let path = format!("/{}/_stats/store", crate::util::url_encode(&name));
        let all = vec![("expand_wildcards".to_string(), "all".to_string())];
        let r = srv.dispatch("GET", &path, all, &J::Null)?;
        total += r["_shards"]["total"].as_u64().unwrap_or(0);
        good += r["_shards"]["successful"].as_u64().unwrap_or(0);
        let bytes = r["_all"]["total"]["store"]["size_in_bytes"].as_u64().unwrap_or(0);
        backing += list.len();
        all_bytes += bytes;
        let mut o = json!({
            "data_stream": name, "backing_indices": list.len(), "store_size_bytes": bytes,
            "maximum_timestamp": newest_time(srv, &name)?
        });
        if human {
            o["store_size"] = crate::api::format_bytes(bytes).into();
        }
        out.push(o);
    }
    let mut r = json!({
        "_shards": {"total": total, "successful": good, "failed": 0},
        "data_stream_count": out.len(), "backing_indices": backing, "total_store_size_bytes": all_bytes,
        "data_streams": out
    });
    if human {
        r["total_store_size"] = crate::api::format_bytes(all_bytes).into();
    }
    Ok(r)
}

/// Deletes the stream `name` with its only index: this very one, not another made with its name since.
pub(crate) fn delete_with(srv: &Server, name: &str, only: &crate::index::Index) -> EsResult<()> {
    crate::index::more_changes(1, || srv.delete_this_index(only))?;
    let now = all(srv).get(name).cloned();
    if now.as_ref().is_some_and(|ds| indices_of(ds).is_empty()) {
        srv.meta_replace(SECTION, name, now.as_deref(), None)?;
    }
    Ok(())
}

/// `DELETE _data_stream/<expr>`: the streams and their backing indices.
pub fn delete(srv: &Server, expr: &str) -> EsResult<J> {
    let names = named(srv, expr)?;
    // (an index by its name is none of them)
    if names.is_empty() && !expr.contains('*') && expr != "_all" {
        return Err(EsError::new(
            404,
            "resource_not_found_exception",
            format!("data streams [{expr}] not found"),
        ));
    }
    for (name, _) in names {
        // (a rollover may add an index at any moment: the stream goes once it has none)
        const TRIES: usize = 50;
        let mut gone = false;
        for _ in 0..TRIES {
            let Some(ds) = get(srv, &name) else {
                gone = true;
                break;
            };
            // (those that are still there)
            let mut list = indices_of(&ds);
            list.retain(|i| srv.cat().indices.contains_key(i));
            match list.is_empty() {
                true => gone = srv.meta_replace(SECTION, &name, Some(&ds), None)?,
                false => crate::index::more_changes(1, || srv.delete_index_shared(&list.join(",")))?,
            }
            if gone {
                break;
            }
            srv.node.get().map(|n| n.catch_up());
        }
        if !gone {
            return Err(EsError::new(
                503,
                "process_cluster_event_timeout_exception",
                format!("failed to process cluster event (remove-data-stream [{name}]): the stream gets new indices all the time"),
            ));
        }
    }
    Ok(json!({"acknowledged": true}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_index_is_added_to_the_stream_as_it_is_by_then() {
        // (made from a, b; meanwhile a was deleted and the document got a field)
        let next = json!({"generation": 3, "indices": ["a", "b", "c"]});
        let now = json!({"generation": 2, "indices": ["b"], "x": 1});
        let d = with_index(&now, &next, "c");
        assert_eq!(d, json!({"generation": 3, "indices": ["b", "c"], "x": 1}));
        // (sent twice: nothing changes)
        assert_eq!(with_index(&d, &next, "c"), d);
    }
}
