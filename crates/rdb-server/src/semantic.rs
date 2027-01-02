//! `semantic_text`: a text that is found by its meaning. It is cut into pieces ([`crate::chunking`]), the inference
//! endpoint of the field makes a vector of each ([`crate::inference`]), and a search looks for the pieces near the
//! vector of its words. A vector is a row of numbers, or words with weights (`sparse_embedding`).
//!
//! The vectors are made once, by the node that gets the document, before it is written, and are kept in its `_source`
//! under [`KEY`], as Elasticsearch does: the replicas, the journal and a merge of segments need no service. A client
//! does not see them unless it asks. In the index every piece is a hidden nested object with a hidden `dense_vector` or
//! `sparse_vector` (`FIELD.inference.chunks.embeddings`), so a `semantic` query is a `nested` query with a `knn` or a
//! `sparse_vector` query in it.
use crate::api::{guarded_reading, Server};
use crate::chunking::{Chunking, Utf16};
use crate::error::{EsError, EsResult};
use crate::index::{Index, NestedDoc, ParsedDoc, PendingDoc, Val};
use crate::inference::{self, Endpoint, Meaning};
use crate::mapping::{FType, FieldDef, Mapping};
use crate::query::{value_text, ShardCtx, Q};
use base64::Engine;
use rdb_common::sync::Arc;
use serde_json::{json, Map, Value as J};
use std::borrow::Cow;
use std::collections::HashMap;

pub(crate) const TYPE: &str = "semantic_text";
/// Where the vectors of a document are in its `_source`.
pub(crate) const KEY: &str = "_inference_fields";
const DEFAULT_ENDPOINT: &str = ".elser-2-elasticsearch";
const MODEL: &str = "model_settings";

pub(crate) fn is_semantic(f: &FieldDef) -> bool {
    f.declared.as_deref() == Some(TYPE)
}

/// The nested objects of the pieces of the field `path`, and the field with their vectors.
fn chunks_of(path: &str) -> String {
    format!("{path}.inference.chunks")
}

fn vectors_of(path: &str) -> String {
    format!("{path}.inference.chunks.embeddings")
}

/// Whether the nested objects at `path` are such pieces.
pub(crate) fn is_chunks(m: &Mapping, path: &str) -> bool {
    path.strip_suffix(".inference.chunks")
        .and_then(|f| m.fields.get(f))
        .is_some_and(is_semantic)
}

fn option<'f>(f: &'f FieldDef, k: &str) -> Option<&'f str> {
    f.extra.get(k).and_then(J::as_str)
}

fn endpoint_of(f: &FieldDef) -> &str {
    option(f, "inference_id").unwrap_or(DEFAULT_ENDPOINT)
}

fn search_endpoint_of(f: &FieldDef) -> &str {
    option(f, "search_inference_id").unwrap_or_else(|| endpoint_of(f))
}

/// The semantic fields of a mapping, those that are multi-fields, too.
fn fields_of(m: &Mapping) -> impl Iterator<Item = &FieldDef> {
    m.semantic.iter().filter_map(|p| m.fields.get(p))
}

/// Whether a field of the mapping needs the endpoint `id`.
pub(crate) fn uses(m: &Mapping, id: &str) -> bool {
    fields_of(m).any(|f| endpoint_of(f) == id || search_endpoint_of(f) == id)
}

// ------------------------------------------------------------------ mapping

fn failed(why: impl std::fmt::Display) -> EsError {
    crate::mapcheck::failed(EsError::illegal(why.to_string()))
}

/// The options of a definition, into those the field keeps.
pub(crate) fn mapping_options(
    path: &str,
    o: &Map<String, J>,
    extra: &mut crate::btree::BTreeMap<String, J>,
) -> EsResult<()> {
    // (a definition stands for the whole field, but for its endpoint)
    for k in ["search_inference_id", "chunking_settings", "index_options", MODEL] {
        extra.remove(k);
    }
    let name = path.rsplit('.').next().unwrap_or(path);
    for k in ["inference_id", "search_inference_id"] {
        match o.get(k) {
            None | Some(J::Null) => {}
            Some(v) => {
                let id = value_text(v);
                if id.is_empty() {
                    return Err(failed(format!(
                        "[{k}] on mapper [{name}] of type [{TYPE}] must not be empty"
                    )));
                }
                extra.insert(k.into(), J::String(id));
            }
        }
    }
    extra
        .entry("inference_id".into())
        .or_insert_with(|| J::from(DEFAULT_ENDPOINT));
    if let Some(c) = o.get("chunking_settings").filter(|c| !c.is_null()) {
        let c = Chunking::parse(c).map_err(|e| match e.typ.as_str() {
            "validation_exception" => {
                let why = format!("org.elasticsearch.common.ValidationException: {}", e.reason);
                crate::mapcheck::failed(EsError::new(400, "exception", why))
            }
            _ => crate::mapcheck::failed(e),
        })?;
        extra.insert("chunking_settings".into(), c.json());
    }
    if let Some(all) = o.get("index_options").filter(|v| !v.is_null()) {
        let kinds: Vec<&str> = all.as_object().into_iter().flatten().map(|(k, _)| k.as_str()).collect();
        match kinds[..] {
            ["dense_vector"] => {
                let options = &all["dense_vector"];
                const KNOWN: [&str; 9] = [
                    "hnsw",
                    "int8_hnsw",
                    "int4_hnsw",
                    "bbq_hnsw",
                    "flat",
                    "int8_flat",
                    "int4_flat",
                    "bbq_flat",
                    "bbq_disk",
                ];
                if let Some(t) = options["type"].as_str().filter(|t| !KNOWN.contains(t)) {
                    return Err(failed(format!("Unsupported index options type {t}")));
                }
                let options = crate::vectors::checked_options(path, options)?;
                extra.insert("index_options".into(), json!({ "dense_vector": options }));
            }
            ["sparse_vector"] => {
                let mut kept = crate::btree::BTreeMap::new();
                let options = Map::from_iter([("index_options".to_string(), all["sparse_vector"].clone())]);
                crate::sparse::mapping_options(path, &options, &mut kept)?;
                let options = kept.remove("index_options").unwrap_or_else(|| json!({}));
                extra.insert("index_options".into(), json!({ "sparse_vector": options }));
            }
            _ => {
                let kinds = kinds.join(", ");
                return Err(failed(format!("Too many index options provided, found [[{kinds}]]")));
            }
        }
    }
    Ok(())
}

/// What the model of a field makes (`model_settings`).
#[derive(Clone, Copy, PartialEq)]
enum Model<'s> {
    /// vectors of this size, which are near each other by this measure
    Dense(u32, &'s str),
    /// words with weights
    Sparse,
}

impl Model<'_> {
    fn task(&self) -> &'static str {
        match self {
            Model::Dense(..) => inference::DENSE,
            Model::Sparse => inference::SPARSE,
        }
    }
}

fn model(v: &J) -> Option<Model<'_>> {
    let absent = |k: &str| v.get(k).is_none_or(J::is_null);
    if v["task_type"] == inference::SPARSE {
        let bare = absent("dimensions") && absent("similarity") && absent("element_type");
        return bare.then_some(Model::Sparse);
    }
    let dims = v["dimensions"].as_u64().filter(|d| (1..=4096).contains(d))? as u32;
    let similarity = v["similarity"].as_str()?;
    let known = ["cosine", "dot_product", "l2_norm"].contains(&similarity);
    let float = matches!(v.get("element_type").and_then(J::as_str), None | Some("float"));
    (v["task_type"] == inference::DENSE && known && float).then_some(Model::Dense(dims, similarity))
}

/// Why no model can be as these settings say.
fn no_model(v: &J) -> EsError {
    let task = v["task_type"].as_str().unwrap_or("");
    if inference::is_task(task) && ![inference::DENSE, inference::SPARSE].contains(&task) {
        return wrong_task(task);
    }
    let cause = ["dimensions", "similarity", "element_type"]
        .into_iter()
        .find(|k| task == inference::SPARSE && v.get(k).is_some_and(|v| !v.is_null()))
        .map(|k| EsError::illegal(format!("[{k}] is not allowed for task_type [SPARSE_EMBEDDING]")));
    let why = "org.elasticsearch.xcontent.XContentParseException: Failed to build [model_settings] after last required field arrived";
    crate::mapcheck::failed(match cause {
        Some(c) => EsError::because(400, "exception", why.into(), c),
        None => EsError::new(400, "exception", why),
    })
}

fn wrong_task(task: &str) -> EsError {
    failed(format!(
        "Wrong [task_type], expected text_embedding, embedding, or sparse_embedding, got {}",
        task.to_ascii_uppercase()
    ))
}

/// Refuses options of an index that vectors of the model do not have.
fn check_options(options: Option<&J>, model: Model) -> EsResult<()> {
    let wrong = |need: &str| {
        Err(failed(format!(
            "Invalid task type for index options, required {need} but was [{}]",
            model.task()
        )))
    };
    match (options, model) {
        (Some(o), Model::Sparse) if o.get("dense_vector").is_some() => wrong("[text_embedding] or [embedding]"),
        (Some(o), Model::Dense(..)) if o.get("sparse_vector").is_some() => wrong("[sparse_embedding]"),
        _ => Ok(()),
    }
}

/// The definition of the field of the vectors; without a model it is not known yet of what kind and size they are.
fn vector_def(options: Option<&J>, model_settings: Option<&J>) -> Option<J> {
    let model = match model_settings {
        Some(m) => Some(model(m)?),
        None => None,
    };
    let (mut def, kind) = match model {
        Some(Model::Sparse) => (json!({"type": crate::sparse::TYPE}), "sparse_vector"),
        _ => (json!({"type": "dense_vector"}), "dense_vector"),
    };
    if let Some(o) = options.and_then(|o| o.get(kind)) {
        def["index_options"] = o.clone();
    }
    if let Some(Model::Dense(dims, similarity)) = model {
        def["dims"] = json!(dims);
        def["similarity"] = json!(similarity);
    }
    Some(def)
}

/// Makes the hidden parts of the semantic field `path`, or brings them to its new definition.
pub(crate) fn hidden_parts(m: &mut Mapping, path: &str, o: &Map<String, J>) -> EsResult<()> {
    if m.is_nested_at(path) {
        return Err(failed(format!("{TYPE} field [{path}] cannot be nested")));
    }
    let given = o.get(MODEL).filter(|v| !v.is_null());
    if let Some(v) = given.filter(|v| model(v).is_none()) {
        return Err(no_model(v));
    }
    let (chunks, vectors) = (chunks_of(path), vectors_of(path));
    let known = m.fields.get(&vectors).and_then(|f| f.extra.get(MODEL)).cloned();
    if let (Some(old), Some(new)) = (&known, given) {
        if model(old) != model(new) {
            return Err(EsError::illegal(format!(
                "Mapper for [{path}] conflicts with existing mapper:\n\tCannot update parameter [{MODEL}] from [{}] to [{}]",
                printed(old),
                printed(new)
            )));
        }
    }
    let settings = known.as_ref().or(given);
    let options = m.fields.get(path).and_then(|f| f.extra.get("index_options")).cloned();
    if let Some(model) = settings.and_then(model) {
        check_options(options.as_ref(), model)?;
    }
    let def = vector_def(options.as_ref(), settings).unwrap_or_default();
    let ty = Mapping::parse_type(&vectors, &def)?;
    m.nested.entry(chunks).or_default();
    if let Some(ty) = ty.filter(|_| !m.fields.contains_key(&vectors)) {
        m.hidden_field(&vectors, ty)?;
    }
    if let Some(f) = m.fields.get_mut(&vectors) {
        if known.is_none() {
            set_model(f, &def, settings)?;
        } else if !crate::sparse::is_sparse(f) {
            // (the graphs of the vectors there are were made by them)
            let given = options.as_ref().and_then(|o| o.get("dense_vector"));
            if given.is_some() && !crate::memgov::is_acknowledged() {
                let none = FType::Keyword { ignore_above: None };
                let mut want = FieldDef::computed(vectors.clone(), none, 0);
                crate::vectors::mapping_options(&vectors, def.as_object().unwrap_or(&Map::new()), &mut want)?;
                let of = |f: &FieldDef| f.extra.get("index_options").cloned().unwrap_or(J::Null);
                if of(&want) != of(f) {
                    return Err(EsError::illegal(format!(
                        "Mapper for [{path}] conflicts with existing mapper:\n\tCannot update parameter [index_options] from [{}] to [{}]",
                        of(f),
                        of(&want)
                    )));
                }
            }
        } else {
            // (what is left out of a query may change; how dense vectors are kept may not)
            match def.get("index_options") {
                Some(o) => drop(f.extra.insert("index_options".into(), o.clone())),
                None => drop(f.extra.remove("index_options")),
            }
        }
    }
    if let Some(f) = m.fields.get_mut(path) {
        // (the text itself is not indexed)
        f.given = crate::mapping::Given::Nothing;
    }
    m.flattened.insert(path.to_string());
    m.semantic.insert(path.to_string());
    Ok(())
}

/// What is kept of the settings of a model: a document may bring them, with whatever else is in them.
fn known_of(settings: &J) -> J {
    let one = |k: &str| {
        let v = settings.get(k)?;
        let fits = match v {
            J::String(s) => s.len() <= 256,
            v => !v.is_object() && !v.is_array(),
        };
        fits.then(|| (k.to_string(), v.clone()))
    };
    let known = ["service", "task_type", "dimensions", "similarity", "element_type"];
    J::Object(known.into_iter().filter_map(one).collect())
}

fn set_model(f: &mut FieldDef, def: &J, settings: Option<&J>) -> EsResult<()> {
    let (path, o) = (f.path.clone(), def.as_object().cloned().unwrap_or_default());
    f.extra.clear();
    if o.get("type").is_some_and(|t| t == crate::sparse::TYPE) {
        // (until now it was a dense vector of no known size; both have one column)
        f.ty = FType::Keyword { ignore_above: None };
        f.declared = Some(crate::sparse::TYPE.into());
        crate::sparse::mapping_options(&path, &o, &mut f.extra)?;
    } else {
        crate::vectors::mapping_options(&path, &o, f)?;
    }
    f.extra.extend(settings.map(|s| (MODEL.to_string(), known_of(s))));
    Ok(())
}

/// The definition of a field as `_mapping` prints it, with what it has learned of its model.
pub(crate) fn shown(m: &Mapping, f: &FieldDef, def: &mut Map<String, J>) {
    if !is_semantic(f) {
        return;
    }
    if let Some(s) = m.fields.get(&vectors_of(&f.path)).and_then(|v| v.extra.get(MODEL)) {
        def.insert(MODEL.into(), s.clone());
    }
}

/// `[service=openai, ...]`, as Java prints it.
fn printed(settings: &J) -> String {
    let one = |k: &str| {
        let v = settings.get(k).filter(|v| !v.is_null());
        format!("{k}={}", v.map_or("null".into(), value_text))
    };
    let all = ["service", "task_type", "dimensions", "similarity", "element_type"];
    let of = match model(settings) {
        Some(Model::Sparse) => &all[..2],
        _ => &all[..],
    };
    of.iter().map(|k| one(k)).collect::<Vec<_>>().join(", ")
}

/// The indices whose fields have another model than that of an endpoint which is to have the name they have.
pub(crate) fn with_others(srv: &Server, e: &Endpoint) -> Vec<String> {
    let made = e.model_settings();
    let other = |m: &Mapping| {
        fields_of(m).filter(|f| endpoint_of(f) == e.id).any(|f| {
            let has = m.fields.get(&vectors_of(&f.path)).and_then(|v| v.extra.get(MODEL));
            model(&made).is_none() || has.is_some_and(|h| model(h) != model(&made))
        })
    };
    let cat = srv.cat().clone();
    let named = |i: &&Arc<Index>| other(&i.mapping());
    cat.indices.values().filter(named).map(|i| i.name.clone()).collect()
}

/// Refuses a mapping whose semantic fields name endpoints that make no vectors, or others than they are to have.
pub(crate) fn check_endpoints(srv: &Server, props: &J) -> EsResult<()> {
    for v in props.as_object().into_iter().flatten().map(|(_, v)| v) {
        for below in ["properties", "fields"] {
            check_endpoints(srv, &v[below])?;
        }
        if v["type"] != TYPE {
            continue;
        }
        let given = v.get(MODEL).filter(|v| !v.is_null());
        if given.is_some_and(|g| g["task_type"] == inference::SPARSE) {
            srv.masters_know(
                inference::SERVICES,
                "a semantic field with a model for [sparse_embedding]",
            )?;
        }
        let id = v.get("inference_id").filter(|v| !v.is_null()).map(value_text);
        let Some(e) = Endpoint::find(srv, id.as_deref().unwrap_or(DEFAULT_ENDPOINT)) else {
            continue;
        };
        let made = e.model_settings();
        let model = model(&made).ok_or_else(|| wrong_task(e.task()))?;
        if given.is_none() {
            check_options(v.get("index_options").filter(|v| !v.is_null()), model)?;
        }
    }
    Ok(())
}

/// Refuses a mapping that gives a field with vectors an endpoint whose vectors are others.
pub(crate) fn check_change(srv: &Server, index: &Index, body: &J) -> EsResult<()> {
    fn walk(srv: &Server, m: &Mapping, within: &str, props: &J) -> EsResult<()> {
        for (name, v) in props.as_object().into_iter().flatten() {
            let path = format!("{within}{name}");
            for below in ["properties", "fields"] {
                walk(srv, m, &format!("{path}."), &v[below])?;
            }
            let new = v.get("inference_id").filter(|v| !v.is_null()).map(value_text);
            let (Some(f), Some(new)) = (m.fields.get(&path).filter(|f| is_semantic(f)), new.as_deref()) else {
                continue;
            };
            let old = endpoint_of(f);
            let has = m.fields.get(&vectors_of(&path)).and_then(|v| v.extra.get(MODEL));
            let Some(has) = has.filter(|_| old != new) else {
                continue;
            };
            let made = Endpoint::find(srv, new).map(|e| e.model_settings());
            let same = made
                .as_ref()
                .is_some_and(|m| model(m) == model(has) && m["service"] == has["service"]);
            if !same {
                let made = made.as_ref().map_or("null".into(), printed);
                return Err(EsError::illegal(format!(
                    "Cannot update [{TYPE}] field [{path}] because inference endpoint [{old}] with model settings [{}] is not compatible with new inference endpoint [{new}] with model settings [{made}].",
                    printed(has)
                )));
            }
        }
        Ok(())
    }
    check_endpoints(srv, &body["properties"])?;
    let m = index.mapping();
    match m.semantic.is_empty() {
        true => Ok(()),
        false => walk(srv, &m, "", &body["properties"]),
    }
}

// ------------------------------------------------------------------ the texts of a document

/// Visits the values `_source` has at `path`, whichever way it is spelled; whether it says anything about them: a value
/// of another kind in the place of an object above them says that there are none.
fn visit<'a>(v: &'a J, path: &str, out: &mut Vec<&'a J>) -> bool {
    match v {
        J::Object(o) => {
            let mut said = false;
            if let Some(x) = o.get(path) {
                out.push(x);
                said = true;
            }
            for i in crate::util::dots(path, o) {
                if let Some(x) = o.get(&path[..i]) {
                    said |= visit(x, &path[i + 1..], out);
                }
            }
            said
        }
        J::Array(a) => {
            a.iter().for_each(|x| {
                visit(x, path, out);
            });
            true
        }
        _ => true,
    }
}

fn wrong_kind(path: &str, v: &J) -> EsError {
    let what = match v {
        J::Object(_) => "HashMap",
        J::Array(_) => "ArrayList",
        _ => "Object",
    };
    EsError::new(
        400,
        "status_exception",
        format!("Invalid format for field [{path}], expected [String|Number|Boolean] got [{what}]"),
    )
}

/// The texts at `path`: a list of them, numbers and booleans as they are printed.
fn texts<'a>(src: &'a J, path: &str) -> EsResult<Vec<Cow<'a, str>>> {
    let mut values = Vec::new();
    visit(src, path, &mut values);
    let mut out = Vec::new();
    let mut one = |v: &'a J| match v {
        J::String(s) => {
            out.push(Cow::Borrowed(s.as_str()));
            Ok(())
        }
        J::Number(_) | J::Bool(_) => {
            out.push(Cow::Owned(value_text(v)));
            Ok(())
        }
        v => Err(wrong_kind(path, v)),
    };
    for v in values {
        match v {
            J::Null => {}
            J::Array(a) => a.iter().try_for_each(&mut one)?,
            v => one(v)?,
        }
    }
    Ok(out)
}

/// Where the texts of a field come from: the field itself, and those copied to it.
fn sources(f: &FieldDef) -> impl Iterator<Item = &str> {
    let own = std::iter::once(f.source_path.as_str());
    own.chain(f.copy_from.iter().map(String::as_str).filter(|s| *s != f.source_path))
}

// ------------------------------------------------------------------ making the vectors

/// A document whose vectors are to be made.
pub(crate) struct Text<'a> {
    pub mapping: Arc<Mapping>,
    pub source: &'a mut J,
    /// the document before the change: the vectors of what has not changed are taken from it
    pub old: Option<&'a J>,
    /// it is what an update puts over a document: only what it names is made
    pub part: bool,
    /// the pieces the index takes of a document
    pub most: u64,
    pub failed: Option<EsError>,
}

/// A piece of a text on its way to the service.
struct Piece {
    /// document, field, source
    of: (usize, String, String),
    start: usize,
    end: usize,
    text: String,
}

/// Puts the vectors of their texts into documents.
pub(crate) fn fill(srv: &Server, docs: &mut [Text]) {
    // (a vector takes some 5 KB as it is kept)
    const PIECES: usize = 1024;
    let mut wanted: HashMap<String, Vec<Piece>> = HashMap::new();
    let mut count = 0;
    let mut first = 0;
    for i in 0..docs.len() {
        match guarded_reading(|| wants(srv, i, &mut docs[i])) {
            Ok(new) => {
                count += new.len();
                for (endpoint, p) in new {
                    wanted.entry(endpoint).or_default().push(p);
                }
            }
            Err(e) => docs[i].failed = Some(e),
        }
        if count >= PIECES || i + 1 == docs.len() {
            for (endpoint, pieces) in std::mem::take(&mut wanted) {
                make(srv, &endpoint, pieces, docs);
            }
            docs[first..=i].iter_mut().for_each(tidy);
            (count, first) = (0, i + 1);
        }
    }
}

/// The entry of a field under [`KEY`].
fn entry<'a>(src: &'a J, field: &str) -> Option<&'a J> {
    src.get(KEY)?.get(field)?.get("inference")
}

/// The pieces of a document that need a vector; those that have one are put in their place.
fn wants(srv: &Server, i: usize, d: &mut Text) -> EsResult<Vec<(String, Piece)>> {
    let mut out = Vec::new();
    let given = d.source.as_object_mut().and_then(|o| o.shift_remove(KEY));
    if given.as_ref().is_some_and(|g| !g.is_object()) {
        return Err(malformed("it must be an object"));
    }
    let given = json!({ KEY: given.unwrap_or_else(|| json!({})) });
    let known = |k: &String| d.mapping.semantic.contains(k);
    if let Some(k) = given[KEY].as_object().and_then(|g| g.keys().find(|k| !known(k))) {
        return Err(malformed(&format!("Field [{k}] is not a {TYPE} field")));
    }
    let mut all = Map::new();
    let mapping = d.mapping.clone();
    for f in fields_of(&mapping) {
        let id = endpoint_of(f);
        let mut chunks = Map::new();
        let mut has: Option<J> = None;
        let mut asked: Option<(Endpoint, Chunking)> = None;
        // (vectors of another endpoint say nothing here)
        let of_this = |e: &&J| e["inference_id"] == id;
        let theirs = entry(&given, &f.path);
        let before = d.old.and_then(|old| entry(old, &f.path)).filter(of_this);
        for p in sources(f) {
            let now = texts(d.source, p)?;
            if d.part && !visit(d.source, p, &mut Vec::new()) {
                continue;
            }
            let same = d.old.is_some_and(|old| texts(old, p).is_ok_and(|was| was == now));
            let kept = match (theirs.and_then(|e| e["chunks"].get(p)), before) {
                (Some(c), _) if !same || d.old.is_none() => Some((theirs, c)),
                (_, Some(b)) if same => b["chunks"].get(p).map(|c| (before, c)),
                _ => None,
            };
            if let Some((from, c)) = kept {
                has = from.and_then(|e| e.get(MODEL)).cloned().or(has);
                chunks.insert(p.to_string(), c.clone());
                continue;
            }
            if now.iter().all(|t| t.trim().is_empty()) {
                if d.part {
                    chunks.insert(p.to_string(), json!([]));
                }
                continue;
            }
            if asked.is_none() {
                let missing = || missing(id, &f.path);
                let e = Endpoint::find(srv, id).ok_or_else(missing)?;
                let cut = match f.extra.get("chunking_settings") {
                    Some(c) => Chunking::kept(c)?,
                    None => e.chunking()?,
                };
                check_model(&mapping, f, &e)?;
                has = Some(e.model_settings());
                asked = Some((e, cut));
            }
            let Some((_, cut)) = &asked else { continue };
            // (the offsets of a list run on over its texts, as if there was a sign between them)
            let mut at = 0;
            for t in &now {
                crate::memgov::check_room(4 * t.len(), "<inference>")?;
                crate::search::check_time("the texts were still to be cut")?;
                let (mut from, mut to) = (Utf16::new(t), Utf16::new(t));
                if !t.trim().is_empty() {
                    for (a, b) in cut.cut(t)? {
                        out.push((
                            id.to_string(),
                            Piece {
                                of: (i, f.path.clone(), p.to_string()),
                                start: at + from.at(a),
                                end: at + to.at(b),
                                text: t[a..b].to_string(),
                            },
                        ));
                    }
                }
                at += to.at(t.len()) + 1;
            }
            chunks.insert(p.to_string(), json!([]));
        }
        if !chunks.is_empty() {
            let mut e = json!({"inference_id": id});
            if let Some(m) = has {
                e[MODEL] = m;
            }
            e["chunks"] = J::Object(chunks);
            all.insert(f.path.clone(), json!({ "inference": e }));
        }
    }
    // (the index would refuse the document when all its vectors are made)
    if out.len() as u64 > d.most {
        return Err(too_many(d.most));
    }
    if let Some(o) = d.source.as_object_mut().filter(|_| !all.is_empty()) {
        o.insert(KEY.into(), J::Object(all));
    }
    Ok(out)
}

fn too_many(limit: u64) -> EsError {
    EsError::document_parsing(format!(
        "[1:1] The number of nested documents has exceeded the allowed limit of [{limit}]. This limit can be set by changing the [index.mapping.nested_objects.limit] index level setting."
    ))
}

fn malformed(why: &str) -> EsError {
    EsError::document_parsing(format!("failed to parse field [{KEY}] of type [{KEY}]: {why}"))
}

fn missing(id: &str, field: &str) -> EsError {
    EsError::new(
        404,
        "resource_not_found_exception",
        format!("Inference id [{id}] not found for field [{field}]"),
    )
}

fn bad_kind(task: &str) -> EsError {
    let why = format!("Invalid task type received when determining input type: [{task}]");
    EsError::new(400, "status_exception", why)
}

/// The endpoint may have been made anew, with another model.
fn check_model(m: &Mapping, f: &FieldDef, e: &Endpoint) -> EsResult<()> {
    if model(&e.model_settings()).is_none() {
        return Err(bad_kind(e.task()));
    }
    let Some(has) = m.fields.get(&vectors_of(&f.path)).and_then(|v| v.extra.get(MODEL)) else {
        return Ok(());
    };
    let now = e.model_settings();
    match model(has) == model(&now) {
        true => Ok(()),
        false => Err(EsError::new(
            400,
            "status_exception",
            format!(
                "The configured inference endpoint [{}] of the field [{}] has the model settings [{}], which do not fit those of its vectors [{}]",
                e.id,
                f.path,
                printed(&now),
                printed(has)
            ),
        )),
    }
}

/// Has the service make the vectors, and puts them into the documents.
fn make(srv: &Server, endpoint: &str, pieces: Vec<Piece>, docs: &mut [Text]) {
    let e = match Endpoint::get(srv, endpoint) {
        Ok(e) => e,
        Err(e) => return not_made(endpoint, &e, &pieces, docs),
    };
    let of = |pieces: &[Piece]| {
        let texts: Vec<&str> = pieces.iter().map(|p| p.text.as_str()).collect();
        inference::embed(&e, &texts, None, None)
    };
    match of(&pieces) {
        Ok(made) => put(pieces, made, docs),
        // (what the service says of a text is for its document: the others are asked for without it)
        Err(why) if why.status == 400 && pieces.iter().any(|p| p.of.0 != pieces[0].of.0) => {
            let mut rest = pieces;
            while let Some(doc) = rest.first().map(|p| p.of.0) {
                crate::util::in_time();
                let n = rest.iter().take_while(|p| p.of.0 == doc).count();
                let after = rest.split_off(n);
                match of(&rest) {
                    Ok(made) => put(rest, made, docs),
                    Err(why) if why.status == 400 => not_made(endpoint, &why, &rest, docs),
                    Err(why) => {
                        not_made(endpoint, &why, &rest, docs);
                        return not_made(endpoint, &why, &after, docs);
                    }
                }
                rest = after;
            }
        }
        Err(why) => not_made(endpoint, &why, &pieces, docs),
    }
}

/// Tells the documents of the pieces why they have no vectors.
fn not_made(endpoint: &str, e: &EsError, pieces: &[Piece], docs: &mut [Text]) {
    for p in pieces {
        let why = format!("Exception when running inference id [{endpoint}] on field [{}]", p.of.1);
        let failed = || match crate::api::short_of_memory(e) {
            true => e.clone(),
            false => EsError::because(e.status, "inference_exception", why, e.clone()),
        };
        docs[p.of.0].failed.get_or_insert_with(failed);
    }
}

/// Puts the vectors of the pieces into their documents.
fn put(pieces: Vec<Piece>, made: Vec<Meaning>, docs: &mut [Text]) {
    for (p, v) in pieces.into_iter().zip(made) {
        let (i, field, source) = p.of;
        let list = docs[i]
            .source
            .pointer_mut("")
            .and_then(|s| {
                s.get_mut(KEY)?
                    .get_mut(&field)?
                    .get_mut("inference")?
                    .get_mut("chunks")?
                    .get_mut(&source)
            })
            .and_then(J::as_array_mut);
        if let Some(l) = list {
            l.push(json!({"start_offset": p.start, "end_offset": p.end, "embeddings": packed(v)}));
        }
    }
}

/// A vector as `_source` keeps it, and as the field of the vectors reads it.
fn packed(v: Meaning) -> J {
    match v {
        Meaning::Dense(v) => {
            let bytes: Vec<u8> = v.iter().flat_map(|x| x.to_be_bytes()).collect();
            J::String(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
        Meaning::Sparse(words) => J::Object(words),
    }
}

/// Leaves out what says nothing in a whole document.
fn tidy(d: &mut Text) {
    if d.part || d.failed.is_some() {
        return;
    }
    let Some(o) = d.source.as_object_mut() else { return };
    let Some(all) = o.get_mut(KEY).and_then(J::as_object_mut) else {
        return;
    };
    all.retain(|_, e| {
        let chunks = e["inference"]["chunks"].as_object_mut();
        chunks.is_some_and(|c| {
            c.retain(|_, l| l.as_array().is_none_or(|l| !l.is_empty()));
            !c.is_empty()
        })
    });
    if all.is_empty() {
        o.shift_remove(KEY);
    }
}

/// The document an update makes of `old`, with its vectors. `given`: those the update brought.
pub(crate) fn update(srv: &Server, index: &Index, new: &mut J, old: Option<&J>, given: Option<J>) -> EsResult<()> {
    let mapping = index.mapping();
    if mapping.semantic.is_empty() {
        return Ok(());
    }
    if let (Some(o), true) = (new.as_object_mut(), old.is_some() || given.is_some()) {
        o.shift_remove(KEY);
        o.extend(given.map(|g| (KEY.to_string(), g)));
    }
    let mut d = [Text {
        mapping,
        source: new,
        old,
        part: false,
        most: crate::nested::objects_limit(&index.settings),
        failed: None,
    }];
    fill(srv, &mut d);
    let [d] = d;
    d.failed.map_or(Ok(()), Err)
}

/// The indices of the operations of a bulk, for those that write into one with semantic fields.
#[derive(Default)]
pub(crate) struct Targets(HashMap<String, Option<Arc<Index>>>);

impl Targets {
    /// `make` gives the index, which it creates if need be: a template may give it such fields.
    pub(crate) fn of(&mut self, name: &str, make: impl FnOnce() -> EsResult<Arc<Index>>) -> Option<Arc<Index>> {
        if let Some(i) = self.0.get(name) {
            return i.clone();
        }
        // (why there is none is told where it is written into)
        let index = make().ok().filter(|i| !i.mapping().semantic.is_empty());
        self.0.insert(name.to_string(), index.clone());
        index
    }
}

/// An operation of a client on a document of an index with semantic fields.
pub(crate) struct Op<'a> {
    pub index: Arc<Index>,
    pub action: &'a str,
    pub text: &'a [u8],
}

/// The texts of the operations with the vectors in them; `None`: it stays as it is. `one`: it is a request of its own,
/// not one of a bulk. `held`: asked for the memory of a longer text.
pub(crate) fn prepare(
    srv: &Server,
    ops: &[Op],
    one: bool,
    held: &mut dyn FnMut(usize, usize) -> EsResult<()>,
) -> Vec<EsResult<Option<Vec<u8>>>> {
    // (the vectors take more than the texts)
    const DOCS: usize = 256;
    let mut out = Vec::with_capacity(ops.len());
    for part in ops.chunks(DOCS) {
        let bodies: Vec<EsResult<Option<J>>> = part.iter().map(|op| guarded_reading(|| read(op, one))).collect();
        let mut errors: Vec<Option<EsError>> = Vec::new();
        let mut bodies: Vec<Option<J>> = bodies
            .into_iter()
            .map(|b| {
                errors.push(b.as_ref().err().cloned());
                b.ok().flatten()
            })
            .collect();
        let mut docs = Vec::new();
        let mut of = Vec::new();
        for (i, body) in bodies.iter_mut().enumerate() {
            let Some(body) = body else { continue };
            let mapping = part[i].index.mapping();
            let most = crate::nested::objects_limit(&part[i].index.settings);
            let mut add = |source, part| {
                of.push(i);
                docs.push(Text {
                    mapping: mapping.clone(),
                    source,
                    old: None,
                    part,
                    most,
                    failed: None,
                });
            };
            if part[i].action != "update" {
                add(body, false);
                continue;
            }
            for (k, v) in body.as_object_mut().into_iter().flatten() {
                match k.as_str() {
                    "doc" if v.is_object() => add(v, true),
                    "upsert" if v.is_object() => add(v, false),
                    _ => {}
                }
            }
        }
        fill(srv, &mut docs);
        for (i, d) in of.into_iter().zip(docs) {
            if errors[i].is_none() {
                errors[i] = d.failed;
            }
        }
        for ((op, body), e) in part.iter().zip(bodies).zip(errors) {
            out.push(match (e, body) {
                (Some(e), _) => Err(e),
                (None, None) => Ok(None),
                (None, Some(b)) => guarded_reading(|| {
                    let text = crate::util_fmt::to_vec(&b);
                    held(op.text.len(), text.len())?;
                    Ok(Some(text))
                }),
            });
        }
    }
    out
}

/// [`prepare`] for a request about one document.
pub(crate) fn prepare_one(srv: &Server, index: &Arc<Index>, action: &str, text: &[u8]) -> EsResult<Option<Vec<u8>>> {
    if index.mapping().semantic.is_empty() {
        return Ok(None);
    }
    let op = Op {
        index: index.clone(),
        action,
        text,
    };
    let mut made = prepare(srv, &[op], true, &mut |_, _| Ok(()));
    made.pop().unwrap_or(Ok(None))
}

/// The body of an operation, if it may have texts; one that cannot be read is told so where it is parsed.
fn read(op: &Op, one: bool) -> EsResult<Option<J>> {
    let m = op.index.mapping();
    if m.semantic.is_empty() || op.action == "delete" {
        return Ok(None);
    }
    let Ok(body) = crate::jsonin::from_slice::<J>(op.text) else {
        return Ok(None);
    };
    if op.action == "update" && !one && body.get("script").is_some() {
        return Err(EsError::new(
            400,
            "status_exception",
            "Cannot apply update with a script on indices that contain [semantic_text] field(s)",
        ));
    }
    Ok(body.is_object().then_some(body))
}

// ------------------------------------------------------------------ the index

/// The value of a semantic field itself: only its kind matters, its pieces are under [`KEY`].
pub(crate) fn check_value(path: &str, v: &J) -> EsResult<()> {
    let scalar = |v: &J| v.is_string() || v.is_number() || v.is_boolean();
    match v {
        J::Null => Ok(()),
        J::Array(a) => a
            .iter()
            .find(|x| !scalar(x))
            .map_or(Ok(()), |x| Err(wrong_kind(path, x))),
        v if scalar(v) => Ok(()),
        v => Err(wrong_kind(path, v)),
    }
}

/// Indexes the pieces of a document.
///
/// `count`: the nested objects the document has already, with which the pieces share a limit.
pub(crate) fn index(ix: &Index, root: &Map<String, J>, out: &mut ParsedDoc, mut count: u64) -> EsResult<()> {
    let mapping = ix.mapping();
    let all = root.get(KEY);
    if let Some(v) = all.filter(|v| !v.is_object()) {
        return Err(malformed(&format!("found [{}]", crate::vectors::token_name(v))));
    }
    let limit = crate::nested::objects_limit(&ix.settings);
    // (one copy for all fields, and only if one needs it)
    let doc = std::cell::LazyCell::new(|| J::Object(root.clone()));
    for f in fields_of(&mapping) {
        let Some(e) = all.and_then(|a| a.get(&f.path)).and_then(|e| e.get("inference")) else {
            // (nothing made vectors of it: there is no endpoint. A copy that only learns the fields of the document need
            // not know)
            if !ix.learns() && !crate::memgov::is_acknowledged() {
                for p in sources(f) {
                    if texts(&doc, p)?.iter().any(|t| !t.trim().is_empty()) {
                        return Err(missing(endpoint_of(f), &f.path));
                    }
                }
            }
            continue;
        };
        let chunks = e["chunks"].as_object().ok_or_else(|| malformed("no [chunks]"))?;
        if chunks.values().all(|l| l.as_array().is_some_and(Vec::is_empty)) {
            continue;
        }
        ix.has_vectors.store(true, std::sync::atomic::Ordering::Relaxed);
        let settings = e.get(MODEL).ok_or_else(|| malformed("no [model_settings]"))?;
        let options = f.extra.get("index_options");
        let def = vector_def(options, Some(settings)).ok_or_else(|| malformed("wrong [model_settings]"))?;
        let path = vectors_of(&f.path);
        ix.first_dims(&path, |v| set_model(v, &def, Some(settings)))?;
        let Some(v) = ix.mapping().fields.get(&path).cloned() else {
            continue;
        };
        // (`None`: words with weights, which are read from the source of the piece)
        let spec = match &v.ty {
            FType::DenseVector(spec) => Some(spec),
            _ => None,
        };
        if spec.is_none() != (model(settings) == Some(Model::Sparse)) {
            return Err(malformed("[model_settings] of another kind than the field has"));
        }
        // (vectors of another model are near to nothing here; a copy has those of another endpoint with the same model)
        let has = v.extra.get(MODEL).filter(|_| !crate::memgov::is_acknowledged());
        if let Some(has) = has.filter(|h| model(h) != model(settings)) {
            return Err(malformed(&format!(
                "[model_settings] are [{}], and those of the field [{}]",
                printed(settings),
                printed(has)
            )));
        }
        let name: Arc<str> = chunks_of(&f.path).into();
        for (source, list) in chunks {
            for c in list
                .as_array()
                .ok_or_else(|| malformed("a list of chunks is expected"))?
            {
                count += 1;
                if count > limit && !crate::memgov::is_acknowledged() {
                    return Err(too_many(limit));
                }
                let (Some(a), Some(b)) = (c["start_offset"].as_u64(), c["end_offset"].as_u64()) else {
                    return Err(malformed("a chunk without its offsets"));
                };
                let mut child = ParsedDoc::default();
                let mut piece = json!({"field": source, "start_offset": a, "end_offset": b});
                match spec {
                    Some(spec) => crate::vectors::index_value(ix, &v, spec, &c["embeddings"], &mut child)?,
                    None => {
                        let words = c.get("embeddings").filter(|w| w.is_object());
                        let words = words.ok_or_else(|| malformed("[embeddings] must be words with weights"))?;
                        crate::sparse::check_value(&path, words)?;
                        piece["embeddings"] = words.clone();
                    }
                }
                ix.finish_doc(&mut child, Some(&name))?;
                let source = crate::util_fmt::to_vec(&piece);
                let dims = spec.map_or(0, |s| s.dims as usize);
                out.hold(source.len() + 4 * dims + std::mem::size_of::<NestedDoc>())?;
                out.nested.push(NestedDoc {
                    path: name.clone(),
                    row: PendingDoc {
                        id: String::new(),
                        source: Arc::from(source),
                        doc: child,
                        seq_no: 0,
                        version: 0,
                    },
                });
            }
        }
        // (one value marks the document for `exists`)
        out.vals.push((f.col, Val::S(String::new())));
    }
    Ok(())
}

/// Takes the vectors out of a `_source` that is shown, or shows them as numbers.
pub(crate) fn show(src: &mut J, wanted: bool) {
    let Some(o) = src.as_object_mut() else { return };
    if !wanted {
        o.shift_remove(KEY);
        return;
    }
    let fields = o.get_mut(KEY).and_then(J::as_object_mut);
    for e in fields.into_iter().flat_map(|f| f.values_mut()) {
        let chunks = e.get_mut("inference").and_then(|i| i.get_mut("chunks"));
        for c in chunks
            .and_then(J::as_object_mut)
            .into_iter()
            .flat_map(|c| c.values_mut())
            .filter_map(J::as_array_mut)
            .flatten()
        {
            let bytes = c
                .get("embeddings")
                .and_then(J::as_str)
                .and_then(|t| base64::engine::general_purpose::STANDARD.decode(t).ok());
            if let Some(b) = bytes {
                c["embeddings"] = b
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|x| crate::vectors::f32_json(f32::from_be_bytes(*x)))
                    .collect();
            }
        }
    }
}

// ------------------------------------------------------------------ queries

/// The key of the vectors of a query that the coordinating node has put into it, by endpoint, and that of the query for
/// indices where the field is another one.
const VECTORS: &str = "__vectors";
const OTHERWISE: &str = "__otherwise";

#[derive(Clone, Debug)]
pub(crate) struct SemanticQ {
    field: String,
    vectors: Map<String, J>,
    /// there is no text to search for
    blank: bool,
    /// a `match` query, as it is where the field is no semantic one
    otherwise: Option<Q>,
    boost: f32,
}

/// `{"semantic": {"field", "query"}}`.
pub(crate) fn parse(body: &J) -> EsResult<Q> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::parsing("[semantic] query malformed, no start_object after query name"))?;
    if let Some(k) = o
        .keys()
        .find(|k| !matches!(k.as_str(), "field" | "query" | "boost" | "_name" | VECTORS | OTHERWISE))
    {
        return Err(EsError::x_content(format!("[{{pos}}] [semantic] unknown field [{k}]")).at_key(k));
    }
    let text = |k: &str| match o.get(k) {
        None => Err(EsError::illegal(format!("Required [{k}]"))),
        Some(J::String(s)) => Ok(s.clone()),
        Some(v) => {
            let token = crate::vectors::token_name(v);
            let why = format!("[{{pos}}] [semantic] {k} doesn't support values of type: {token}");
            Err(EsError::x_content(why).at_value(&format!("semantic\0{k}")))
        }
    };
    let field = text("field")?;
    let blank = text("query")?.trim().is_empty();
    Ok(Q::Semantic(Arc::new(SemanticQ {
        field,
        blank,
        vectors: o.get(VECTORS).and_then(J::as_object).cloned().unwrap_or_default(),
        otherwise: o.get(OTHERWISE).map(crate::query::parse_inner).transpose()?,
        boost: crate::query::boost_of("semantic", body)?,
    })))
}

/// The nearest pieces of the field to a vector, as a query of their documents.
fn nearest(field: &str, knn: crate::vectors::KnnQ) -> Q {
    let boost = knn.boost;
    let knn = crate::vectors::KnnQ {
        field: vectors_of(field),
        boost: 1.0,
        ..knn
    };
    best_piece(field, Q::Knn(Arc::new(knn)), boost)
}

/// The pieces of the field with words of a query.
fn with_words(field: &str, words: crate::sparse::SparseQ) -> Q {
    let boost = words.boost;
    let words = crate::sparse::SparseQ {
        field: vectors_of(field),
        boost: 1.0,
        ..words
    };
    best_piece(field, Q::Sparse(Arc::new(words)), boost)
}

/// The documents whose pieces a query finds, each with the score of its best one.
fn best_piece(field: &str, query: Q, boost: f32) -> Q {
    Q::Nested(Arc::new(crate::nested::NestedQ {
        path: chunks_of(field),
        query,
        mode: crate::nested::ScoreMode::Max,
        ignore_unmapped: true,
        boost,
        inner_hits: None,
    }))
}

/// Of what kind the vectors of a semantic field are in an index; `None`: no document has any yet.
fn model_of<'m>(m: &'m Mapping, f: &FieldDef) -> Option<Model<'m>> {
    model(m.fields.get(&vectors_of(own(f)))?.extra.get(MODEL)?)
}

/// What a query on a semantic field stands for in an index; `None`: it is no such query.
pub(crate) fn form(ctx: &ShardCtx<'_>, q: &Q) -> EsResult<Option<Q>> {
    let field = |name: &str| ctx.mapping.get(name);
    match q {
        Q::Semantic(s) => {
            // (evaluated once for a shard, by the place of its definition)
            let key = Arc::as_ptr(s) as *const () as usize;
            let made = ctx.expand_once(key, || match (field(&s.field), &s.otherwise) {
                (Some(f), _) if is_semantic(f) => {
                    let Some(model) = model_of(ctx.mapping, f) else {
                        return Ok(Q::MatchNone);
                    };
                    // (as the blank texts of documents, which have no vectors)
                    if s.blank {
                        return Ok(Q::MatchNone);
                    }
                    let id = search_endpoint_of(f);
                    let vector = s.vectors.get(id).cloned().ok_or_else(|| {
                        EsError::illegal(format!(
                            "No inference results set for [semantic_text] field [{}]",
                            s.field
                        ))
                    })?;
                    match (model, &vector) {
                        (Model::Sparse, J::Object(_)) => {
                            let words = crate::sparse::SparseQ::of(&vector, s.boost)
                                .ok_or_else(|| EsError::illegal("the weight of a word must be a number"))?;
                            Ok(with_words(own(f), words))
                        }
                        (Model::Dense(..), J::Array(_)) => {
                            Ok(nearest(own(f), crate::vectors::KnnQ::of(vector, s.boost)))
                        }
                        (model, _) => {
                            let (want, got) = match model {
                                Model::Sparse => ("text_expansion_result", "text_embedding_result"),
                                Model::Dense(..) => ("text_embedding_result", "text_expansion_result"),
                            };
                            Err(EsError::illegal(format!(
                                "Field [{}] expected query inference results to be of type [{want}], got [{got}]. Has the inference endpoint [{id}] configuration changed?",
                                s.field
                            )))
                        }
                    }
                }
                (_, Some(q)) => Ok(q.clone()),
                (None, None) => Ok(Q::MatchNone),
                (Some(f), None) => Err(EsError::illegal(format!(
                    "Field [{}] of type [{}] does not support semantic queries",
                    s.field,
                    f.type_name()
                ))),
            })?;
            Ok(Some((*made).clone()))
        }
        Q::Knn(k) if ctx.scope.is_none() => {
            let Some(f) = field(&k.field).filter(|f| is_semantic(f)) else {
                return Ok(None);
            };
            if k.section {
                let why = "failed to create query: [knn] queries are only supported on [dense_vector] fields";
                return Err(EsError::new(400, "query_shard_exception", why));
            }
            if model_of(ctx.mapping, f) == Some(Model::Sparse) {
                let why = format!(
                    "Field [{}] requires an embedding or text embedding model, but the configured model type is [sparse_embedding] which is not compatible with knn queries",
                    k.field
                );
                let cause = EsError::illegal(why.clone());
                let why = format!("failed to create query: {why}");
                return Err(EsError::because(400, "query_shard_exception", why, cause));
            }
            let key = Arc::as_ptr(k) as *const () as usize;
            let made = ctx.expand_once(key, || Ok(nearest(own(f), (**k).clone())))?;
            Ok(Some((*made).clone()))
        }
        Q::Sparse(s) if ctx.scope.is_none() => {
            let Some(f) = field(&s.field).filter(|f| is_semantic(f)) else {
                return Ok(None);
            };
            match model_of(ctx.mapping, f) {
                None => Ok(Some(Q::MatchNone)),
                Some(Model::Sparse) => Ok(Some(with_words(own(f), (**s).clone()))),
                Some(_) => Err(EsError::illegal(format!(
                    "Field [{}] does not use a [sparse_embedding] model",
                    s.field
                ))),
            }
        }
        _ => Ok(None),
    }
}

/// What Elasticsearch says to a query such a field does not know.
pub(crate) fn refused(f: &FieldDef, q: &Q) -> Option<EsError> {
    if !is_semantic(f) {
        return None;
    }
    let shard = |why: String| {
        let cause = EsError::illegal(why.clone());
        let why = format!("failed to create query: {why}");
        Some(EsError::because(400, "query_shard_exception", why, cause))
    };
    let not = |what: &str| {
        shard(format!(
            "Field [{}] of type [{TYPE}] does not support {what} queries",
            f.path
        ))
    };
    match q {
        Q::Term { .. } | Q::Terms { .. } => shard(format!("{TYPE} fields do not support term query")),
        Q::Match { .. } => not("match"),
        Q::MatchPhrase { .. } => not("match_phrase"),
        Q::MatchPhrasePrefix { .. } => not("match_phrase_prefix"),
        Q::BoolPrefix { .. } => not("match_bool_prefix"),
        Q::Range { .. } => not("range"),
        Q::Fuzzy { .. } => not("fuzzy"),
        Q::Prefix { .. } | Q::MultiTerm { .. } => {
            let what = if matches!(q, Q::Prefix { .. }) {
                "prefix"
            } else {
                "wildcard"
            };
            let why = format!(
                "Can only use {what} queries on keyword, text and wildcard fields - not on [{}] which is of type [{TYPE}]",
                f.path
            );
            Some(EsError::new(400, "query_shard_exception", why))
        }
        _ => None,
    }
}

/// A vector a query searches for.
enum Asked {
    Dense(Vec<f32>),
    Sparse(HashMap<String, f32>),
}

impl Asked {
    fn of(v: &J) -> Option<Asked> {
        match v {
            J::Object(o) => {
                let one = |(k, w): (&String, &J)| Some((k.clone(), w.as_f64()? as f32));
                Some(Asked::Sparse(o.iter().filter_map(one).collect()))
            }
            v => floats(v).map(Asked::Dense),
        }
    }

    /// How near the vector of a piece is, for an order only.
    fn near(&self, similarity: &str, piece: &J) -> f32 {
        match self {
            Asked::Dense(a) => near(similarity, a, &floats(piece).unwrap_or_default()),
            Asked::Sparse(words) => {
                let of = piece.as_object().into_iter().flatten();
                of.filter_map(|(k, w)| Some(words.get(k)? * w.as_f64()? as f32)).sum()
            }
        }
    }
}

/// The vectors a query searches the field `f` for.
fn asked_for(ctx: &ShardCtx<'_>, q: &Q, f: &FieldDef, out: &mut Vec<Asked>) {
    let is_f = |name: &str| ctx.mapping.get(name).is_some_and(|x| own(x) == own(f));
    match q {
        Q::Semantic(s) if is_f(&s.field) => out.extend(s.vectors.get(search_endpoint_of(f)).and_then(Asked::of)),
        Q::Knn(k) if is_f(&k.field) => out.extend(Asked::of(&k.vector)),
        Q::Sparse(s) if is_f(&s.field) => out.push(Asked::Sparse(s.tokens.iter().cloned().collect())),
        q => q.children().into_iter().for_each(|c| asked_for(ctx, c, f, out)),
    }
}

/// A vector of a query, or one a document is kept with.
fn floats(v: &J) -> Option<Vec<f32>> {
    match v {
        J::Array(a) => a.iter().map(|x| x.as_f64().map(|x| x as f32)).collect(),
        J::String(s) => {
            let bytes = base64::engine::general_purpose::STANDARD.decode(s).ok()?;
            Some(
                bytes
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|b| f32::from_be_bytes(*b))
                    .collect(),
            )
        }
        _ => None,
    }
}

/// How near two vectors are, for an order only.
fn near(similarity: &str, a: &[f32], b: &[f32]) -> f32 {
    let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>();
    match similarity {
        "l2_norm" => -a.iter().zip(b).map(|(x, y)| (x - y) * (x - y)).sum::<f32>(),
        "cosine" => dot(a, b) / (dot(a, a) * dot(b, b)).sqrt().max(f32::MIN_POSITIVE),
        _ => dot(a, b),
    }
}

/// The `most` pieces of a document that are nearest to what a query asks of the field: as they stand in the text, or
/// the best one first.
pub(crate) fn best_pieces(
    ctx: &ShardCtx<'_>,
    st: &crate::index::SegState,
    row: u32,
    f: &FieldDef,
    query: &Q,
    most: usize,
    by_score: bool,
) -> EsResult<Vec<String>> {
    let mut asked = Vec::new();
    asked_for(ctx, query, f, &mut asked);
    if asked.is_empty() {
        return Ok(Vec::new());
    }
    let src: J = crate::util::read_back(&st.seg.source(row)?, "the source of a document")?;
    let Some(e) = entry(&src, own(f)) else {
        return Ok(Vec::new());
    };
    let similarity = e[MODEL]["similarity"].as_str().unwrap_or("");
    let mut found = Vec::new();
    for p in sources(f) {
        let Some(list) = e["chunks"].get(p).and_then(J::as_array) else {
            continue;
        };
        for c in list {
            crate::util::in_time();
            let score = asked
                .iter()
                .map(|a| a.near(similarity, &c["embeddings"]))
                .fold(f32::NEG_INFINITY, f32::max);
            found.push((score, found.len(), p, c));
        }
    }
    found.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
    found.truncate(most);
    if !by_score {
        found.sort_by_key(|x| x.1);
    }
    let mut units: HashMap<&str, Vec<u16>> = HashMap::new();
    let mut out = Vec::new();
    for (_, _, p, c) in found {
        if !units.contains_key(p) {
            units.insert(p, texts(&src, p)?.join(" ").encode_utf16().collect());
        }
        let at = |k: &str| c[k].as_u64().map_or(0, |n| (n as usize).min(units[p].len()));
        let (a, b) = (at("start_offset"), at("end_offset"));
        out.push(String::from_utf16_lossy(&units[p][a..b.max(a)]));
    }
    Ok(out)
}

// ------------------------------------------------------------------ the queries of a request

/// The semantic fields of the indices of a search, each with the endpoints its queries need, and the number of indices
/// in which it is none.
#[derive(Default)]
struct Fields(HashMap<String, Vec<String>>, HashMap<String, usize>);

/// Whether a part of a request may have a query of these. `any`: there are endpoints, without which a `match` query is
/// one of a text.
fn mentions(v: &J, any: bool) -> bool {
    match v {
        J::Object(o) => o.iter().any(|(k, x)| {
            matches!(
                k.as_str(),
                "semantic" | "query_vector_builder" | crate::vectors::SECTION
            ) || any && k == "match"
                || k == crate::sparse::TYPE && x.get("field").is_some()
                || mentions(x, any)
        }),
        J::Array(a) => a.iter().any(|x| mentions(x, any)),
        _ => false,
    }
}

/// Where the vectors of a field are kept: with the field itself, whatever it is called here.
fn own(f: &FieldDef) -> &str {
    f.alias_of.as_deref().unwrap_or(&f.path)
}

/// Puts the vectors of their words into the queries of a request that need them.
pub(crate) fn rewrite(srv: &Server, body: &mut J, expr: Option<&str>) -> EsResult<()> {
    if !mentions(body, inference::any(srv)) {
        return Ok(());
    }
    let mut fields = Fields::default();
    let indices = match crate::join::indices_of(srv, expr.unwrap_or("_all")) {
        Ok(l) => l,
        // (that is told where it is searched)
        Err(_) => return Ok(()),
    };
    let all = indices.len();
    for i in indices {
        let m = i.mapping();
        if m.semantic.is_empty() {
            continue;
        }
        let aliases = m.fields.values().filter(|f| f.alias_of.is_some() && is_semantic(f));
        for f in fields_of(&m).chain(aliases) {
            let all = fields.0.entry(f.path.clone()).or_default();
            let id = search_endpoint_of(f);
            if !all.iter().any(|x| x == id) {
                all.push(id.to_string());
            }
            *fields.1.entry(f.path.clone()).or_default() += 1;
        }
    }
    fields.1.values_mut().for_each(|n| *n = all.saturating_sub(*n));
    let mut made = HashMap::new();
    walk(srv, body, &fields, &mut made, 0)
}

/// The vectors made for a request, by endpoint and text: a text is often asked for in several fields.
type Known = HashMap<(String, String), J>;

fn vector(srv: &Server, id: &str, text: &str, made: &mut Known) -> EsResult<J> {
    let key = (id.to_string(), text.to_string());
    if let Some(v) = made.get(&key) {
        // (every condition has a copy of its own)
        crate::memgov::made(crate::util::json_heap(v), "semantic");
        return Ok(v.clone());
    }
    crate::query::limits::check_clauses(made.len())?;
    // (each may take the service half a minute: the client may have gone, or the time of the search be over)
    crate::util::in_time();
    let e = Endpoint::get(srv, id)?;
    if model(&e.model_settings()).is_none() {
        return Err(bad_kind(e.task()));
    }
    let v = inference::embed(&e, &[text], None, None)?.pop();
    let v = v.map_or(J::Null, Meaning::json);
    made.insert(key, v.clone());
    Ok(v)
}

fn walk(srv: &Server, v: &mut J, fields: &Fields, made: &mut Known, depth: usize) -> EsResult<()> {
    if depth > 256 {
        // (refused where it is read)
        return Ok(());
    }
    let o = match v {
        J::Object(o) => o,
        J::Array(a) => return a.iter_mut().try_for_each(|x| walk(srv, x, fields, made, depth + 1)),
        _ => return Ok(()),
    };
    if o.len() == 1
        && o.get("match")
            .is_some_and(|m| m.as_object().is_some_and(|m| m.len() == 1))
    {
        if let Some(q) = as_semantic(srv, &o["match"], fields, made)? {
            *v = q;
            return Ok(());
        }
    }
    for (k, x) in o.iter_mut() {
        match k.as_str() {
            "semantic" if x.get("query").is_some() => {
                for k in [VECTORS, OTHERWISE] {
                    if x.get(k).is_some() {
                        return Err(EsError::x_content(format!("[{{pos}}] [semantic] unknown field [{k}]")).at_key(k));
                    }
                }
                let (Some(f), Some(text)) = (x["field"].as_str(), x["query"].as_str()) else {
                    continue;
                };
                let all = vectors(srv, f, text, fields, made)?;
                x[VECTORS] = all;
            }
            "knn" => {
                let of = if depth == 0 { &Fields::default() } else { fields };
                let one = |x: &mut J, made: &mut Known| {
                    // (what nodes say to one another is no word of a request)
                    let own = crate::vectors::SECTION;
                    if x.get(own).is_some() {
                        return Err(EsError::x_content(format!("[{{pos}}] [knn] unknown field [{own}]")).at_key(own));
                    }
                    built(srv, x, of, made)
                };
                match x.as_array_mut() {
                    Some(a) => a.iter_mut().try_for_each(|x| one(x, made))?,
                    None => one(x, made)?,
                }
                walk(srv, x, fields, made, depth + 1)?;
            }
            crate::sparse::TYPE if x.get("field").is_some() => words(srv, x, fields, made)?,
            // (documents, not queries; an aggregation of such a name has other keys)
            "percolate" if x.get("field").is_some() => {}
            "more_like_this" if x.get("like").is_some() => {}
            "params" | "_source" | "script" => {}
            _ => walk(srv, x, fields, made, depth + 1)?,
        }
    }
    Ok(())
}

fn vectors(srv: &Server, field: &str, text: &str, fields: &Fields, made: &mut Known) -> EsResult<J> {
    let mut all = Map::new();
    let of = fields.0.get(field).filter(|_| !text.trim().is_empty());
    for id in of.into_iter().flatten() {
        all.insert(id.clone(), vector(srv, id, text, made)?);
    }
    Ok(J::Object(all))
}

/// The words with weights of the text of a `sparse_vector` query, in its place.
fn words(srv: &Server, q: &mut J, fields: &Fields, made: &mut Known) -> EsResult<()> {
    if q.get("query_vector").is_some() {
        return Ok(());
    }
    let Some(text) = q.get("query").and_then(J::as_str).map(String::from) else {
        return Ok(());
    };
    let field = q["field"].as_str().unwrap_or_default();
    // (that of the field, if it is one in all indices)
    let own = fields.0.get(field).filter(|_| fields.1.get(field) == Some(&0));
    let id = match (q.get("inference_id").and_then(J::as_str), own.map(Vec::as_slice)) {
        (Some(id), _) => id.to_string(),
        (None, Some([id])) => id.clone(),
        _ => {
            return Err(EsError::illegal(
                "inference_id required to perform vector search on query string",
            ))
        }
    };
    if Endpoint::find(srv, &id).is_none() {
        let why = format!("[{id}] is not an inference service model or a deployed ml model");
        return Err(EsError::new(404, "status_exception", why));
    }
    let v = vector(srv, &id, &text, made)?;
    if !v.is_object() {
        // (on a field with such vectors the field says so)
        if q.get("inference_id").is_none() {
            return Err(EsError::shard_failure(
                EsError::illegal(format!("Field [{field}] does not use a [sparse_embedding] model")),
                "",
            ));
        }
        return Err(no_result("text_expansion_result", "text_embedding_result", &id));
    }
    if let Some(o) = q.as_object_mut() {
        o.shift_remove("inference_id");
        o.shift_remove("query");
        o.insert("query_vector".into(), v);
    }
    Ok(())
}

fn no_result(want: &str, got: &str, id: &str) -> EsError {
    EsError::illegal(format!(
        "expected a result of type [{want}] received [{got}]. Is [{id}] a compatible model?"
    ))
}

/// A `match` query on a field that is semantic in some of the indices.
fn as_semantic(srv: &Server, m: &J, fields: &Fields, made: &mut Known) -> EsResult<Option<J>> {
    let Some((field, def)) = m.as_object().and_then(|m| m.iter().next()) else {
        return Ok(None);
    };
    if !fields.0.contains_key(field) {
        return Ok(None);
    }
    let text = match def {
        J::Object(o) => o.get("query"),
        v => Some(v),
    };
    let Some(text) = text
        .filter(|t| t.is_string() || t.is_number() || t.is_boolean())
        .map(value_text)
    else {
        return Ok(None);
    };
    let mut q = json!({"field": field, "query": text, VECTORS: vectors(srv, field, &text, fields, made)?});
    let mut plain = def.clone();
    if let Some(o) = plain.as_object_mut() {
        if let Some(b) = o.get("boost") {
            q["boost"] = b.clone();
        }
        // (the name is that of the query, whichever it is)
        if let Some(n) = o.shift_remove("_name") {
            q["_name"] = n;
        }
    }
    q[OTHERWISE] = json!({"match": {field: plain}});
    Ok(Some(json!({ "semantic": q })))
}

/// `query_vector_builder` of a `knn` clause: the vector of its text.
fn built(srv: &Server, knn: &mut J, fields: &Fields, made: &mut Known) -> EsResult<()> {
    let Some(b) = knn.get("query_vector_builder").and_then(|b| b.get("text_embedding")) else {
        return Ok(());
    };
    if knn.get("query_vector").is_some() {
        return Ok(());
    }
    let Some(text) = b.get("model_text").and_then(J::as_str).map(String::from) else {
        return Err(EsError::illegal("Required [model_text]"));
    };
    let own = knn["field"].as_str().and_then(|f| fields.0.get(f)).map(Vec::as_slice);
    let id = match (b.get("model_id").and_then(J::as_str), own) {
        (Some(id), _) => id.to_string(),
        (None, Some([id])) => id.clone(),
        (None, Some(_)) => {
            return Err(EsError::unsupported(
                "[query_vector_builder] without [model_id] on a field with several inference endpoints",
            ))
        }
        (None, None) => return Err(EsError::illegal("[model_id] must be specified")),
    };
    let v = vector(srv, &id, &text, made)?;
    if !v.is_array() {
        return Err(no_result("text_embedding_result", "text_expansion_result", &id));
    }
    if let Some(o) = knn.as_object_mut() {
        o.shift_remove("query_vector_builder");
        o.insert("query_vector".into(), v);
    }
    Ok(())
}
