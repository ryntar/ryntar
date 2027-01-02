//! The `dense_vector` field type and k-nearest-neighbour search.
//!
//! (`base` in this file is the prefix of the file names of a segment: `SEG.`, of a table of nested objects `SEG.TAG`.)
//!
//! Vectors of a segment live in its `.vec` file: per field one contiguous array of the vectors the segment
//! has, in row order (`f32` little-endian, or bytes), preceded by the rows that have a vector when not every
//! row does. The directory of the file is part of the segment meta. A field also has an ordinary column that
//! marks the rows with a vector, so `exists` and merges treat it like any other field.
//!
//! A segment with [`GRAPH_MIN`] vectors of a field has an HNSW graph of them (`hnsw.rs`), of their int8 form where
//! they have one; a search takes `num_candidates` from it and scores those exactly. Smaller segments, `flat` index
//! types and selective filters are scanned: every vector that passes the filter is scored, in one pass over the
//! contiguous array, without an allocation per document. Scores follow Lucene: float arithmetic, the same
//! transformation of a similarity into a `_score`.
//!
//! `cosine` float vectors are stored normalised with their length, as Elasticsearch does, and read back as
//! the product of the two — which is also what `fields` and a rehydrated `_source` print.
use crate::btree::BTreeSet;
use crate::error::{EsError, EsResult};
use crate::hnsw;
use crate::index::{Index, ParsedDoc, SegState, Val};
use crate::mapping::{FType, FieldDef};
use crate::query::{Res, ShardCtx, Q};
use crate::search::{SearchReq, ShardExec, SourceFilter};
use rdb_common::sync::{Arc, Mutex};
use rdb_format::storage::Storage;
use roaring::RoaringBitmap;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;
use std::time::{Duration, Instant};

/// Largest `dims` of a float or byte vector, and of a bit vector.
const MAX_DIMS: u32 = 4096;
const MAX_BIT_DIMS: u32 = 4096 * 8;
/// How far the squared length of a vector may be from 1 to count as a unit vector.
const UNIT_EPS: f32 = 1e-3;
/// `num_candidates` limit of a kNN search.
const MAX_CANDIDATES: usize = 10_000;
/// The nearest pieces a query of a semantic field asks for, however few hits the request does (its aggregations count).
const SEMANTIC_LEAST: usize = 10;
/// Fields with fewer vectors in a segment get no graph: an exact scan of them costs no more than a search of one.
const GRAPH_MIN: usize = 4096;
/// Float vectors of fewer elements have no int8 form, their graph is built and searched on the floats: the errors
/// of rounding average out over many elements only (of the 10 nearest of 9000 random vectors, 100 candidates on
/// int8 hold 4 at 4 elements, 8 at 8, all at 32).
const QUANT_WIDTH: usize = 32;
/// Segments of at most this many times the candidates of a search are scanned on their int8 vectors.
const QUANT_SCAN: usize = 20;
/// Insertion threads of a graph built at merge, and at flush (a refresh waits for the graph of its batch;
/// small graphs are built by one thread, see `hnsw::build`).
const MERGE_THREADS: usize = 4;
const FLUSH_THREADS: usize = 4;

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Elem {
    Float,
    Byte,
    /// one bit per dimension, eight to a stored byte
    Bit,
}

impl Elem {
    fn name(self) -> &'static str {
        match self {
            Elem::Float => "float",
            Elem::Byte => "byte",
            Elem::Bit => "bit",
        }
    }
}

#[derive(serde::Serialize, serde::Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Sim {
    Cosine,
    DotProduct,
    L2Norm,
    MaxInnerProduct,
}

impl Sim {
    fn name(self) -> &'static str {
        match self {
            Sim::Cosine => "cosine",
            Sim::DotProduct => "dot_product",
            Sim::L2Norm => "l2_norm",
            Sim::MaxInnerProduct => "max_inner_product",
        }
    }
}

/// What the mapping says about a `dense_vector` field.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct VecSpec {
    /// Number of dimensions (bits of a `bit` vector); 0 until the first document sets it.
    pub dims: u32,
    pub elem: Elem,
    /// `None` — `index: false`: the vectors are kept for scripts, kNN search is refused.
    pub sim: Option<Sim>,
    /// `index_options` were not given: the defaults are printed once the dimensions are known.
    pub default_options: bool,
    /// The index type is one of the `flat` ones. Elasticsearch has no graph to stop at `k` there: its `knn`
    /// query matches every vector that passes the filter and the similarity threshold.
    #[serde(default)]
    pub flat: bool,
}

impl VecSpec {
    /// Stored elements of one vector.
    fn width(&self) -> usize {
        match self.elem {
            Elem::Bit => self.dims as usize / 8,
            _ => self.dims as usize,
        }
    }
}

// ------------------------------------------------------------------ mapping

/// A JSON value as error messages show it: a string without its quotes.
fn plain(v: &J) -> String {
    // (a message is copied several times)
    match v {
        J::String(s) => crate::util::shortened(s).into_owned(),
        other => crate::util::shortened(&other.to_string()).into_owned(),
    }
}

fn bool_option(path: &str, name: &str, v: &J) -> EsResult<bool> {
    match v {
        J::Bool(b) => Ok(*b),
        J::String(s) if s == "true" => Ok(true),
        J::String(s) if s == "false" => Ok(false),
        other => Err(EsError::mapper_parsing(format!(
            "Failed to parse mapping: Failed to parse value [{}] for [{name}] on field [{path}] as only [true] or \
             [false] are allowed.",
            plain(other)
        ))),
    }
}

fn check_dims(elem: Elem, dims: i64) -> EsResult<()> {
    let (min, max) = match elem {
        Elem::Bit => (8, MAX_BIT_DIMS as i64),
        _ => (1, MAX_DIMS as i64),
    };
    if dims < min || dims > max {
        return Err(EsError::mapper_parsing(format!(
            "The number of dimensions should be in the range [{min}, {max}] but was [{dims}]"
        )));
    }
    if elem == Elem::Bit && dims % 8 != 0 {
        return Err(EsError::mapper_parsing(format!(
            "The number of dimensions for should be a multiple of 8 but was [{dims}]"
        )));
    }
    Ok(())
}

/// The typed part of a `dense_vector` definition.
pub fn parse_spec(path: &str, v: &J) -> EsResult<VecSpec> {
    let elem = match v.get("element_type") {
        None | Some(J::Null) => Elem::Float,
        Some(J::String(s)) if s == "float" => Elem::Float,
        Some(J::String(s)) if s == "byte" => Elem::Byte,
        Some(J::String(s)) if s == "bit" => Elem::Bit,
        Some(J::String(s)) if s == "bfloat16" => {
            return Err(EsError::mapper_parsing(format!(
                "not supported by this server: element_type [bfloat16] on field [{path}]"
            )))
        }
        Some(other) => {
            return Err(EsError::mapper_parsing(format!(
                "Failed to parse mapping: invalid element_type [{}]; available types are [float, bit, bfloat16, byte]",
                plain(other)
            )))
        }
    };
    let dims = match v.get("dims") {
        None | Some(J::Null) => 0,
        Some(J::Number(n)) if n.is_i64() => {
            let d = n.as_i64().unwrap_or(0);
            check_dims(elem, d)?;
            d as u32
        }
        Some(other) => {
            return Err(EsError::mapper_parsing(format!(
                "Failed to parse mapping: Property [dims] on field [{path}] must be an integer but got [{}]",
                plain(other)
            )))
        }
    };
    let indexed = match v.get("index") {
        None | Some(J::Null) => true,
        Some(x) => bool_option(path, "index", x)?,
    };
    let given = match v.get("similarity") {
        None | Some(J::Null) => None,
        Some(J::String(s)) => Some(match s.as_str() {
            "cosine" => Sim::Cosine,
            "dot_product" => Sim::DotProduct,
            "l2_norm" => Sim::L2Norm,
            "max_inner_product" => Sim::MaxInnerProduct,
            other => {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: Unknown value [{other}] for field [similarity] - accepted values are \
                     [l2_norm, cosine, dot_product, max_inner_product]"
                )))
            }
        }),
        Some(other) => {
            return Err(EsError::mapper_parsing(format!(
                "Failed to parse mapping: Unknown value [{}] for field [similarity] - accepted values are [l2_norm, \
                 cosine, dot_product, max_inner_product]",
                plain(other)
            )))
        }
    };
    let options = v.get("index_options").filter(|o| !o.is_null());
    if !indexed {
        for (name, set) in [("similarity", given.is_some()), ("index_options", options.is_some())] {
            if set {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: Field [{name}] can only be specified for a field of type \
                     [dense_vector] when it is indexed"
                )));
            }
        }
    }
    if elem == Elem::Bit && given.is_some_and(|s| s != Sim::L2Norm) {
        return Err(EsError::mapper_parsing(
            "Failed to parse mapping: The [l2_norm] similarity is the only supported similarity for bit vectors",
        ));
    }
    let sim = indexed.then(|| {
        given.unwrap_or(match elem {
            Elem::Bit => Sim::L2Norm,
            _ => Sim::Cosine,
        })
    });
    Ok(VecSpec {
        dims,
        elem,
        sim,
        default_options: !v.as_object().is_some_and(|o| o.contains_key("index_options")),
        flat: options
            .and_then(|o| o["type"].as_str())
            .is_some_and(|t| t == "flat" || t.ends_with("_flat")),
    })
}

/// A value of `index_options` that must be an integer.
fn option_int(name: &str, v: &J) -> EsResult<i64> {
    match v {
        J::Number(n) if n.is_i64() => Ok(n.as_i64().unwrap_or(0)),
        J::String(s) if s.parse::<i64>().is_ok() => Ok(s.parse().unwrap_or(0)),
        other => Err(EsError::mapper_parsing(format!(
            "Failed to parse mapping: [index_options] parameter [{name}] must be an integer but got [{}]",
            plain(other)
        ))),
    }
}

/// `rescore_vector` of `index_options` as Elasticsearch prints it.
fn rescore_option(v: &J) -> EsResult<J> {
    let over = v.get("oversample").and_then(|x| x.as_f64()).ok_or_else(|| {
        EsError::mapper_parsing(
            "Failed to parse mapping: Invalid rescore_vector value. Missing required field oversample",
        )
    })?;
    if over != 0.0 && (over.is_nan() || over < 1.0) {
        return Err(EsError::mapper_parsing(
            "Failed to parse mapping: Invalid oversample value. Must be either 0 or at least 1",
        ));
    }
    Ok(json!({"oversample": over}))
}

/// `index_options` as `_mapping` prints them: the given ones with the defaults Elasticsearch fills in, or
/// the default ones for the element type and the number of dimensions. `None` — nothing is printed.
fn index_options(path: &str, spec: &VecSpec, given: Option<&J>) -> EsResult<Option<J>> {
    let Some(given) = given else {
        // quantised HNSW is the default of float vectors; which one depends on the dimensions
        if spec.sim.is_none() || !spec.default_options || spec.elem != Elem::Float || spec.dims == 0 {
            return Ok(None);
        }
        return Ok(Some(if spec.dims >= 384 {
            json!({"type": "bbq_hnsw", "m": 16, "ef_construction": 100, "rescore_vector": {"oversample": 3.0}})
        } else {
            json!({"type": "int8_hnsw", "m": 16, "ef_construction": 100})
        }));
    };
    let o = given.as_object().ok_or_else(|| {
        EsError::mapper_parsing(format!(
            "Failed to parse mapping: [index_options] of field [{path}] must be an object"
        ))
    })?;
    let ty = o.get("type").and_then(|t| t.as_str()).ok_or_else(|| {
        EsError::mapper_parsing("Failed to parse mapping: [index_options] requires field [type] to be configured")
    })?;
    let (graph, quantised, bbq) = match ty {
        "hnsw" => (true, false, false),
        "int8_hnsw" | "int4_hnsw" => (true, true, false),
        "bbq_hnsw" => (true, true, true),
        "flat" => (false, false, false),
        "int8_flat" | "int4_flat" => (false, true, false),
        "bbq_flat" | "bbq_disk" => (false, true, true),
        other => {
            return Err(EsError::mapper_parsing(format!(
                "Failed to parse mapping: Unknown vector index options type [{other}] for field [{path}]"
            )))
        }
    };
    if quantised && spec.elem != Elem::Float {
        return Err(EsError::mapper_parsing(format!(
            "Failed to parse mapping: [element_type] cannot be [{}] when using index type [{ty}]",
            spec.elem.name()
        )));
    }
    let mut out = Map::new();
    out.insert("type".into(), json!(ty));
    if graph {
        out.insert("m".into(), json!(16));
        out.insert("ef_construction".into(), json!(100));
    }
    if ty == "bbq_disk" {
        out.insert("cluster_size".into(), json!(384));
        out.insert("flat_index_threshold".into(), json!(-1));
        out.insert("default_visit_percentage".into(), json!(0.0));
    }
    // printed after the options of the quantisation and before those of rescoring
    if quantised && !bbq {
        if let Some(c) = o.get("confidence_interval") {
            out.insert("confidence_interval".into(), c.clone());
        }
    }
    // Rescoring from disk has no meaning here (the search is exact); the option is checked and printed as
    // Elasticsearch does.
    if let Some(x) = o.get("on_disk_rescore") {
        let on = match x {
            J::Bool(b) => *b,
            J::String(s) if s == "true" => true,
            J::String(s) if s == "false" => false,
            other => {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: Failed to parse value [{}] as only [true] or [false] are allowed.",
                    plain(other)
                )))
            }
        };
        if on {
            if !((graph && quantised) || ty == "bbq_disk") {
                return Err(EsError::mapper_parsing(
                    "Failed to parse mapping: on_disk_rescore is only supported for indexed and quantized vector types",
                ));
            }
            out.insert("on_disk_rescore".into(), json!(true));
        }
    }
    if bbq {
        out.insert("rescore_vector".into(), json!({"oversample": 3.0}));
    }
    if ty == "bbq_disk" {
        out.insert("bits".into(), json!(1));
    }
    for (k, x) in o {
        match k.as_str() {
            "type" | "on_disk_rescore" => {}
            "m" | "ef_construction" if graph => {
                out.insert(k.clone(), json!(option_int(k, x)?));
            }
            "confidence_interval" if quantised && !bbq => {
                let c = x.as_f64().ok_or_else(|| {
                    EsError::mapper_parsing("Failed to parse mapping: [confidence_interval] must be a number")
                })?;
                out.insert(k.clone(), json!(c));
            }
            "rescore_vector" if quantised => {
                out.insert(k.clone(), rescore_option(x)?);
            }
            "cluster_size" if ty == "bbq_disk" => {
                out.insert(k.clone(), json!(option_int(k, x)?));
            }
            _ => {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: Mapping definition for [{path}] has unsupported parameters:  [{k} : {}]",
                    plain(x)
                )))
            }
        }
    }
    check_options_dims(ty, spec.dims).map_err(|e| EsError::mapper_parsing(format!("Failed to parse mapping: {e}")))?;
    Ok(Some(J::Object(out)))
}

/// `index_options` for a field whose vectors come later, as they are printed.
pub(crate) fn checked_options(path: &str, given: &J) -> EsResult<J> {
    let spec = parse_spec(path, &json!({"type": "dense_vector"}))?;
    Ok(index_options(path, &spec, Some(given))?.unwrap_or(J::Null))
}

/// Restrictions an index type puts on the number of dimensions (checked once they are known).
fn check_options_dims(ty: &str, dims: u32) -> Result<(), String> {
    if dims == 0 {
        return Ok(());
    }
    if ty.starts_with("int4") && !dims.is_multiple_of(2) {
        return Err(format!("{ty} only supports even dimensions; provided={dims}"));
    }
    if ty.starts_with("bbq") && dims < 64 {
        return Err(format!(
            "{ty} does not support dimensions fewer than 64; provided={dims}"
        ));
    }
    Ok(())
}

/// The parameters of a definition as `_mapping` prints them.
fn printed(path: &str, spec: &VecSpec, o: &Map<String, J>) -> EsResult<crate::btree::BTreeMap<String, J>> {
    let mut extra = crate::btree::BTreeMap::new();
    for (k, x) in o {
        match k.as_str() {
            "type" | "dims" | "element_type" | "index" | "similarity" | "index_options" | "fields" => {}
            "meta" | "synthetic_source_keep" => {
                extra.insert(k.clone(), x.clone());
            }
            "copy_to" => {
                return Err(EsError::mapper_parsing(format!(
                    "not supported by this server: parameter [{k}] on mapper [{path}] of type [dense_vector]"
                )))
            }
            _ => {
                return Err(EsError::mapper_parsing(format!(
                    "Failed to parse mapping: unknown parameter [{k}] on mapper [{path}] of type [dense_vector]"
                )))
            }
        }
    }
    if spec.elem != Elem::Float {
        extra.insert("element_type".into(), json!(spec.elem.name()));
    }
    if spec.dims != 0 {
        extra.insert("dims".into(), json!(spec.dims));
    }
    extra.insert("index".into(), json!(spec.sim.is_some()));
    if let Some(sim) = spec.sim {
        extra.insert("similarity".into(), json!(sim.name()));
    }
    if let Some(opts) = index_options(path, spec, o.get("index_options").filter(|x| !x.is_null()))? {
        extra.insert("index_options".into(), opts);
    }
    Ok(extra)
}

/// Applies a `dense_vector` definition to its field: a new field takes it; an existing one must not change.
pub fn mapping_options(path: &str, o: &Map<String, J>, def: &mut FieldDef) -> EsResult<()> {
    let new = parse_spec(path, &J::Object(o.clone()))?;
    let extra = printed(path, &new, o)?;
    let configured = def.extra.contains_key("index");
    if configured {
        let mut conflicts = Vec::new();
        let null = J::Null;
        for key in ["element_type", "dims", "index", "similarity", "index_options"] {
            let (a, b) = (def.extra.get(key).unwrap_or(&null), extra.get(key).unwrap_or(&null));
            if a != b {
                conflicts.push(format!(
                    "\tCannot update parameter [{key}] from [{}] to [{}]",
                    plain(a),
                    plain(b)
                ));
            }
        }
        if !conflicts.is_empty() {
            return Err(EsError::illegal(format!(
                "Mapper for [{path}] conflicts with existing mapper:\n{}",
                conflicts.join("\n")
            )));
        }
        match extra.get("meta") {
            Some(m) => def.extra.insert("meta".into(), m.clone()),
            None => def.extra.remove("meta"),
        };
        return Ok(());
    }
    def.index = new.sim.is_some();
    def.ty = FType::DenseVector(new);
    def.extra = extra;
    Ok(())
}

/// Records the dimensions the first vector of a field has.
fn set_dims(def: &mut FieldDef, dims: u32) -> EsResult<()> {
    let FType::DenseVector(spec) = &mut def.ty else {
        return Ok(());
    };
    check_dims(spec.elem, dims as i64)?;
    if let Some(ty) = def.extra.get("index_options").and_then(|o| o["type"].as_str()) {
        check_options_dims(ty, dims).map_err(EsError::illegal)?;
    }
    spec.dims = dims;
    def.extra.insert("dims".into(), json!(dims));
    if let Some(opts) = index_options(&def.path, spec, None)? {
        def.extra.insert("index_options".into(), opts);
    }
    Ok(())
}

// ------------------------------------------------------------------ values

/// A vector of a document as it is stored.
#[derive(Debug, Clone, PartialEq)]
pub enum VecVal {
    /// `mag` — the length the vector had before it was normalised (1 when it is stored as given)
    F32 { v: Box<[f32]>, mag: f32 },
    /// bytes of a `byte` vector (two's complement) or the packed bits of a `bit` vector
    Bytes(Box<[u8]>),
}

impl VecVal {
    /// How many elements of the kind `elem` it has, if they are of it.
    fn width(&self, elem: Elem) -> Option<usize> {
        match self {
            VecVal::F32 { v, .. } if elem == Elem::Float => Some(v.len()),
            VecVal::Bytes(b) if elem != Elem::Float => Some(b.len()),
            _ => None,
        }
    }
}

/// The width of the vectors a new segment keeps of a field: that of the first one. (A mapping cannot give a field two:
/// a vector of another width would have no place, and stays in the source of its document, see [`stored_sources`].)
fn width_of<'v>(elem: Elem, mut vectors: impl Iterator<Item = &'v VecVal>) -> Option<usize> {
    vectors.find_map(|v| v.width(elem))
}

/// Elements of a vector as a request or a document gives them.
enum Raw {
    F(Vec<f32>),
    B(Vec<u8>),
}

impl Raw {
    fn len(&self) -> usize {
        match self {
            Raw::F(v) => v.len(),
            Raw::B(v) => v.len(),
        }
    }

    /// The first elements, the way Elasticsearch previews an invalid vector.
    fn preview(&self) -> String {
        let items: Vec<String> = match self {
            Raw::F(v) => v.iter().take(5).map(|x| float_text(*x)).collect(),
            Raw::B(v) => v.iter().take(5).map(|x| (*x as i8).to_string()).collect(),
        };
        let more = if self.len() > 5 { ", ..." } else { "" };
        format!("[{}{more}]", items.join(", "))
    }
}

/// A number as `Float.toString` of Java prints it: from 10^7 on and below 10^-3 with an exponent.
fn float_text(x: f32) -> String {
    if x == 0.0 || !x.is_finite() || (1e-3..1e7).contains(&x.abs()) {
        return format!("{x:?}");
    }
    let s = format!("{x:E}");
    match s.split_once('E') {
        Some((digits, exp)) if !digits.contains('.') => format!("{digits}.0E{exp}"),
        _ => s,
    }
}

/// Base64 (standard alphabet, padding optional), as `java.util.Base64`'s basic decoder reads it.
fn base64(s: &str) -> Option<Vec<u8>> {
    let body = s.trim_end_matches('=');
    if s.len() - body.len() > 2 || body.len() % 4 == 1 || (s.len() != body.len() && !s.len().is_multiple_of(4)) {
        return None;
    }
    let mut out = Vec::with_capacity(body.len() * 3 / 4);
    let (mut acc, mut bits) = (0u32, 0u32);
    for c in body.bytes() {
        let d = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        acc = (acc << 6) | d as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

enum HexError {
    Odd(usize),
    Digit,
}

fn hex(s: &str) -> Result<Vec<u8>, HexError> {
    if !s.len().is_multiple_of(2) {
        return Err(HexError::Odd(s.len()));
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8).ok_or(HexError::Digit);
    s.as_bytes()
        .chunks_exact(2)
        .map(|p| Ok(digit(p[0])? << 4 | digit(p[1])?))
        .collect()
}

pub(crate) fn token_name(v: &J) -> &'static str {
    match v {
        J::Null => "VALUE_NULL",
        J::Bool(_) => "VALUE_BOOLEAN",
        J::Number(_) => "VALUE_NUMBER",
        J::String(_) => "VALUE_STRING",
        J::Array(_) => "START_ARRAY",
        J::Object(_) => "START_OBJECT",
    }
}

/// Reads the elements of a vector: an array of numbers, or a string — base64 of big-endian floats for float
/// vectors, hexadecimal or base64 bytes for byte and bit vectors. `width` — the stored elements the field
/// expects, when known. The error is the reason alone; the caller says where it happened.
fn parse_raw(elem: Elem, width: Option<usize>, v: &J) -> Result<Raw, String> {
    match v {
        J::Array(a) => {
            let number = |x: &J| -> Result<f64, String> {
                x.as_f64().filter(|_| x.is_number()).ok_or_else(|| {
                    format!(
                        "Failed to parse object: expecting token of type [VALUE_NUMBER] but found [{}]",
                        token_name(x)
                    )
                })
            };
            if elem == Elem::Float {
                let mut out = Vec::with_capacity(a.len());
                for (i, x) in a.iter().enumerate() {
                    let f = number(x)? as f32;
                    if !f.is_finite() {
                        return Err(format!(
                            "element_type [float] vectors do not support infinite values but found [{}] at dim [{i}];",
                            if f > 0.0 { "Infinity" } else { "-Infinity" }
                        ));
                    }
                    out.push(f);
                }
                return Ok(Raw::F(out));
            }
            let mut out = Vec::with_capacity(a.len());
            for (i, x) in a.iter().enumerate() {
                let d = number(x)?;
                if d.fract() != 0.0 {
                    return Err(format!(
                        "element_type [{}] vectors only support non-decimal values but found decimal value [{d}] at \
                         dim [{i}];",
                        elem.name()
                    ));
                }
                if !(-128.0..=127.0).contains(&d) {
                    return Err(format!(
                        "element_type [{}] vectors only support integers between [-128, 127] but found [{d}] at dim \
                         [{i}];",
                        elem.name()
                    ));
                }
                out.push(d as i8 as u8);
            }
            Ok(Raw::B(out))
        }
        J::String(s) if elem == Elem::Float => {
            let bytes = base64(s).ok_or_else(|| {
                format!(
                    "Failed to parse object: illegal base64 value [{}]",
                    crate::util::shortened(s)
                )
            })?;
            let half = match width {
                Some(w) if bytes.len() == w * 4 => false,
                Some(w) if bytes.len() == w * 2 => true,
                Some(w) => {
                    return Err(format!(
                        "Failed to parse object: Base64 decoded vector byte length [{}] does not match the expected \
                         length of [{}] or [{}] for dimension count [{w}]",
                        bytes.len(),
                        w * 4,
                        w * 2
                    ))
                }
                None if bytes.len() % 4 == 0 => false,
                None => {
                    return Err(format!(
                        "Failed to parse object: Base64 decoded vector byte length [{}] is not a multiple of [4]",
                        bytes.len()
                    ))
                }
            };
            let out: Vec<f32> = if half {
                // the upper half of each float (bfloat16)
                bytes
                    .chunks_exact(2)
                    .map(|b| f32::from_bits(u32::from(u16::from_be_bytes([b[0], b[1]])) << 16))
                    .collect()
            } else {
                bytes
                    .chunks_exact(4)
                    .map(|b| f32::from_be_bytes([b[0], b[1], b[2], b[3]]))
                    .collect()
            };
            if let Some((i, f)) = out.iter().enumerate().find(|(_, f)| !f.is_finite()) {
                let (what, shown) = match f {
                    f if f.is_nan() => ("NaN", "NaN"),
                    f if *f > 0.0 => ("infinite", "Infinity"),
                    _ => ("infinite", "-Infinity"),
                };
                return Err(format!(
                    "element_type [float] vectors do not support {what} values but found [{shown}] at dim [{i}];"
                ));
            }
            Ok(Raw::F(out))
        }
        J::String(s) => {
            // base64 when it gives the expected number of bytes (any number while the dimensions are not
            // known), hexadecimal otherwise
            let b64 = base64(s);
            if let Some(b) = &b64 {
                if width.is_none_or(|w| b.len() == w) {
                    return Ok(Raw::B(b64.unwrap_or_default()));
                }
            }
            match hex(s) {
                Ok(b) => Ok(Raw::B(b)),
                Err(HexError::Odd(n)) => Err(format!("string length not even: {n}")),
                Err(HexError::Digit) => b64
                    .map(Raw::B)
                    .ok_or_else(|| format!("not a hexadecimal digit in [{}]", crate::util::shortened(s))),
            }
        }
        J::Object(_) => Err("Expected text at 1:1 but found START_OBJECT".into()),
        other => Err(format!(
            "Unsupported type [{}] for provided value [{}]",
            token_name(other),
            plain(other)
        )),
    }
}

/// Squared length of a float vector, summed in single precision in element order (the order decides the
/// last bit, and with it the normalised vector).
fn squared_length(v: &[f32]) -> f32 {
    let mut s = 0f32;
    for x in v {
        s += x * x;
    }
    s
}

fn not_unit(squared: f32) -> bool {
    (squared - 1.0).abs() > UNIT_EPS
}

/// Checks a vector against the field (dimensions, what the similarity requires of its length) and brings it
/// into the stored form. `what` names the vector in the dimension error.
fn stored_form(spec: &VecSpec, raw: Raw, dims_error: impl Fn(usize) -> String) -> Result<VecVal, String> {
    let bits = if spec.elem == Elem::Bit { 8 } else { 1 };
    if raw.len() != spec.width() {
        return Err(dims_error(raw.len() * bits));
    }
    match raw {
        Raw::F(mut v) => {
            let sq = squared_length(&v);
            // (the length of a vector whose elements are finite may not be: its distances would be no numbers)
            if !sq.is_finite() && !crate::memgov::is_acknowledged() {
                return Err(format!(
                    "NaN or Infinite magnitude detected, this usually means the vector values are too extreme to fit \
                     within a float. Preview of invalid vector: {}",
                    Raw::F(v).preview()
                ));
            }
            let mut mag = 1.0;
            match spec.sim {
                Some(Sim::Cosine) if sq == 0.0 => {
                    return Err(format!(
                        "The [cosine] similarity does not support vectors with zero magnitude. Preview of invalid \
                         vector: {}",
                        Raw::F(v).preview()
                    ))
                }
                Some(Sim::Cosine) if not_unit(sq) => {
                    mag = (sq as f64).sqrt() as f32;
                    v.iter_mut().for_each(|x| *x /= mag);
                }
                Some(Sim::DotProduct) if not_unit(sq) => {
                    return Err(format!(
                        "The [dot_product] similarity can only be used with unit-length vectors. Preview of invalid \
                         vector: {}",
                        Raw::F(v).preview()
                    ))
                }
                _ => {}
            }
            Ok(VecVal::F32 { v: v.into(), mag })
        }
        Raw::B(v) => {
            if spec.elem == Elem::Byte && spec.sim == Some(Sim::Cosine) && v.iter().all(|x| *x == 0) {
                return Err(format!(
                    "The [cosine] similarity does not support vectors with zero magnitude. Preview of invalid \
                     vector: {}",
                    Raw::B(v).preview()
                ));
            }
            Ok(VecVal::Bytes(v.into()))
        }
    }
}

/// Indexes the value of a `dense_vector` field: one vector per document.
pub fn index_value(index: &Index, f: &FieldDef, spec: &VecSpec, v: &J, out: &mut ParsedDoc) -> EsResult<()> {
    // from now on `_source` of this index is looked at for vectors before it is returned
    index.has_vectors.store(true, std::sync::atomic::Ordering::Relaxed);
    if v.is_null() {
        return Ok(());
    }
    let fail = |reason: String| EsError::document_parsing(format!("[1:1] failed to parse: {reason}"));
    if out.vals.iter().any(|(c, _)| *c == f.col) {
        return Err(fail(format!(
            "Field [{}] of type [dense_vector] doesn't support indexing multiple values for the same field in the \
             same document",
            f.path
        )));
    }
    let mut spec = std::borrow::Cow::Borrowed(spec);
    let raw = parse_raw(spec.elem, (spec.dims != 0).then(|| spec.width()), v).map_err(fail)?;
    if spec.dims == 0 {
        // the first vector of the field decides its dimensions
        let bits = if spec.elem == Elem::Bit { 8 } else { 1 };
        if let Some(known) = index.first_dims(&f.path, |def| set_dims(def, (raw.len() * bits) as u32))? {
            spec = std::borrow::Cow::Owned(known);
        }
    }
    let val = stored_form(&spec, raw, |got| {
        if got > spec.dims as usize {
            format!(
                "The [dense_vector] field [{}] in doc [document] has more dimensions than defined in the mapping [{}]",
                f.path, spec.dims
            )
        } else {
            format!(
                "The [dense_vector] field [{}] in doc [document] has a different number of dimensions [{got}] than \
                 defined in the mapping [{}]",
                f.path, spec.dims
            )
        }
    })
    .map_err(fail)?;
    out.vals.push((f.col, Val::Vector(Arc::new(val))));
    Ok(())
}

pub(crate) fn f32_json(x: f32) -> J {
    // single precision, printed the way a float prints
    x.to_string()
        .parse::<f64>()
        .ok()
        .and_then(serde_json::Number::from_f64)
        .map_or(J::Null, J::Number)
}

/// A source value of the field as Elasticsearch reads it back from the index: floats in single precision
/// (a `cosine` vector as the product of its normalised form and its length), bytes as integers.
fn rehydrate(spec: &VecSpec, v: &J) -> Option<J> {
    let raw = parse_raw(spec.elem, (spec.dims != 0).then(|| spec.width()), v).ok()?;
    Some(J::Array(match stored_form(spec, raw, |_| String::new()).ok()? {
        VecVal::F32 { v, mag } => v
            .iter()
            .map(|x| f32_json(if mag == 1.0 { *x } else { x * mag }))
            .collect(),
        VecVal::Bytes(b) => b.iter().map(|x| json!(*x as i8)).collect(),
    }))
}

/// `fields` of a vector at `path` of a nested object (see [`fetch`]).
pub fn object_value(spec: &VecSpec, object: &J, path: &str, in_source: bool) -> Option<J> {
    let value = source_value(object, path).filter(|v| !v.is_null())?;
    match in_source || spec.sim.is_none() {
        true if value.is_array() => Some(value.clone()),
        true => Some(json!([value])),
        false => rehydrate(spec, value),
    }
}

/// The value at a field path of `_source`, whichever way the path is spelled (nested objects, dotted keys,
/// single objects wrapped in arrays). The value itself is not descended into.
fn source_value<'a>(v: &'a J, path: &str) -> Option<&'a J> {
    match v {
        J::Object(o) => {
            if let Some(x) = o.get(path) {
                return Some(x);
            }
            crate::util::dots(path, o).find_map(|i| source_value(o.get(&path[..i])?, &path[i + 1..]))
        }
        J::Array(a) => a.iter().find_map(|x| source_value(x, path)),
        _ => None,
    }
}

/// `fields` / `docvalue_fields` of a vector field. Doc values are the decoded vector, as one value. `fields`
/// are the vector as the index holds it — or, where `_source` still has it (`in_source`: the index keeps
/// vectors there; a field that is not indexed always does), the value as it was written.
pub fn fetch(
    f: &FieldDef,
    spec: &VecSpec,
    src: &J,
    format: Option<&str>,
    doc_values: bool,
    in_source: bool,
    out: &mut Map<String, J>,
) -> EsResult<()> {
    if format.is_some() {
        return Err(EsError::illegal(format!(
            "error fetching [{0}]: Field [{0}] of type [dense_vector] doesn't support formats.",
            f.path
        )));
    }
    let Some(value) = source_value(src, &f.path).filter(|v| !v.is_null()) else {
        return Ok(());
    };
    if !doc_values && (in_source || spec.sim.is_none()) {
        out.insert(
            f.path.clone(),
            if value.is_array() {
                value.clone()
            } else {
                json!([value])
            },
        );
    } else if let Some(vec) = rehydrate(spec, value) {
        out.insert(f.path.clone(), if doc_values { json!([vec]) } else { vec });
    }
    Ok(())
}

/// Whether an index is set up to keep vectors in `_source` (`index.mapping.exclude_source_vectors: false`).
pub fn kept_in_source(settings: &crate::mapping::Settings) -> bool {
    let off = |v: &J| v == &J::Bool(false) || v.as_str() == Some("false");
    settings
        .raw
        .get("index.mapping.exclude_source_vectors")
        .is_some_and(off)
}

/// Visits the member holding the value of `path` in every object of `_source` that has one.
fn edit_source(v: &mut J, path: &str, edit: &mut dyn FnMut(&mut Map<String, J>, &str)) {
    match v {
        J::Object(o) => {
            if o.contains_key(path) {
                edit(o, path);
                return;
            }
            for i in crate::util::dots(path, o) {
                if let Some(inner) = o.get_mut(&path[..i]) {
                    edit_source(inner, &path[i + 1..], edit);
                }
            }
        }
        J::Array(a) => a.iter_mut().for_each(|x| edit_source(x, path, edit)),
        _ => {}
    }
}

/// `_source` of a document of an index with vector fields, the way Elasticsearch returns it: without the
/// vectors, unless the request asks for them (`exclude_vectors: false`, or an include pattern that names
/// the field) — then as they are read back from the index. `None` — the stored source is returned by the
/// ordinary rules (the index keeps vectors in `_source`, or has no vector field).
#[cold]
#[inline(never)]
pub fn hit_source(index: &Index, raw: &[u8], filter: &SourceFilter, exclude: Option<bool>) -> EsResult<Option<J>> {
    if matches!(filter, SourceFilter::None) {
        return Ok(None);
    }
    let mapping = index.mapping();
    let kept_in_source = mapping.vectors_in_source;
    if kept_in_source && exclude != Some(true) && mapping.semantic.is_empty() {
        return Ok(None);
    }
    // (without a `VecSpec`: a sparse vector)
    let fields: Vec<(&FieldDef, Option<&VecSpec>)> = mapping
        .fields
        .values()
        .filter(|f| f.alias_of.is_none() && !f.hidden)
        .filter_map(|f| match &f.ty {
            FType::DenseVector(spec) => Some((f, Some(spec))),
            _ if crate::sparse::is_sparse(f) => Some((f, None)),
            _ => None,
        })
        .collect();
    if fields.is_empty() && mapping.semantic.is_empty() {
        return Ok(None);
    }
    let mut src: J = crate::jsonin::from_slice(raw).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
    let includes = match filter {
        SourceFilter::Filter { includes, .. } => includes,
        _ => &crate::masks::Masks::default(),
    };
    if !mapping.semantic.is_empty() {
        let wanted = !exclude.unwrap_or(!kept_in_source) || includes.names(crate::semantic::KEY);
        crate::semantic::show(&mut src, wanted);
    }
    for (f, spec) in fields {
        let named = includes.names(&f.path);
        let strip = exclude.unwrap_or(!kept_in_source) && !named;
        // a vector that is not indexed, or of an index that keeps vectors, is in `_source` as written
        let as_written = kept_in_source || spec.is_some_and(|s| s.sim.is_none());
        edit_source(&mut src, &f.path, &mut |o, key| {
            let value = if strip || as_written {
                None
            } else {
                o.get(key).and_then(|v| match spec {
                    Some(spec) => rehydrate(spec, v),
                    None => crate::sparse::read_back(v),
                })
            };
            match value {
                Some(v) => o[key] = v,
                // (an explicit null of an indexed field leaves nothing behind in the index)
                None if strip || (!as_written && o.get(key).is_some_and(|v| v.is_null())) => {
                    o.shift_remove(key);
                }
                None => {}
            }
        });
    }
    Ok(crate::search::filter_source(&src, filter))
}

// ------------------------------------------------------------------ vectors outside `_source`

/// Marker of a vector left out of a stored `_source`: the JSON string `"\u0000v:COL"` in place of the value.
const SRC_MARK: &[u8] = b"\"\\u0000v:";

/// End of the JSON value starting at `at` (no validation beyond what finding its end needs).
fn value_end(b: &[u8], mut at: usize) -> Option<usize> {
    match *b.get(at)? {
        b'"' => {
            at += 1;
            loop {
                match *b.get(at)? {
                    b'\\' => at += 2,
                    b'"' => return Some(at + 1),
                    _ => at += 1,
                }
            }
        }
        b'{' | b'[' => {
            let mut depth = 0usize;
            loop {
                match *b.get(at)? {
                    b'"' => {
                        at = value_end(b, at)?;
                        continue;
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(at + 1);
                        }
                    }
                    _ => {}
                }
                at += 1;
            }
        }
        _ => {
            while at < b.len() && !matches!(b[at], b',' | b'}' | b']' | b' ' | b'\t' | b'\r' | b'\n') {
                at += 1;
            }
            Some(at)
        }
    }
}

fn skip_ws(b: &[u8], mut at: usize) -> usize {
    while at < b.len() && matches!(b[at], b' ' | b'\t' | b'\r' | b'\n') {
        at += 1;
    }
    at
}

/// The values of top-level members of a source object named in `keys`: (key index, value range).
fn top_members(b: &[u8], keys: &[&str]) -> Option<Vec<(usize, std::ops::Range<usize>)>> {
    let mut out = Vec::new();
    let mut at = skip_ws(b, 0);
    if b.get(at) != Some(&b'{') {
        return None;
    }
    at = skip_ws(b, at + 1);
    if b.get(at) == Some(&b'}') {
        return Some(out);
    }
    loop {
        let kend = value_end(b, at)?;
        let key = b.get(at + 1..kend - 1)?;
        at = skip_ws(b, kend);
        if b.get(at) != Some(&b':') {
            return None;
        }
        let vstart = skip_ws(b, at + 1);
        let vend = value_end(b, vstart)?;
        if let Some(i) = keys.iter().position(|k| k.as_bytes() == key) {
            out.push((i, vstart..vend));
        }
        at = skip_ws(b, vend);
        match b.get(at)? {
            b',' => at = skip_ws(b, at + 1),
            b'}' => return Some(out),
            _ => return None,
        }
    }
}

/// `_source` of documents as a segment stores it (`order` — the documents in row order): unless the index
/// keeps vectors in `_source` (`index.mapping.exclude_source_vectors: false`), the value of an indexed vector
/// field is replaced by a marker naming its column — the vector is in the vector file, and reads of `_source`
/// that need it put it back ([`restore_source`]) as the index holds it, which is also how Elasticsearch
/// returns it. Only top-level members are replaced (other sources are kept whole). `None` — no document
/// changes; otherwise per row the changed source, if any.
///
/// `nested`: the objects of a nested field, whose vectors stay in their sources. A text that looks like a marker is
/// written another way in every segment: one without vectors may be merged with one that has some.
pub fn stored_sources(
    index: &Index,
    docs: &[&crate::index::PendingDoc],
    order: &[usize],
    nested: bool,
) -> Option<Vec<Option<Vec<u8>>>> {
    let m = index.mapping();
    let kept = nested || m.vectors_in_source || !index.has_vectors.load(std::sync::atomic::Ordering::Relaxed);
    let fields: Vec<(u32, &str, Elem)> = m
        .fields
        .values()
        .filter(|_| !kept)
        .filter(|f| f.alias_of.is_none() && !f.path.contains('.'))
        .filter_map(|f| match &f.ty {
            FType::DenseVector(spec) if spec.sim.is_some() => Some((f.col, f.path.as_str(), spec.elem)),
            _ => None,
        })
        .collect();
    let keys: Vec<&str> = fields.iter().map(|f| f.1).collect();
    // (only what [`write_built`] writes to the vector file is left out)
    let vector_of = |i: usize, col: u32| {
        let of = docs[i].doc.vals.iter().filter(move |(c, _)| *c == col);
        of.filter_map(|(_, v)| if let Val::Vector(x) = v { Some(&**x) } else { None })
    };
    let widths: Vec<Option<usize>> = fields
        .iter()
        .map(|f| width_of(f.2, order.iter().filter_map(|&i| vector_of(i, f.0).next())))
        .collect();
    // (a text of the document that looks like a marker is written another way, with the same meaning)
    let mark = memchr::memmem::Finder::new(SRC_MARK);
    let mut any = false;
    let out: Vec<Option<Vec<u8>>> = order
        .iter()
        .map(|&i| {
            let d = docs[i];
            // (a `cosine` vector that was normalised stays: read back and read again it would not print the
            // same numbers)
            let has = |k: usize| {
                let (col, _, elem) = fields[k];
                vector_of(i, col).any(|x| {
                    let written = widths[k].is_some() && x.width(elem) == widths[k];
                    written && !matches!(x, VecVal::F32 { mag, .. } if *mag != 1.0)
                })
            };
            let mut plain: Option<Vec<u8>> = None;
            let mut last = 0;
            for at in mark.find_iter(&d.source) {
                let s = plain.get_or_insert_with(|| Vec::with_capacity(d.source.len() + 16));
                s.extend_from_slice(&d.source[last..at + SRC_MARK.len() - 2]);
                s.extend_from_slice(b"\\u0076:");
                last = at + SRC_MARK.len();
            }
            if let Some(s) = &mut plain {
                s.extend_from_slice(&d.source[last..]);
                any = true;
            }
            if !(0..fields.len()).any(has) {
                return plain;
            }
            let src = plain.as_deref().unwrap_or(&d.source);
            let Some(mut found) = top_members(src, &keys) else {
                return plain;
            };
            // a key given twice keeps its value (the vector of the document is the last one written)
            found.retain(|(k, _)| has(*k));
            let mut seen = Vec::new();
            if found.iter().any(|(k, _)| {
                let dup = seen.contains(k);
                seen.push(*k);
                dup
            }) || found.is_empty()
            {
                return plain;
            }
            let mut s = Vec::with_capacity(src.len());
            let mut last = 0;
            for (k, r) in found {
                s.extend_from_slice(&src[last..r.start]);
                s.extend_from_slice(SRC_MARK);
                s.extend_from_slice(fields[k].0.to_string().as_bytes());
                s.push(b'"');
                last = r.end;
            }
            s.extend_from_slice(&src[last..]);
            any = true;
            Some(s)
        })
        .collect();
    any.then_some(out)
}

/// A vector of a segment as `_source` shows it when read back from the index (see [`rehydrate`]).
fn vector_json(col: &VecCol, ord: usize) -> J {
    let w = col.width;
    let at = ord * w..(ord + 1) * w;
    J::Array(match &col.data {
        VecData::F32(v) => {
            let mag = col.mag(ord);
            v[at]
                .iter()
                .map(|x| f32_json(if mag == 1.0 { *x } else { x * mag }))
                .collect()
        }
        VecData::I8(v) => v[at].iter().map(|x| json!(*x)).collect(),
        VecData::Bits(v) => v[at].iter().map(|x| json!(*x as i8)).collect(),
    })
}

/// `_source` of a row with the vectors [`stored_sources`] left out put back; `None` — it has none left out.
pub fn restore_source(seg: &crate::index::Seg, row: u32, raw: &[u8]) -> EsResult<Option<Vec<u8>>> {
    let find = |from: usize| memchr::memmem::find(raw.get(from..)?, SRC_MARK).map(|p| p + from);
    let Some(mut at) = find(0) else { return Ok(None) };
    let mut out = Vec::with_capacity(raw.len() + 2048);
    let mut last = 0;
    loop {
        let digits = at + SRC_MARK.len();
        let end = raw[digits..]
            .iter()
            .position(|b| !b.is_ascii_digit())
            .map_or(raw.len(), |p| p + digits);
        let col: Option<u32> = std::str::from_utf8(&raw[digits..end]).ok().and_then(|d| d.parse().ok());
        if raw.get(end) == Some(&b'"') {
            if let Some(col) = col {
                let value = match seg.vector_col_cached(col) {
                    true => seg
                        .vector_col(col)?
                        .and_then(|c| c.ord(row).map(|o| vector_json(&c, o))),
                    // (for one document the others are not read)
                    false => seg.vector_of(col, row)?.map(|c| vector_json(&c, 0)),
                };
                out.extend_from_slice(&raw[last..at]);
                let value = value.ok_or_else(|| {
                    let why = format!("the vector of row [{row}] is not in the segment");
                    EsError::new(500, "corrupt_index_exception", why)
                })?;
                serde_json::to_writer(&mut out, &value).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
                last = end + 1;
            }
        }
        match find(end) {
            Some(next) => at = next,
            None => break,
        }
    }
    out.extend_from_slice(&raw[last..]);
    Ok(Some(out))
}

/// Whether a hit's `_source` shows some vector field ([`hit_source`] keeps or reads it back rather than
/// leaving it out).
pub fn source_wants_vectors(index: &Index, filter: &SourceFilter, exclude: Option<bool>) -> bool {
    if matches!(filter, SourceFilter::None) {
        return false;
    }
    if exclude == Some(false) {
        return true;
    }
    let includes = match filter {
        SourceFilter::Filter { includes, .. } => includes,
        _ => &crate::masks::Masks::default(),
    };
    if includes.is_empty() {
        return false;
    }
    let mapping = index.mapping();
    if !mapping.semantic.is_empty() && includes.names(crate::semantic::KEY) {
        return true;
    }
    mapping
        .fields
        .values()
        .any(|f| (matches!(f.ty, FType::DenseVector(_)) || crate::sparse::is_sparse(f)) && includes.names(&f.path))
}

// ------------------------------------------------------------------ segment storage

/// Where the vectors of one field are in the `.vec` file of a segment.
#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, PartialEq)]
pub struct VecDir {
    pub col: u32,
    pub elem: Elem,
    /// stored elements per vector
    pub width: u32,
    /// vectors in the segment
    pub count: u32,
    /// every row has a vector: the list of rows is not stored
    pub dense: bool,
    /// the lengths of normalised vectors are stored
    pub mags: bool,
    pub off: u64,
    pub len: u64,
}

pub enum VecData {
    F32(Vec<f32>),
    I8(Vec<i8>),
    Bits(Vec<u8>),
}

/// The vectors of one field of a segment, decoded: one contiguous array, `width` elements per vector, in
/// row order.
pub struct VecCol {
    pub width: usize,
    pub count: usize,
    pub data: VecData,
    /// the row of each vector, ascending; `None` — vector `i` belongs to row `i`
    rows: Option<Vec<u32>>,
    /// length of each vector before normalisation; `None` — vectors are stored as given
    mags: Option<Vec<f32>>,
}

impl VecCol {
    /// Position of the vector of a row.
    #[inline]
    pub fn ord(&self, row: u32) -> Option<usize> {
        match &self.rows {
            None => ((row as usize) < self.count).then_some(row as usize),
            Some(r) => r.binary_search(&row).ok(),
        }
    }

    #[inline]
    fn row(&self, ord: usize) -> u32 {
        match &self.rows {
            None => ord as u32,
            Some(r) => r[ord],
        }
    }

    #[inline]
    fn mag(&self, ord: usize) -> f32 {
        self.mags.as_ref().map_or(1.0, |m| m[ord])
    }

    /// The vectors as they were before they were written, for a graph of them.
    fn into_buf(self, d: &VecDir) -> FieldBuf {
        let mut buf = FieldBuf::new(d.col, d.elem, self.width);
        buf.rows = self.rows.unwrap_or_else(|| (0..self.count as u32).collect());
        buf.mags = self.mags.unwrap_or_default();
        match self.data {
            VecData::F32(v) => buf.floats = v,
            VecData::I8(v) => buf.bytes = v.into_iter().map(|x| x as u8).collect(),
            VecData::Bits(v) => buf.bytes = v,
        }
        buf
    }

    /// Memory the column occupies (its weight in the cache).
    pub fn bytes(&self) -> usize {
        let data = match &self.data {
            VecData::F32(v) => v.len() * 4,
            VecData::I8(v) => v.len(),
            VecData::Bits(v) => v.len(),
        };
        data + self.rows.as_ref().map_or(0, |r| r.len() * 4) + self.mags.as_ref().map_or(0, |m| m.len() * 4) + 64
    }
}

/// The vectors of one field on their way into a `.vec` file.
struct FieldBuf {
    col: u32,
    elem: Elem,
    width: usize,
    rows: Vec<u32>,
    mags: Vec<f32>,
    floats: Vec<f32>,
    bytes: Vec<u8>,
}

impl FieldBuf {
    fn new(col: u32, elem: Elem, width: usize) -> FieldBuf {
        FieldBuf {
            col,
            elem,
            width,
            rows: Vec::new(),
            mags: Vec::new(),
            floats: Vec::new(),
            bytes: Vec::new(),
        }
    }

    fn push(&mut self, row: u32, v: &VecVal) {
        match v {
            VecVal::F32 { v, mag } if self.elem == Elem::Float && v.len() == self.width => {
                self.floats.extend_from_slice(v);
                self.mags.push(*mag);
            }
            VecVal::Bytes(b) if self.elem != Elem::Float && b.len() == self.width => self.bytes.extend_from_slice(b),
            // a value of another shape than the field's (cannot be indexed) has no place in the array
            _ => return,
        }
        self.rows.push(row);
    }
}

/// Writes `.vec` files: the fields one after another, the directory is returned for the segment meta.
struct VecWriter<'a> {
    storage: &'a dyn Storage,
    path: String,
    graphs_path: String,
    w: Option<Box<dyn rdb_format::storage::StorageWrite>>,
    pos: u64,
    dirs: Vec<VecDir>,
    /// the checksum of each of `dirs`
    sums: Vec<u32>,
    /// encoded graphs by column, written to `{base}.vgr`
    graphs: Vec<(u32, Vec<u8>)>,
}

impl<'a> VecWriter<'a> {
    fn new(storage: &'a dyn Storage, base: &str) -> VecWriter<'a> {
        VecWriter {
            storage,
            path: format!("{base}vec"),
            graphs_path: format!("{base}vgr"),
            w: None,
            pos: 0,
            dirs: Vec::new(),
            sums: Vec::new(),
            graphs: Vec::new(),
        }
    }

    fn add(&mut self, buf: &FieldBuf, seg_rows: usize) -> EsResult<()> {
        if buf.rows.is_empty() {
            return Ok(());
        }
        if self.w.is_none() {
            self.w = Some(self.storage.create(&self.path)?);
        }
        let Some(w) = self.w.as_mut() else { return Ok(()) };
        let dense = buf.rows.len() == seg_rows;
        let mags = buf.mags.iter().any(|m| *m != 1.0);
        let off = self.pos;
        // little-endian sections, converted through a bounded buffer
        let mut chunk: Vec<u8> = Vec::with_capacity(1 << 16);
        let mut sum = crc32fast::Hasher::new();
        let mut put = |bytes: &mut dyn Iterator<Item = [u8; 4]>, pos: &mut u64| -> EsResult<()> {
            for b in bytes {
                chunk.extend_from_slice(&b);
                if chunk.len() >= 1 << 16 {
                    sum.update(&chunk);
                    w.write_all(&chunk)?;
                    *pos += chunk.len() as u64;
                    chunk.clear();
                }
            }
            sum.update(&chunk);
            w.write_all(&chunk)?;
            *pos += chunk.len() as u64;
            chunk.clear();
            Ok(())
        };
        if !dense {
            put(&mut buf.rows.iter().map(|r| r.to_le_bytes()), &mut self.pos)?;
        }
        if mags {
            put(&mut buf.mags.iter().map(|m| m.to_le_bytes()), &mut self.pos)?;
        }
        put(&mut buf.floats.iter().map(|x| x.to_le_bytes()), &mut self.pos)?;
        sum.update(&buf.bytes);
        w.write_all(&buf.bytes)?;
        self.pos += buf.bytes.len() as u64;
        self.sums.push(sum.finalize());
        self.dirs.push(VecDir {
            col: buf.col,
            elem: buf.elem,
            width: buf.width as u32,
            count: buf.rows.len() as u32,
            dense,
            mags,
            off,
            len: self.pos - off,
        });
        Ok(())
    }

    /// Builds the graph of a field just added (fields without a graph type, or with few vectors, have none).
    fn add_graph(&mut self, buf: &FieldBuf, params: Option<hnsw::Params>, sim: Option<Sim>, threads: usize) {
        if let Some(bytes) = graph_bytes(buf, params, sim, threads) {
            self.graphs.push((buf.col, bytes));
        }
    }

    fn finish(self) -> EsResult<Vec<VecDir>> {
        if let Some(mut w) = self.w {
            // (after all that the directory tells of: older files end there)
            for (d, sum) in self.dirs.iter().zip(&self.sums) {
                w.write_all(&d.off.to_le_bytes())?;
                w.write_all(&sum.to_le_bytes())?;
            }
            w.write_all(&(self.dirs.len() as u32).to_le_bytes())?;
            w.write_all(SUMS)?;
            w.finish()?;
        }
        if !self.graphs.is_empty() {
            let graphs: Vec<(u32, &[u8])> = self.graphs.iter().map(|(c, g)| (*c, &g[..])).collect();
            write_graphs(self.storage, &self.graphs_path, &graphs)?;
        }
        Ok(self.dirs)
    }
}

/// The encoded graph of a field (`None` — no graph type, or few vectors): the scale of the int8 form of float
/// vectors (0 for others), then the graph.
fn graph_bytes(buf: &FieldBuf, params: Option<hnsw::Params>, sim: Option<Sim>, threads: usize) -> Option<Vec<u8>> {
    graph_built(buf, params, sim, threads).map(|(bytes, _)| bytes)
}

/// [`graph_bytes`] with the int8 form of float vectors the graph was built on: (scale, values).
#[allow(clippy::type_complexity)]
fn graph_built(
    buf: &FieldBuf,
    params: Option<hnsw::Params>,
    sim: Option<Sim>,
    threads: usize,
) -> Option<(Vec<u8>, Option<(f32, Vec<i8>)>)> {
    let (Some(params), Some(sim)) = (params, sim) else {
        return None;
    };
    // (without a graph all vectors are looked at)
    if buf.rows.len() < GRAPH_MIN || !hnsw::fits(buf.rows.len(), params.m) {
        return None;
    }
    // (asked for before the work, which takes minutes: all of the links, and the int8 form)
    let links = buf.rows.len().saturating_mul(200 * params.m.max(16) / 16);
    let small = if buf.elem == Elem::Bit {
        0
    } else {
        buf.rows.len() * buf.width
    };
    crate::memgov::take(links.saturating_add(small), "<vector_graph>");
    let (i8s, scale, sim) = match buf.elem {
        // (a graph of the floats themselves has the scale 0)
        Elem::Float if buf.width < QUANT_WIDTH => (Vec::new(), 0.0, quantized_sim(sim)),
        // float vectors: the graph is built and searched on their int8 form
        Elem::Float => {
            let (scale, q) = quantize(&buf.floats, buf.width);
            (q, scale, quantized_sim(sim))
        }
        Elem::Byte => (buf.bytes.iter().map(|b| *b as i8).collect(), 0.0, sim),
        Elem::Bit => (Vec::new(), 0.0, sim),
    };
    let data = match buf.elem {
        Elem::Bit => SpaceData::Bits(&buf.bytes),
        Elem::Float if buf.width < QUANT_WIDTH => SpaceData::F32(&buf.floats),
        _ => SpaceData::I8(&i8s),
    };
    let space = FieldSpace::new(data, buf.width, buf.rows.len(), sim);
    let graph = hnsw::build(&space, params, threads);
    let mut bytes = scale.to_le_bytes().to_vec();
    graph.encode(&mut bytes);
    let quant = (buf.elem == Elem::Float && buf.width >= QUANT_WIDTH).then_some((scale, i8s));
    Some((bytes, quant))
}

impl FieldBuf {
    /// Makes room for `n` vectors.
    fn reserve(&mut self, n: usize) {
        self.rows.reserve_exact(n);
        match self.elem {
            Elem::Float => {
                self.floats.reserve_exact(n * self.width);
                self.mags.reserve_exact(n);
            }
            _ => self.bytes.reserve_exact(n * self.width),
        }
    }
}

/// The vectors of a field that is to have a graph.
enum Source {
    /// as they were written with the segment
    Buf(FieldBuf),
    /// to be read from the file of the segment
    File(VecDir),
}

/// The graphs of a segment, built after it.
struct GraphJob {
    storage: Arc<dyn Storage>,
    base: String,
    fields: Vec<(Source, Option<hnsw::Params>, Option<Sim>)>,
    /// of [`VECTORS_HELD`]
    held: usize,
}

/// Bytes of vectors in the jobs of [`GRAPH_JOBS`].
static VECTORS_HELD: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl Drop for GraphJob {
    fn drop(&mut self) {
        VECTORS_HELD.fetch_sub(self.held, std::sync::atomic::Ordering::Relaxed);
    }
}

impl GraphJob {
    /// (the same path is there in the storage of every server in the process)
    fn key(&self) -> (usize, String) {
        (Arc::as_ptr(&self.storage).cast::<()>() as usize, self.base.clone())
    }

    fn vectors_held(&self) -> usize {
        let of = |s: &Source| match s {
            Source::Buf(b) => b.floats.len() * 4 + b.bytes.len() + (b.rows.len() + b.mags.len()) * 4,
            Source::File(_) => 0,
        };
        self.fields.iter().map(|(s, ..)| of(s)).sum()
    }

    /// Keeps where the vectors are, and not the vectors.
    fn without_vectors(&mut self, dirs: &[VecDir]) {
        VECTORS_HELD.fetch_sub(std::mem::take(&mut self.held), std::sync::atomic::Ordering::Relaxed);
        for (source, ..) in &mut self.fields {
            if let Source::Buf(b) = source {
                if let Some(d) = dirs.iter().find(|d| d.col == b.col) {
                    *source = Source::File(d.clone());
                }
            }
        }
    }
}

/// The jobs that are queued, being built, or wait for memory: a segment has one.
static GRAPHS_KNOWN: Mutex<BTreeSet<(usize, String)>> = Mutex::new(BTreeSet::new());

/// How long after it was refused for want of memory a graph is tried again.
const GRAPH_AGAIN: Duration = Duration::from_secs(20);

fn queue_graphs(job: GraphJob, dirs: Vec<VecDir>) {
    let known = || GRAPHS_KNOWN.lock().unwrap_or_else(|p| p.into_inner());
    let key = job.key();
    if !known().insert(key.clone()) {
        return;
    }
    GRAPHS_PENDING.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let sent = GRAPH_JOBS.lock().is_ok_and(|tx| tx.send((job, dirs)).is_ok());
    if !sent {
        GRAPHS_PENDING.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        known().remove(&key);
    }
}

/// Queues the graphs a segment that is opened should have and has not: the server ended before they were built.
pub fn queue_missing(seg: &crate::index::Seg, mapping: &crate::mapping::Mapping) {
    let fields: Vec<_> = seg
        .vectors
        .iter()
        .filter(|d| graph_expected(d))
        .filter_map(|d| {
            let def = mapping.fields.values().find(|f| f.col == d.col)?;
            let FType::DenseVector(spec) = &def.ty else { return None };
            Some((Source::File(d.clone()), Some(graph_params(def)?), Some(spec.sim?)))
        })
        .collect();
    let base = seg.vec_base();
    // (one that cannot be looked for is not missing)
    if fields.is_empty() || seg.storage().exists(&format!("{base}vgr")).unwrap_or(true) {
        return;
    }
    let job = GraphJob {
        storage: seg.storage().clone(),
        base,
        fields,
        held: 0,
    };
    queue_graphs(job, seg.vectors.clone());
}

/// Graphs of flushed segments are built by one background thread, oldest first, and appear as `{base}.vgr`
/// when done: a flush (and a refresh waiting for it) does not wait for them, and until then the segment is
/// scanned exactly. A segment merged away in the meantime is skipped (its vector file is gone). One that is refused for
/// want of memory is tried again later.
static GRAPH_JOBS: rdb_common::sync::LazyLock<Mutex<rdb_common::sync::mpsc::Sender<(GraphJob, Vec<VecDir>)>>> =
    rdb_common::sync::LazyLock::new(|| {
        let (tx, rx) = rdb_common::sync::mpsc::channel::<(GraphJob, Vec<VecDir>)>();
        let _ = rdb_common::thread::Builder::new()
            .name("vector-graphs".into())
            .spawn(move || {
                let mut again: std::collections::VecDeque<(Instant, GraphJob, usize)> = Default::default();
                loop {
                    let wait = again.front().map(|(at, ..)| at.saturating_duration_since(Instant::now()));
                    let server = || SERVERS.load(std::sync::atomic::Ordering::SeqCst);
                    let (mut job, dirs, of) = match rx.recv_timeout(wait.unwrap_or(Duration::from_secs(3600))) {
                        Ok((job, dirs)) => (job, Some(dirs), server()),
                        Err(rdb_common::sync::mpsc::RecvTimeoutError::Disconnected) => return,
                        Err(_) => match again.pop_front() {
                            Some((_, job, of)) => {
                                // (counted before the look at the server: that waits for those that are counted)
                                GRAPHS_PENDING.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                let gone = of != server();
                                if gone || crate::memgov::GOV.writes_wait() {
                                    match gone {
                                        true => {
                                            GRAPHS_KNOWN
                                                .lock()
                                                .unwrap_or_else(|p| p.into_inner())
                                                .remove(&job.key());
                                        }
                                        false => again.push_back((Instant::now() + GRAPH_AGAIN, job, of)),
                                    }
                                    GRAPHS_PENDING.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                                    continue;
                                }
                                (job, None, of)
                            }
                            None => continue,
                        },
                    };
                    // while kNN searches run, graphs of new segments are built behind them (the searches scan those
                    // segments meanwhile); otherwise (a load) at the thread's own class, keeping pace with the writes
                    hnsw::set_utility_qos(searched_lately());
                    let work = || {
                        // (a graph may take minutes: not once its segment was merged or its index deleted)
                        let (storage, vec) = (job.storage.clone(), format!("{}vec", job.base));
                        let wanted = move || storage.exists(&vec).unwrap_or(true);
                        let wanted: std::sync::Arc<dyn Fn() -> bool + Send + Sync> = std::sync::Arc::new(wanted);
                        crate::memgov::job(|| hnsw::while_wanted(wanted.clone(), || build_later(&job)))
                    };
                    // (one segment that cannot be built does not keep the others from it)
                    let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(work))
                        .unwrap_or_else(|_| Err(EsError::new(500, "exception", "the build of the graph panicked")));
                    let gone = !job.storage.exists(&format!("{}vec", job.base)).unwrap_or(true);
                    match built.or_else(|e| if gone { Ok(()) } else { Err(e) }) {
                        // (without the memory for it the segment is scanned meanwhile)
                        Err(e) => {
                            let _ = job.storage.delete(&format!("{}vgr.tmp", job.base));
                            if let Some(dirs) = &dirs {
                                rdb_common::log!(rdb_common::log::Module::Core, rdb_common::log::Level::Warn, "a segment has no graph of its vectors yet"; segment = job.base.as_str(), error = e.reason.as_str());
                                job.without_vectors(dirs);
                            }
                            again.push_back((Instant::now() + GRAPH_AGAIN, job, of));
                        }
                        Ok(()) => {
                            GRAPHS_KNOWN
                                .lock()
                                .unwrap_or_else(|p| p.into_inner())
                                .remove(&job.key());
                        }
                    }
                    // (those that wait for memory hold nothing up)
                    GRAPHS_PENDING.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                }
            });
        Mutex::new(tx)
    });

/// Segments whose graphs are queued or being built.
static GRAPHS_PENDING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The number of new segments whose vector graphs are not built yet (see [`GRAPH_JOBS`]).
pub fn graphs_pending() -> usize {
    GRAPHS_PENDING.load(std::sync::atomic::Ordering::Relaxed)
}

/// One job of [`GRAPH_JOBS`].
fn build_later(job: &GraphJob) -> EsResult<()> {
    let (storage, base) = (&*job.storage, job.base.as_str());
    let vec = format!("{base}vec");
    // (the graph is there where only what comes after it was refused)
    if !storage.exists(&vec)? || storage.exists(&format!("{base}vgr"))? {
        return Ok(());
    }
    let one = |buf: &FieldBuf, params: &Option<hnsw::Params>, sim: &Option<Sim>| {
        graph_built(buf, *params, *sim, FLUSH_THREADS).map(|(g, q)| (buf.col, g, q))
    };
    let mut built: Vec<(u32, Vec<u8>, Option<(f32, Vec<i8>)>)> = Vec::new();
    for (source, params, sim) in &job.fields {
        match source {
            Source::Buf(buf) => built.extend(one(buf, params, sim)),
            Source::File(d) => match read_col(storage, base, d) {
                Ok(c) => built.extend(one(&c.into_buf(d), params, sim)),
                // (a search tells of it, and it will not get better)
                Err(e) if e.typ == "corrupt_index_exception" => return Ok(()),
                Err(e) => return Err(e),
            },
        }
    }
    if built.is_empty() {
        return Ok(());
    }
    let graphs: Vec<(u32, &[u8])> = built.iter().map(|(col, g, _)| (*col, &g[..])).collect();
    let (tmp, path) = (format!("{base}vgr.tmp"), format!("{base}vgr"));
    let written = write_graphs(storage, &tmp, &graphs).and_then(|()| Ok(storage.rename(&tmp, &path)?));
    if let Err(e) = written {
        let _ = storage.delete(&tmp);
        return Err(e);
    }
    drop(graphs);
    // (the segment went while its graph was built: the file goes too)
    if !storage.exists(&vec).unwrap_or(true) {
        let _ = storage.delete(&path);
        return Ok(());
    }
    // the graphs as a search reads them from the file, and the int8 form they were built on, are handed to the
    // segment's first search (which would otherwise decode the file and quantise the vectors again)
    if !searched_lately() {
        return Ok(());
    }
    // (without the memory for it that search reads the file)
    let _ = crate::memgov::guarded(|| {
        for (col, bytes, quant) in built {
            if let Some(graph) = bytes.get(4..).and_then(hnsw::Graph::decode) {
                stage_fresh(
                    base,
                    col,
                    VecGraph {
                        graph: Some(graph),
                        quant,
                    },
                );
            }
        }
        Ok(())
    });
    Ok(())
}

/// Counts the servers this process has had: the jobs that wait for memory are of one of them.
static SERVERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// The server closes: a graph that waits for memory is not built behind it. (The next start builds it.)
pub fn forget_waiting() {
    SERVERS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

/// Graphs of flushed segments just built, with their int8 forms, waiting for the first search of their
/// segment (see [`take_fresh`]): (base path, column, graph). A few only, the oldest go first; an entry of a
/// segment merged away before any search is dropped with the next one.
static FRESH: Mutex<Vec<(String, u32, VecGraph)>> = Mutex::new(Vec::new());

fn stage_fresh(base: &str, col: u32, g: VecGraph) {
    if !searched_lately() {
        return;
    }
    let Ok(mut fresh) = FRESH.lock() else { return };
    fresh.push((base.to_string(), col, g));
    let mut total: usize = fresh.iter().map(|e| e.2.bytes()).sum();
    // (128 MB at most, less with little memory)
    while total > crate::memgov::sizes().fresh_graphs && !fresh.is_empty() {
        total -= fresh.remove(0).2.bytes();
    }
}

/// The graph of a segment's column built after its flush, if it still waits in memory (taken out: the caller
/// caches it).
pub fn take_fresh(base: &str, col: u32) -> Option<VecGraph> {
    let mut fresh = FRESH.lock().ok()?;
    let at = fresh.iter().position(|e| e.0 == base && e.1 == col)?;
    Some(fresh.remove(at).2)
}

/// Drops the waiting graphs of a segment that goes away.
pub fn drop_fresh(base: &str) {
    if let Ok(mut fresh) = FRESH.lock() {
        fresh.retain(|e| e.0 != base);
    }
}

/// Drops all waiting graphs (the server they belong to is closed).
pub fn clear_fresh() {
    if let Ok(mut fresh) = FRESH.lock() {
        fresh.clear();
    }
}

/// When the last kNN search ran (seconds since the epoch).
static LAST_KNN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Whether kNN searches ran in the last five minutes: only then are new segments' vectors and graphs held
/// in memory ahead of a search ([`warm`], [`stage_fresh`]); an index that is only written to (a load) does
/// not fill the cache with them.
fn searched_lately() -> bool {
    now_secs() < LAST_KNN.load(std::sync::atomic::Ordering::Relaxed) + 300
}

/// Reads the vectors and graphs of a segment into the structure cache ahead of its first search: a merged
/// segment is warmed before its merge counts as finished, so that no search pays the read (hundreds of
/// milliseconds for a segment of a million vectors). Only while kNN searches run (see [`searched_lately`]).
/// Errors are left to the search that meets them.
pub fn warm(seg: &crate::index::Seg) {
    if !searched_lately() {
        return;
    }
    for d in &seg.vectors {
        if graph_expected(d) {
            let _ = seg.vector_graph(d.col);
        }
    }
    seg.nested.iter().for_each(|t| warm(&t.seg));
}

/// Whether a field of a segment is to have a graph (one may still be on its way, see [`GRAPH_JOBS`]).
pub fn graph_expected(d: &VecDir) -> bool {
    d.count as usize >= GRAPH_MIN
}

/// Writes the vectors of a segment built from documents. `fields` — per vector field its column, element
/// type and the values of the rows.
pub fn write_built(
    storage: &Arc<dyn Storage>,
    base: &str,
    rows: usize,
    fields: &[(&FieldDef, &Vec<Option<&Val>>)],
) -> EsResult<Vec<VecDir>> {
    let mut w = VecWriter::new(&**storage, base);
    let mut later = Vec::new();
    for (def, vals) in fields {
        let FType::DenseVector(spec) = &def.ty else { continue };
        // (that of the first vector stands in for dimensions the mapping copy does not have yet)
        let vectors = vals.iter().flatten().filter_map(|v| match v {
            Val::Vector(x) => Some(&**x),
            _ => None,
        });
        let Some(width) = width_of(spec.elem, vectors) else {
            continue;
        };
        let mut buf = FieldBuf::new(def.col, spec.elem, width);
        for (row, v) in vals.iter().enumerate() {
            if let Some(Val::Vector(x)) = v {
                buf.push(row as u32, x);
            }
        }
        w.add(&buf, rows)?;
        let params = graph_params(def);
        if params.is_some() && buf.rows.len() >= GRAPH_MIN {
            later.push((Source::Buf(buf), params, spec.sim));
        }
    }
    let dirs = w.finish()?;
    if !later.is_empty() {
        let mut job = GraphJob {
            storage: storage.clone(),
            base: base.to_string(),
            fields: later,
            held: 0,
        };
        // (the writes go on faster than graphs are built: what waits long is read from the file again)
        let held = job.vectors_held();
        if VECTORS_HELD.load(std::sync::atomic::Ordering::Relaxed) + held > crate::memgov::sizes().fresh_graphs {
            job.without_vectors(&dirs);
        } else {
            VECTORS_HELD.fetch_add(held, std::sync::atomic::Ordering::Relaxed);
            job.held = held;
        }
        queue_graphs(job, dirs.clone());
    }
    Ok(dirs)
}

/// Writes the vectors of a merged segment: `rows` — (input segment, row) of every row of the new one.
pub fn write_merged(
    storage: &dyn Storage,
    base: &str,
    segs: &[SegState],
    rows: &[(u32, u32)],
    defs: &[&FieldDef],
) -> EsResult<Vec<VecDir>> {
    let mut w = VecWriter::new(storage, base);
    for def in defs {
        let col = def.col;
        // one field at a time: the inputs of a field are in memory only while it is written
        let inputs: Vec<Option<Arc<VecCol>>> = segs
            .iter()
            .map(|st| st.seg.vector_col_uncached(col))
            .collect::<EsResult<_>>()?;
        let Some(first) = inputs.iter().flatten().next() else {
            continue;
        };
        let elem = match &first.data {
            VecData::F32(_) => Elem::Float,
            VecData::I8(_) => Elem::Byte,
            VecData::Bits(_) => Elem::Bit,
        };
        let width = first.width;
        let mut buf = FieldBuf::new(col, elem, width);
        // (as much as there will be: a buffer that grows takes up to twice that, and a third time while it is copied)
        let there = |&&(si, r): &&(u32, u32)| inputs[si as usize].as_ref().is_some_and(|c| c.ord(r).is_some());
        buf.reserve(rows.iter().filter(there).count());
        for (row, &(si, r)) in rows.iter().enumerate() {
            let Some(c) = &inputs[si as usize] else { continue };
            let Some(ord) = c.ord(r) else { continue };
            if c.width != width {
                // (their `_source` has a mark in the place of the vector: to go on would lose it for good)
                return Err(EsError::new(
                    500,
                    "corrupt_index_exception",
                    format!(
                        "segments with vectors of [{}] and [{width}] values for [{}]",
                        c.width, def.path
                    ),
                ));
            }
            let at = ord * width..(ord + 1) * width;
            match &c.data {
                VecData::F32(v) => {
                    buf.floats.extend_from_slice(&v[at]);
                    buf.mags.push(c.mag(ord));
                }
                VecData::I8(v) => buf.bytes.extend(v[at].iter().map(|x| *x as u8)),
                VecData::Bits(v) => buf.bytes.extend_from_slice(&v[at]),
            }
            buf.rows.push(row as u32);
        }
        w.add(&buf, rows.len())?;
        let sim = match &def.ty {
            FType::DenseVector(spec) => spec.sim,
            _ => None,
        };
        w.add_graph(&buf, graph_params(def), sim, MERGE_THREADS);
    }
    w.finish()
}

/// What a file of vectors with checksums ends with.
const SUMS: &[u8; 8] = b"rdbvsum1";

/// The checksum of the vectors at `off` of a file; `None`: it was written before there were any.
fn sum_of(file: &[u8], off: u64) -> Option<u32> {
    let rest = file.strip_suffix(SUMS)?;
    let (rest, n) = rest.split_last_chunk::<4>()?;
    let from = rest
        .len()
        .checked_sub((u32::from_le_bytes(*n) as usize).checked_mul(12)?)?;
    let one = rest[from..].chunks_exact(12).find(|c| c[..8] == off.to_le_bytes())?;
    Some(u32::from_le_bytes([one[8], one[9], one[10], one[11]]))
}

/// The vector of one row, alone in a column; `None`: the row has none.
pub fn read_one(storage: &dyn Storage, base: &str, d: &VecDir, row: u32) -> EsResult<Option<VecCol>> {
    let corrupt = || EsError::new(500, "corrupt_index_exception", format!("vector file [{base}vec]"));
    let file = storage.map(&format!("{base}vec"))?;
    let (off, len) = (usize::try_from(d.off), usize::try_from(d.len));
    let raw = off
        .ok()
        .zip(len.ok())
        .and_then(|(off, len)| file.bytes().get(off..off.checked_add(len)?));
    let raw = raw.ok_or_else(corrupt)?;
    let (count, width) = (d.count as usize, d.width as usize);
    let elem = if d.elem == Elem::Float { 4 } else { 1 };
    let rows = if d.dense { 0 } else { count * 4 };
    let mags = if d.mags { count * 4 } else { 0 };
    if raw.len() != rows + mags + count * width * elem {
        return Err(corrupt());
    }
    let word = |at: usize| [raw[at], raw[at + 1], raw[at + 2], raw[at + 3]];
    let ord = match d.dense {
        true => (row as usize) < count,
        false => count > 0,
    };
    if !ord {
        return Ok(None);
    }
    let ord = match d.dense {
        true => row as usize,
        false => {
            let (mut lo, mut hi) = (0, count);
            while lo < hi {
                let mid = (lo + hi) / 2;
                match u32::from_le_bytes(word(mid * 4)) < row {
                    true => lo = mid + 1,
                    false => hi = mid,
                }
            }
            if lo == count || u32::from_le_bytes(word(lo * 4)) != row {
                return Ok(None);
            }
            lo
        }
    };
    let at = rows + mags + ord * width * elem;
    let raw_one = &raw[at..at + width * elem];
    let data = match d.elem {
        Elem::Float => {
            let words = raw_one.chunks_exact(4).map(|b| [b[0], b[1], b[2], b[3]]);
            VecData::F32(words.map(f32::from_le_bytes).collect())
        }
        Elem::Byte => VecData::I8(raw_one.iter().map(|b| *b as i8).collect()),
        Elem::Bit => VecData::Bits(raw_one.to_vec()),
    };
    Ok(Some(VecCol {
        width,
        count: 1,
        data,
        rows: None,
        mags: d.mags.then(|| vec![f32::from_le_bytes(word(rows + ord * 4))]),
    }))
}

/// Reads the vectors of one field of a segment.
pub fn read_col(storage: &dyn Storage, base: &str, d: &VecDir) -> EsResult<VecCol> {
    let corrupt = || EsError::new(500, "corrupt_index_exception", format!("vector file [{base}vec]"));
    // (read through a mapping of the file: the vectors are decoded straight from it, without a second copy of
    // their bytes on the heap next to the decoded ones)
    let file = storage.map(&format!("{base}vec"))?;
    let raw = usize::try_from(d.off)
        .ok()
        .zip(usize::try_from(d.len).ok())
        .and_then(|(off, len)| file.bytes().get(off..off.checked_add(len)?))
        .ok_or_else(corrupt)?;
    // (there is no other copy of them: `_source` has a mark in their place)
    if sum_of(file.bytes(), d.off).is_some_and(|sum| sum != crc32fast::hash(raw)) {
        return Err(corrupt());
    }
    let (count, width) = (d.count as usize, d.width as usize);
    let elem_bytes = if d.elem == Elem::Float { 4 } else { 1 };
    let head = (if d.dense { 0 } else { count * 4 }) + (if d.mags { count * 4 } else { 0 });
    if raw.len() != head + count * width * elem_bytes {
        return Err(corrupt());
    }
    let mut at = 0usize;
    let mut words = |n: usize| {
        let part = &raw[at..at + n * 4];
        at += n * 4;
        part.chunks_exact(4).map(|b| [b[0], b[1], b[2], b[3]])
    };
    let rows = (!d.dense).then(|| words(count).map(u32::from_le_bytes).collect::<Vec<u32>>());
    let mags = d
        .mags
        .then(|| words(count).map(f32::from_le_bytes).collect::<Vec<f32>>());
    let data = match d.elem {
        Elem::Float => VecData::F32(words(count * width).map(f32::from_le_bytes).collect()),
        Elem::Byte => VecData::I8(raw[head..].iter().map(|b| *b as i8).collect()),
        Elem::Bit => VecData::Bits(raw[head..].to_vec()),
    };
    Ok(VecCol {
        width,
        count,
        data,
        rows,
        mags,
    })
}

// ------------------------------------------------------------------ graphs

/// About the bytes the links of a vector take while the graph of the field is built.
pub fn link_bytes(def: Option<&FieldDef>) -> u64 {
    // (200 with the 16 links there are if nothing is said)
    def.and_then(graph_params)
        .map_or(200, |p| 200 * p.m.max(16) as u64 / 16)
}

/// Graph parameters of a field, `None` — the field gets no graph (not indexed, or a `flat` type).
fn graph_params(def: &FieldDef) -> Option<hnsw::Params> {
    let FType::DenseVector(spec) = &def.ty else { return None };
    if spec.flat || spec.sim.is_none() {
        return None;
    }
    let o = def.extra.get("index_options");
    let get = |k: &str, d: usize| {
        o.and_then(|o| o.get(k))
            .and_then(|v| v.as_u64())
            .map_or(d, |v| v as usize)
    };
    Some(hnsw::Params {
        m: get("m", 16).clamp(2, 512),
        ef_construction: get("ef_construction", 100).clamp(1, 3200),
    })
}

/// The stored vectors of a field as a graph sees them (float vectors in their int8 form, see [`QUANT_WIDTH`]).
enum SpaceData<'a> {
    F32(&'a [f32]),
    I8(&'a [i8]),
    Bits(&'a [u8]),
}

/// The similarity of a field between its stored vectors, in a form that orders like the `_score` (larger —
/// closer): dot products, negated distances.
struct FieldSpace<'a> {
    data: SpaceData<'a>,
    width: usize,
    count: usize,
    sim: Sim,
    /// squared lengths of byte vectors (`cosine`)
    norms: Vec<f32>,
}

impl<'a> FieldSpace<'a> {
    fn new(data: SpaceData<'a>, width: usize, count: usize, sim: Sim) -> FieldSpace<'a> {
        let norms = match (&data, sim) {
            (SpaceData::I8(v), Sim::Cosine) => v.chunks_exact(width.max(1)).map(|x| dot_i8(x, x) as f32).collect(),
            _ => Vec::new(),
        };
        FieldSpace {
            data,
            width,
            count,
            sim,
            norms,
        }
    }
}

impl hnsw::Space for FieldSpace<'_> {
    fn len(&self) -> usize {
        self.count
    }

    #[inline]
    fn prefetch(&self, a: u32) {
        let at = a as usize * self.width;
        match &self.data {
            SpaceData::I8(d) => fetch_lines(d[at..].as_ptr() as *const u8, self.width),
            SpaceData::Bits(d) => fetch_lines(d[at..].as_ptr(), self.width),
            SpaceData::F32(d) => fetch_lines(d[at..].as_ptr() as *const u8, self.width * 4),
        }
    }

    #[inline]
    fn sim(&self, a: u32, b: u32) -> f32 {
        let w = self.width;
        let (a, b) = (a as usize, b as usize);
        match &self.data {
            SpaceData::I8(d) => {
                let (x, y) = (&d[a * w..(a + 1) * w], &d[b * w..(b + 1) * w]);
                match self.sim {
                    Sim::L2Norm => -(square_distance_i8(x, y) as f32),
                    Sim::Cosine => dot_i8(x, y) as f32 / (self.norms[a] * self.norms[b]).sqrt(),
                    _ => dot_i8(x, y) as f32,
                }
            }
            SpaceData::Bits(d) => -(hamming(&d[a * w..(a + 1) * w], &d[b * w..(b + 1) * w]) as f32),
            SpaceData::F32(d) => {
                let (x, y) = (&d[a * w..(a + 1) * w], &d[b * w..(b + 1) * w]);
                match self.sim {
                    Sim::L2Norm => -square_distance(x, y),
                    _ => dot(x, y),
                }
            }
        }
    }
}

/// Prefetches the cache lines of `len` bytes at `p` (at most four).
#[inline(always)]
fn fetch_lines(p: *const u8, len: usize) {
    for i in (0..len.min(256)).step_by(64) {
        hnsw::prefetch(p.wrapping_add(i));
    }
}

const GRAPH_MAGIC: &[u8; 4] = b"VGR1";

/// Writes `{base}.vgr`: magic, number of graphs, per graph its column, offset and length, then the graphs.
fn write_graphs(storage: &dyn Storage, path: &str, graphs: &[(u32, &[u8])]) -> EsResult<()> {
    let mut head = Vec::with_capacity(8 + graphs.len() * 20);
    head.extend_from_slice(GRAPH_MAGIC);
    head.extend_from_slice(&(graphs.len() as u32).to_le_bytes());
    let mut off = (8 + graphs.len() * 20) as u64;
    for (col, g) in graphs {
        head.extend_from_slice(&col.to_le_bytes());
        head.extend_from_slice(&off.to_le_bytes());
        head.extend_from_slice(&(g.len() as u64).to_le_bytes());
        off += g.len() as u64;
    }
    let mut w = storage.create(path)?;
    w.write_all(&head)?;
    for (_, g) in graphs {
        w.write_all(g)?;
    }
    w.finish()?;
    Ok(())
}

/// The bytes of each graph in `{base}.vgr`, by column.
pub(crate) fn graph_sizes(storage: &dyn Storage, base: &str) -> EsResult<Vec<(u32, u64)>> {
    let file = storage.map(&format!("{base}vgr"))?;
    let all = file.bytes();
    let count = all
        .get(4..8)
        .map_or(0, |b| u32::from_le_bytes([b[0], b[1], b[2], b[3]])) as usize;
    let dir = count
        .checked_mul(20)
        .and_then(|n| all.get(8..n.checked_add(8)?))
        .unwrap_or(&[]);
    let of = |e: &[u8]| {
        let len = u64::from_le_bytes(e[12..20].try_into().unwrap_or_default());
        (u32::from_le_bytes([e[0], e[1], e[2], e[3]]), len.min(all.len() as u64))
    };
    Ok(dir.chunks_exact(20).map(of).collect())
}

/// The graph of a field read from `{base}.vgr` (`graph` `None` — the segment has none for it), with the int8
/// form of float vectors the graph is searched on.
pub struct VecGraph {
    pub graph: Option<hnsw::Graph>,
    /// float vectors: the scale of their int8 form and that form (recomputed from the vectors on reading)
    quant: Option<(f32, Vec<i8>)>,
}

impl VecGraph {
    pub fn bytes(&self) -> usize {
        self.graph.as_ref().map_or(64, |g| g.bytes()) + self.quant.as_ref().map_or(0, |q| q.1.len())
    }
}

/// Bound of the int8 form of float vectors: the quantile of the magnitudes of their elements at the confidence
/// interval Elasticsearch uses for `int8_hnsw` (`1 - 1/(dims + 1)`), over a sample of at most 20000 vectors and 16 MB.
fn quant_scale(floats: &[f32], width: usize) -> f32 {
    let count = floats.len() / width.max(1);
    if count == 0 {
        return 1.0;
    }
    let step = count.div_ceil(20_000.min(((4 << 20) / width).max(1)));
    let sample = count.div_ceil(step) * width;
    crate::memgov::take(sample * 4, "<vectors>");
    let mut mags: Vec<f32> = Vec::with_capacity(sample);
    mags.extend(
        (0..count)
            .step_by(step)
            .flat_map(|i| floats[i * width..(i + 1) * width].iter().map(|x| x.abs()))
            .filter(|x| x.is_finite()),
    );
    if mags.is_empty() {
        return 1.0;
    }
    let at = (((1.0 - 1.0 / (width as f64 + 1.0)) * mags.len() as f64) as usize).min(mags.len() - 1);
    let (_, bound, above) = mags.select_nth_unstable_by(at, |a, b| a.total_cmp(b));
    // (when nearly all elements are zeros the greatest one is the bound)
    let bound = above
        .iter()
        .filter(|_| *bound == 0.0)
        .fold(&*bound, |a, b| if b > a { b } else { a });
    if *bound > 0.0 {
        127.0 / *bound
    } else {
        1.0
    }
}

#[inline]
fn quantize_with(floats: &[f32], scale: f32) -> Vec<i8> {
    floats
        .iter()
        .map(|x| (x * scale).round().clamp(-127.0, 127.0) as i8)
        .collect()
}

/// The int8 form of float vectors: (scale, values).
fn quantize(floats: &[f32], width: usize) -> (f32, Vec<i8>) {
    let scale = quant_scale(floats, width);
    crate::memgov::take(floats.len(), "<vectors>");
    (scale, quantize_with(floats, scale))
}

/// The similarity a graph of int8 float vectors orders by: `cosine` vectors are stored normalised (their dot
/// product), `max_inner_product` is the dot product too.
fn quantized_sim(sim: Sim) -> Sim {
    match sim {
        Sim::L2Norm => Sim::L2Norm,
        _ => Sim::DotProduct,
    }
}

/// The int8 form of a segment's float vectors while their graph is not built yet (see [`GRAPH_JOBS`]): the
/// segment is scanned on it, as a small segment with a graph is. The same form as the graph will have (the
/// scale is derived from the same vectors in the same way). `None` inside — vectors of another element type.
pub fn scan_form(vecs: Option<&VecCol>) -> VecGraph {
    let quant = match vecs {
        Some(VecCol {
            data: VecData::F32(f),
            width,
            ..
        }) if *width >= QUANT_WIDTH => Some(quantize(f, *width)),
        _ => None,
    };
    VecGraph { graph: None, quant }
}

/// Reads the graph of a column (segments written before graphs, and fields of few vectors, have none); `col`
/// — the field's vectors (the int8 form of float vectors is derived from them).
pub fn read_graph(storage: &dyn Storage, base: &str, col: u32, vecs: Option<&VecCol>) -> EsResult<VecGraph> {
    let path = format!("{base}vgr");
    let none = VecGraph {
        graph: None,
        quant: None,
    };
    if !storage.exists(&path)? {
        return Ok(none);
    }
    let corrupt = || EsError::new(500, "corrupt_index_exception", format!("vector graph file [{path}]"));
    // (decoded straight from a mapping of the file)
    let file = storage.map(&path)?;
    let all = file.bytes();
    if all.len() < 8 || &all[..4] != GRAPH_MAGIC {
        return Err(corrupt());
    }
    let count = u32::from_le_bytes([all[4], all[5], all[6], all[7]]) as usize;
    let dir = all.get(8..8 + count * 20).ok_or_else(corrupt)?;
    for e in dir.chunks_exact(20) {
        let word = |i: usize| u64::from_le_bytes(e[i..i + 8].try_into().unwrap_or_default());
        if u32::from_le_bytes([e[0], e[1], e[2], e[3]]) == col {
            let bytes = usize::try_from(word(4))
                .ok()
                .zip(usize::try_from(word(12)).ok())
                .and_then(|(off, len)| all.get(off..off.checked_add(len)?))
                .ok_or_else(corrupt)?;
            if bytes.len() < 4 {
                return Err(corrupt());
            }
            let scale = f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            let graph = hnsw::Graph::decode(&bytes[4..]).ok_or_else(corrupt)?;
            let quant = match vecs.filter(|v| v.width >= QUANT_WIDTH).map(|v| &v.data) {
                Some(VecData::F32(f)) if scale > 0.0 => {
                    crate::memgov::check_room(f.len(), "<vectors>")?;
                    Some((scale, quantize_with(f, scale)))
                }
                _ => None,
            };
            return Ok(VecGraph {
                graph: Some(graph),
                quant,
            });
        }
    }
    Ok(none)
}

// ------------------------------------------------------------------ distances

/// Dot product in single precision. Eight independent sums let the compiler keep them in vector registers.
#[inline]
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..8 {
            acc[i] += x[i] * y[i];
        }
    }
    let mut s = ((acc[0] + acc[4]) + (acc[1] + acc[5])) + ((acc[2] + acc[6]) + (acc[3] + acc[7]));
    for (x, y) in ra.iter().zip(rb) {
        s += x * y;
    }
    s
}

/// Squared Euclidean distance in single precision.
#[inline]
pub fn square_distance(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; 8];
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for i in 0..8 {
            let d = x[i] - y[i];
            acc[i] += d * d;
        }
    }
    let mut s = ((acc[0] + acc[4]) + (acc[1] + acc[5])) + ((acc[2] + acc[6]) + (acc[3] + acc[7]));
    for (x, y) in ra.iter().zip(rb) {
        let d = x - y;
        s += d * d;
    }
    s
}

/// Dot product of byte vectors (exact integer arithmetic, so any order of the sums gives the same result).
#[inline]
pub fn dot_i8(a: &[i8], b: &[i8]) -> i32 {
    let n = a.len().min(b.len());
    let done = n / 16 * 16;
    // the dot-product instruction: four 8-bit products added into each 32-bit lane, one instruction a 16 bytes
    #[cfg(all(target_arch = "aarch64", target_feature = "dotprod"))]
    let sum = {
        use std::arch::aarch64::*;
        // SAFETY: the target has the dot-product extension (cfg above); the loads read 16 bytes at offsets
        // below `done <= n`, within both slices.
        unsafe {
            let (mut s0, mut s1) = (vdupq_n_s32(0), vdupq_n_s32(0));
            let mut i = 0;
            while i + 32 <= done {
                s0 = vdotq_s32(s0, vld1q_s8(a.as_ptr().add(i)), vld1q_s8(b.as_ptr().add(i)));
                s1 = vdotq_s32(s1, vld1q_s8(a.as_ptr().add(i + 16)), vld1q_s8(b.as_ptr().add(i + 16)));
                i += 32;
            }
            if i < done {
                s0 = vdotq_s32(s0, vld1q_s8(a.as_ptr().add(i)), vld1q_s8(b.as_ptr().add(i)));
            }
            vaddvq_s32(vaddq_s32(s0, s1))
        }
    };
    #[cfg(all(target_arch = "aarch64", not(target_feature = "dotprod")))]
    let sum = {
        use std::arch::aarch64::*;
        // SAFETY: NEON is part of every aarch64 target; the loads read 16 bytes at offsets below
        // `done <= n`, within both slices.
        unsafe {
            let (mut lo, mut hi) = (vdupq_n_s32(0), vdupq_n_s32(0));
            for i in (0..done).step_by(16) {
                let x = vld1q_s8(a.as_ptr().add(i));
                let y = vld1q_s8(b.as_ptr().add(i));
                // 16-bit products (|x·y| <= 2^14), added in pairs into 32-bit sums
                lo = vpadalq_s16(lo, vmull_s8(vget_low_s8(x), vget_low_s8(y)));
                hi = vpadalq_s16(hi, vmull_high_s8(x, y));
            }
            vaddvq_s32(vaddq_s32(lo, hi))
        }
    };
    // SSE2 (part of every x86_64 target): bytes widened to 16 bits, multiplied and added in pairs into 32-bit
    // sums by one instruction (`pmaddwd`)
    #[cfg(target_arch = "x86_64")]
    let sum = {
        use std::arch::x86_64::*;
        // SAFETY: SSE2 is part of the x86_64 baseline; the unaligned loads read 16 bytes at offsets below
        // `done <= n`, within both slices.
        unsafe {
            let (mut s0, mut s1) = (_mm_setzero_si128(), _mm_setzero_si128());
            for i in (0..done).step_by(16) {
                let x = _mm_loadu_si128(a.as_ptr().add(i) as *const __m128i);
                let y = _mm_loadu_si128(b.as_ptr().add(i) as *const __m128i);
                // (a byte in the upper half of a 16-bit lane, shifted down arithmetically: its sign extension)
                let xl = _mm_srai_epi16(_mm_unpacklo_epi8(x, x), 8);
                let yl = _mm_srai_epi16(_mm_unpacklo_epi8(y, y), 8);
                let xh = _mm_srai_epi16(_mm_unpackhi_epi8(x, x), 8);
                let yh = _mm_srai_epi16(_mm_unpackhi_epi8(y, y), 8);
                s0 = _mm_add_epi32(s0, _mm_madd_epi16(xl, yl));
                s1 = _mm_add_epi32(s1, _mm_madd_epi16(xh, yh));
            }
            hsum_i32(_mm_add_epi32(s0, s1))
        }
    };
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let sum = {
        let mut acc = [0i32; 16];
        for (x, y) in a[..done].chunks_exact(16).zip(b[..done].chunks_exact(16)) {
            for i in 0..16 {
                acc[i] += (x[i] as i16 * y[i] as i16) as i32;
            }
        }
        acc.iter().sum::<i32>()
    };
    sum + a[done..n]
        .iter()
        .zip(&b[done..n])
        .map(|(x, y)| *x as i32 * *y as i32)
        .sum::<i32>()
}

/// Squared euclidean distance of byte vectors (exact integer arithmetic).
#[inline]
pub fn square_distance_i8(a: &[i8], b: &[i8]) -> i32 {
    let n = a.len().min(b.len());
    let done = n / 16 * 16;
    #[cfg(target_arch = "aarch64")]
    let sum = {
        use std::arch::aarch64::*;
        // SAFETY: as in `dot_i8`.
        unsafe {
            let (mut lo, mut hi) = (vdupq_n_s32(0), vdupq_n_s32(0));
            for i in (0..done).step_by(16) {
                let x = vld1q_s8(a.as_ptr().add(i));
                let y = vld1q_s8(b.as_ptr().add(i));
                // 16-bit differences (|d| <= 255), squared into 32-bit sums
                let dl = vsubl_s8(vget_low_s8(x), vget_low_s8(y));
                let dh = vsubl_high_s8(x, y);
                lo = vmlal_s16(lo, vget_low_s16(dl), vget_low_s16(dl));
                hi = vmlal_high_s16(hi, dl, dl);
                lo = vmlal_s16(lo, vget_low_s16(dh), vget_low_s16(dh));
                hi = vmlal_high_s16(hi, dh, dh);
            }
            vaddvq_s32(vaddq_s32(lo, hi))
        }
    };
    #[cfg(target_arch = "x86_64")]
    let sum = {
        use std::arch::x86_64::*;
        // SAFETY: as in `dot_i8`.
        unsafe {
            let (mut s0, mut s1) = (_mm_setzero_si128(), _mm_setzero_si128());
            for i in (0..done).step_by(16) {
                let x = _mm_loadu_si128(a.as_ptr().add(i) as *const __m128i);
                let y = _mm_loadu_si128(b.as_ptr().add(i) as *const __m128i);
                // 16-bit differences (|d| <= 255), squared and added in pairs into 32-bit sums
                let dl = _mm_sub_epi16(
                    _mm_srai_epi16(_mm_unpacklo_epi8(x, x), 8),
                    _mm_srai_epi16(_mm_unpacklo_epi8(y, y), 8),
                );
                let dh = _mm_sub_epi16(
                    _mm_srai_epi16(_mm_unpackhi_epi8(x, x), 8),
                    _mm_srai_epi16(_mm_unpackhi_epi8(y, y), 8),
                );
                s0 = _mm_add_epi32(s0, _mm_madd_epi16(dl, dl));
                s1 = _mm_add_epi32(s1, _mm_madd_epi16(dh, dh));
            }
            hsum_i32(_mm_add_epi32(s0, s1))
        }
    };
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let sum = {
        let mut acc = [0i32; 16];
        for (x, y) in a[..done].chunks_exact(16).zip(b[..done].chunks_exact(16)) {
            for i in 0..16 {
                let d = x[i] as i16 - y[i] as i16;
                acc[i] += (d as i32) * (d as i32);
            }
        }
        acc.iter().sum::<i32>()
    };
    sum + a[done..n]
        .iter()
        .zip(&b[done..n])
        .map(|(x, y)| {
            let d = *x as i32 - *y as i32;
            d * d
        })
        .sum::<i32>()
}

/// The sum of the four 32-bit lanes (wrapping, as integer sums of any order agree).
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn hsum_i32(v: std::arch::x86_64::__m128i) -> i32 {
    use std::arch::x86_64::*;
    // SAFETY: SSE2 is part of the x86_64 baseline.
    unsafe {
        let v = _mm_add_epi32(v, _mm_shuffle_epi32(v, 0b01_00_11_10));
        let v = _mm_add_epi32(v, _mm_shuffle_epi32(v, 0b10_11_00_01));
        _mm_cvtsi128_si32(v)
    }
}

/// Number of differing bits.
#[inline]
pub fn hamming(a: &[u8], b: &[u8]) -> u32 {
    let (ca, cb) = (a.chunks_exact(8), b.chunks_exact(8));
    let tail: u32 = ca
        .remainder()
        .iter()
        .zip(cb.remainder())
        .map(|(x, y)| (x ^ y).count_ones())
        .sum();
    let word = |c: &[u8]| u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]);
    ca.zip(cb).map(|(x, y)| (word(x) ^ word(y)).count_ones()).sum::<u32>() + tail
}

/// Lucene's score of a maximum inner product.
#[inline]
fn scale_inner_product(dot: f32) -> f32 {
    if dot < 0.0 {
        1.0 / (1.0 - dot)
    } else {
        dot + 1.0
    }
}

/// A query vector in the form the vectors of its field are stored in.
enum QueryVec {
    F32(Vec<f32>),
    /// with its squared length
    I8(Vec<i8>, i32),
    Bits(Vec<u8>),
}

impl QueryVec {
    fn new(spec: &VecSpec, v: &J) -> Result<QueryVec, String> {
        let raw = match (spec.elem, v) {
            // a query vector is validated as a whole: the preview follows the element errors
            (_, J::Array(_)) => parse_raw(spec.elem, None, v).map_err(|e| {
                let preview = match parse_raw(Elem::Float, None, v) {
                    Ok(r) if e.ends_with(';') => format!(" Preview of invalid vector: {}", r.preview()),
                    _ => String::new(),
                };
                format!("{e}{preview}")
            })?,
            // a string is the hexadecimal form of bytes
            (_, J::String(s)) => match hex(s) {
                Ok(b) if spec.elem != Elem::Float => Raw::B(b),
                Ok(b) => Raw::F(b.iter().map(|x| *x as i8 as f32).collect()),
                Err(_) => {
                    return Err(format!(
                        "failed to parse the query vector [{}]",
                        crate::util::shortened(s)
                    ))
                }
            },
            (_, other) => {
                return Err(format!(
                    "[query_vector] must be an array or a string, found [{}]",
                    plain(other)
                ))
            }
        };
        let stored = stored_form(spec, raw, |got| {
            format!(
                "The query vector has a different number of dimensions [{got}] than the document vectors [{}].",
                spec.dims
            )
        })?;
        Ok(match stored {
            VecVal::F32 { v, .. } => QueryVec::F32(v.into_vec()),
            VecVal::Bytes(b) if spec.elem == Elem::Bit => QueryVec::Bits(b.into_vec()),
            VecVal::Bytes(b) => {
                let v: Vec<i8> = b.iter().map(|x| *x as i8).collect();
                let norm = dot_i8(&v, &v);
                QueryVec::I8(v, norm)
            }
        })
    }
}

/// The `_score` of a similarity threshold (`similarity` of a kNN search): documents scoring lower are out.
fn score_threshold(spec: &VecSpec, sim: Sim, s: f32) -> f32 {
    match (spec.elem, sim) {
        (Elem::Bit, _) => (spec.dims as f32 - s) / spec.dims as f32,
        (_, Sim::L2Norm) => 1.0 / (1.0 + s * s),
        (Elem::Byte, Sim::DotProduct) => 0.5 + s / (spec.dims as f32 * 32768.0),
        (_, Sim::Cosine | Sim::DotProduct) => (1.0 + s) / 2.0,
        (_, Sim::MaxInnerProduct) => scale_inner_product(s),
    }
}

/// The best `k` documents seen so far: (score, shard document, segment, row), the worst on top.
struct TopK {
    k: usize,
    heap: std::collections::BinaryHeap<Worst>,
    /// the score of the worst kept once `k` are kept (a lower score is turned away without touching the heap)
    worst: f32,
}

struct Worst {
    score: f32,
    doc: i64,
    seg: usize,
    row: u32,
}

impl PartialEq for Worst {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == std::cmp::Ordering::Equal
    }
}
impl Eq for Worst {}
impl PartialOrd for Worst {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Worst {
    /// Greater — worse: a lower score, then a later document.
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        o.score.total_cmp(&self.score).then(self.doc.cmp(&o.doc))
    }
}

impl TopK {
    fn new(k: usize) -> TopK {
        TopK {
            k,
            heap: std::collections::BinaryHeap::with_capacity(k.min(1 << 10)),
            worst: f32::NEG_INFINITY,
        }
    }

    #[inline]
    fn offer(&mut self, score: f32, doc: i64, seg: usize, row: u32) {
        if self.heap.len() >= self.k && score.total_cmp(&self.worst).is_lt() {
            return;
        }
        let cand = Worst { score, doc, seg, row };
        if self.heap.len() < self.k {
            // (every document of a shard, where the field has no graph)
            crate::memgov::made(std::mem::size_of::<Worst>(), "<knn>");
            self.heap.push(cand);
        } else if let Some(mut top) = self.heap.peek_mut() {
            if cand < *top {
                *top = cand;
            }
        }
        if self.heap.len() >= self.k {
            if let Some(w) = self.heap.peek() {
                self.worst = w.score;
            }
        }
    }
}

/// Looks at the clock of the search once in a while ([`crate::util::in_time`]): `i` - the number of the vector.
#[inline]
fn look(i: usize) {
    if i.is_multiple_of(1024) {
        crate::util::in_time();
    }
}

/// Scores the vectors of a segment against the query. `allowed` — the rows that may be returned (`None` —
/// all). A filter that leaves few rows is followed row by row; otherwise the array is scanned in order.
fn scan(
    col: &VecCol,
    allowed: Option<&RoaringBitmap>,
    mut score: impl FnMut(usize) -> f32,
    mut emit: impl FnMut(u32, f32),
) {
    match allowed {
        Some(rows) if (rows.len() as usize) < col.count / 8 => {
            for (i, row) in rows.iter().enumerate() {
                look(i);
                if let Some(ord) = col.ord(row) {
                    emit(row, score(ord));
                }
            }
        }
        Some(rows) => {
            for ord in 0..col.count {
                look(ord);
                let row = col.row(ord);
                if rows.contains(row) {
                    emit(row, score(ord));
                }
            }
        }
        None => {
            for ord in 0..col.count {
                look(ord);
                emit(col.row(ord), score(ord));
            }
        }
    }
}

/// Runs the scan with the scoring function of the field: the similarity of the mapping turned into a
/// `_score` the way Lucene does it.
fn scan_scores(
    col: &VecCol,
    spec: &VecSpec,
    sim: Sim,
    q: &QueryVec,
    allowed: Option<&RoaringBitmap>,
    emit: impl FnMut(u32, f32),
) {
    let w = col.width;
    match (&col.data, q) {
        (VecData::F32(data), QueryVec::F32(q)) if q.len() == w => {
            let v = |ord: usize| &data[ord * w..(ord + 1) * w];
            match sim {
                // cosine vectors are normalised: their cosine is the dot product
                Sim::Cosine | Sim::DotProduct => scan(col, allowed, |o| ((1.0 + dot(q, v(o))) / 2.0).max(0.0), emit),
                Sim::L2Norm => scan(col, allowed, |o| 1.0 / (1.0 + square_distance(q, v(o))), emit),
                Sim::MaxInnerProduct => scan(col, allowed, |o| scale_inner_product(dot(q, v(o))), emit),
            }
        }
        (VecData::I8(data), QueryVec::I8(q, qnorm)) if q.len() == w => {
            let v = |ord: usize| &data[ord * w..(ord + 1) * w];
            let denom = (w as f32) * 32768.0;
            match sim {
                Sim::Cosine => scan(
                    col,
                    allowed,
                    |o| {
                        let d = v(o);
                        let cos = (dot_i8(q, d) as f64 / ((*qnorm as f64) * (dot_i8(d, d) as f64)).sqrt()) as f32;
                        (1.0 + cos) / 2.0
                    },
                    emit,
                ),
                Sim::DotProduct => scan(col, allowed, |o| 0.5 + dot_i8(q, v(o)) as f32 / denom, emit),
                Sim::L2Norm => scan(col, allowed, |o| 1.0 / (1.0 + square_distance_i8(q, v(o)) as f32), emit),
                Sim::MaxInnerProduct => scan(col, allowed, |o| scale_inner_product(dot_i8(q, v(o)) as f32), emit),
            }
        }
        (VecData::Bits(data), QueryVec::Bits(q)) if q.len() == w => {
            let bits = spec.dims as f32;
            scan(
                col,
                allowed,
                |o| (bits - hamming(q, &data[o * w..(o + 1) * w]) as f32) / bits,
                emit,
            )
        }
        // a segment whose vectors have another shape than the query (impossible while dimensions are fixed)
        _ => {}
    }
}

/// The exact `_score` of one stored vector: the same arithmetic as [`scan_scores`] (a document found through
/// a graph scores what an exact scan gives it).
fn exact_scorer<'a>(
    col: &'a VecCol,
    spec: &VecSpec,
    sim: Sim,
    q: &'a QueryVec,
) -> Option<Box<dyn Fn(usize) -> f32 + 'a>> {
    let w = col.width;
    Some(match (&col.data, q) {
        (VecData::F32(data), QueryVec::F32(q)) if q.len() == w => {
            let v = move |ord: usize| &data[ord * w..(ord + 1) * w];
            match sim {
                Sim::Cosine | Sim::DotProduct => Box::new(move |o| ((1.0 + dot(q, v(o))) / 2.0).max(0.0)),
                Sim::L2Norm => Box::new(move |o| 1.0 / (1.0 + square_distance(q, v(o)))),
                Sim::MaxInnerProduct => Box::new(move |o| scale_inner_product(dot(q, v(o)))),
            }
        }
        (VecData::I8(data), QueryVec::I8(q, qnorm)) if q.len() == w => {
            let v = move |ord: usize| &data[ord * w..(ord + 1) * w];
            let denom = (w as f32) * 32768.0;
            let qnorm = *qnorm;
            match sim {
                Sim::Cosine => Box::new(move |o| {
                    let d = v(o);
                    let cos = (dot_i8(q, d) as f64 / ((qnorm as f64) * (dot_i8(d, d) as f64)).sqrt()) as f32;
                    (1.0 + cos) / 2.0
                }),
                Sim::DotProduct => Box::new(move |o| 0.5 + dot_i8(q, v(o)) as f32 / denom),
                Sim::L2Norm => Box::new(move |o| 1.0 / (1.0 + square_distance_i8(q, v(o)) as f32)),
                Sim::MaxInnerProduct => Box::new(move |o| scale_inner_product(dot_i8(q, v(o)) as f32)),
            }
        }
        (VecData::Bits(data), QueryVec::Bits(q)) if q.len() == w => {
            let bits = spec.dims as f32;
            Box::new(move |o| (bits - hamming(q, &data[o * w..(o + 1) * w]) as f32) / bits)
        }
        _ => return None,
    })
}

/// The exact `_score`s of the candidates `(similarity, ordinal)` of a search on int8 vectors, in their order.
/// The float vectors lie apart: each is fetched a few candidates before it is scored.
fn exact_scores(col: &VecCol, spec: &VecSpec, sim: Sim, q: &QueryVec, cands: &[(f32, u32)]) -> Vec<f32> {
    let Some(score) = exact_scorer(col, spec, sim, q) else {
        return Vec::new();
    };
    let ahead = |j: usize| {
        let (Some(&(_, ord)), VecData::F32(d)) = (cands.get(j), &col.data) else {
            return;
        };
        if let Some(v) = d.get(ord as usize * col.width..(ord as usize + 1) * col.width) {
            for i in (0..v.len() * 4).step_by(64) {
                hnsw::prefetch((v.as_ptr() as *const u8).wrapping_add(i));
            }
        }
    };
    const AHEAD: usize = 8;
    (0..AHEAD).for_each(ahead);
    cands
        .iter()
        .enumerate()
        .map(|(j, &(_, ord))| {
            look(j);
            ahead(j + AHEAD);
            score(ord as usize)
        })
        .collect()
}

/// The similarity of the query to a stored vector in the graph's terms (see [`FieldSpace`]).
fn graph_sim<'a>(col: &'a VecCol, sim: Sim, q: &'a QueryVec) -> Option<Box<dyn Fn(u32) -> f32 + 'a>> {
    let w = col.width;
    Some(match (&col.data, q) {
        (VecData::F32(data), QueryVec::F32(q)) if q.len() == w => {
            let v = move |ord: u32| &data[ord as usize * w..(ord as usize + 1) * w];
            match sim {
                Sim::L2Norm => Box::new(move |o| -square_distance(q, v(o))),
                _ => Box::new(move |o| dot(q, v(o))),
            }
        }
        (VecData::I8(data), QueryVec::I8(q, qnorm)) if q.len() == w => {
            let v = move |ord: u32| &data[ord as usize * w..(ord as usize + 1) * w];
            let qnorm = *qnorm as f32;
            match sim {
                Sim::L2Norm => Box::new(move |o| -(square_distance_i8(q, v(o)) as f32)),
                Sim::Cosine => Box::new(move |o| {
                    let d = v(o);
                    dot_i8(q, d) as f32 / (qnorm * dot_i8(d, d) as f32).sqrt()
                }),
                _ => Box::new(move |o| dot_i8(q, v(o)) as f32),
            }
        }
        (VecData::Bits(data), QueryVec::Bits(q)) if q.len() == w => {
            Box::new(move |o| -(hamming(q, &data[o as usize * w..(o as usize + 1) * w]) as f32))
        }
        _ => return None,
    })
}

/// The best `ef` of `count` vectors by a scan, best first (see [`graph_scores`]).
#[inline]
fn quant_scan(
    count: usize,
    sim: impl Fn(u32) -> f32,
    ok: impl Fn(u32) -> bool,
    ef: usize,
    floor: Option<&hnsw::Floor>,
    scored: &mut usize,
) -> Vec<hnsw::Scored> {
    let bar = || floor.map_or(f32::NEG_INFINITY, |f| f.get());
    let mut res: std::collections::BinaryHeap<std::cmp::Reverse<hnsw::Scored>> =
        std::collections::BinaryHeap::with_capacity(ef + 1);
    // the score of the worst kept once `ef` are kept: most vectors are turned away by one comparison
    let mut worst = f32::NEG_INFINITY;
    for o in (0..count as u32).filter(|&o| ok(o)) {
        look(*scored);
        *scored += 1;
        let x = sim(o);
        if x < worst {
            continue;
        }
        let s = hnsw::Scored { score: x, node: o };
        if res.len() < ef {
            res.push(std::cmp::Reverse(s));
        } else if res.peek().is_some_and(|w| s > w.0) && s.score >= bar() {
            res.pop();
            res.push(std::cmp::Reverse(s));
            if let (Some(f), Some(w)) = (floor, res.peek()) {
                f.raise(w.0.score);
            }
        }
        if res.len() >= ef {
            worst = res.peek().map_or(worst, |w| w.0.score);
        }
    }
    let mut out: Vec<hnsw::Scored> = res.into_iter().map(|r| r.0).collect();
    out.sort_unstable_by(|a, b| b.cmp(a));
    out
}

/// Searches the graph of a segment's field: the best `ef` vectors that pass `allowed`, scored exactly. Returns
/// the number of similarities computed, or `None` when the graph is not worth it here (a selective filter, or
/// the search would visit more nodes than the filter allows) — the caller scans instead.
#[allow(clippy::too_many_arguments)]
fn graph_scores(
    col: &VecCol,
    vg: &VecGraph,
    spec: &VecSpec,
    sim: Sim,
    q: &QueryVec,
    ef: usize,
    allowed: Option<&RoaringBitmap>,
    floor: Option<&hnsw::Floor>,
    rescore: usize,
    cands: &mut Vec<(f32, u32)>,
    mut emit: impl FnMut(u32, f32),
) -> Option<(u64, bool)> {
    let graph = vg.graph.as_ref();
    // a small segment is scanned: on its int8 form when there is one (cheaper than the walk of its graph),
    // else exactly (by the caller); so is a segment whose graph is not built yet, on the int8 form only
    let scan = graph.is_none() || col.count <= ef.saturating_mul(QUANT_SCAN);
    match graph {
        Some(g) if g.len() != col.count => return None,
        None if vg.quant.is_none() => return None,
        _ if ef * 2 >= col.count && vg.quant.is_none() => return None,
        _ => {}
    }
    let limit = match allowed {
        None => usize::MAX,
        Some(rows) => {
            let n = rows.len() as usize;
            if n <= ef * 4 || n < col.count / 100 {
                return None;
            }
            n
        }
    };
    let w = col.width;
    // float vectors: the graph is searched on their int8 form, with the query in the same form; similarities
    // are brought back to the floats' scale (segments have scales of their own, the floor is shared)
    let quant: Option<(&[i8], Vec<i8>, f32)> = match (&vg.quant, q) {
        (Some((scale, data)), QueryVec::F32(qf)) if qf.len() == w && data.len() == col.count * w => {
            // (a query much larger than the vectors here would be cut into another direction)
            let most = 127.0 / scale;
            let beyond: f32 = qf.iter().map(|x| (x.abs() - most).max(0.0)).map(|x| x * x).sum();
            let own = match beyond > 0.01 * qf.iter().map(|x| x * x).sum::<f32>() {
                false => *scale,
                // (distances need both in one scale: counted exactly)
                true if quantized_sim(sim) == Sim::L2Norm => return None,
                true => 127.0 / qf.iter().fold(0f32, |m, x| m.max(x.abs())),
            };
            Some((&data[..], quantize_with(qf, own), 1.0 / (scale * own)))
        }
        _ => None,
    };
    let quantized = quant.is_some();
    let l2 = quantized_sim(sim) == Sim::L2Norm;
    let (qsim, fetch): (Box<dyn Fn(u32) -> f32 + '_>, Box<dyn Fn(u32) + '_>) = match &quant {
        Some((data, qq, inv)) => {
            let (data, qq, inv) = (*data, &qq[..], *inv);
            let v = move |o: u32| &data[o as usize * w..(o as usize + 1) * w];
            let fetch = Box::new(move |o: u32| fetch_lines(data[o as usize * w..].as_ptr() as *const u8, w));
            match l2 {
                true => (Box::new(move |o| -(square_distance_i8(qq, v(o)) as f32) * inv), fetch),
                false => (Box::new(move |o| dot_i8(qq, v(o)) as f32 * inv), fetch),
            }
        }
        _ if scan && ef * 2 >= col.count => return None,
        _ => (graph_sim(col, sim, q)?, Box::new(|_| {})),
    };
    let score = exact_scorer(col, spec, sim, q)?;
    let accept = allowed.map(|rows| move |ord: u32| rows.contains(col.row(ord as usize)));
    let mut scored = 0usize;
    let found = match (scan, &quant) {
        // (the similarity inlined into the loop: the scan is bound by it, not by memory)
        (true, Some((data, qq, inv))) => {
            let (data, qq, inv) = (*data, &qq[..], *inv);
            let v = move |o: u32| &data[o as usize * w..(o as usize + 1) * w];
            let ok = |o: u32| accept.as_ref().is_none_or(|a| a(o));
            let n = col.count;
            match l2 {
                true => quant_scan(
                    n,
                    |o| -(square_distance_i8(qq, v(o)) as f32) * inv,
                    ok,
                    ef,
                    floor,
                    &mut scored,
                ),
                false => quant_scan(n, |o| dot_i8(qq, v(o)) as f32 * inv, ok, ef, floor, &mut scored),
            }
        }
        _ => {
            let found = graph?.search(
                &*qsim,
                &*fetch,
                ef,
                accept.as_ref().map(|a| a as &dyn Fn(u32) -> bool),
                limit,
                floor,
                &mut scored,
            )?;
            // (a graph an older version wrote may have vectors no way leads to: then all are scored)
            if found.len() < ef.min(col.count) {
                let there = accept
                    .as_ref()
                    .map_or(col.count, |a| (0..col.count as u32).filter(|o| a(*o)).take(ef).count());
                if found.len() < ef.min(there) {
                    return None;
                }
            }
            found
        }
    };
    // the best by the approximate similarity are scored exactly: the rest would hardly be among the best
    let take = if quantized { rescore } else { usize::MAX };
    cands.extend(found.iter().map(|s| (s.score, s.node)));
    for s in found.into_iter().take(take) {
        let ord = s.node as usize;
        emit(col.row(ord), score(ord));
    }
    Some((scored as u64, quantized))
}

// ------------------------------------------------------------------ kNN query

/// What the search of one segment for nearest vectors gives (see `nearest`).
struct Part {
    /// the best documents, scored exactly
    best: Vec<Worst>,
    /// (similarity, ordinal) of the candidates of a graph search, best first
    cands: Option<Vec<(f32, u32)>>,
    /// candidates found on int8 vectors: their rows and exact scores, as `cands` (scored in the segment's own job, side by
    /// side with the other segments; only the shard's best by similarity count)
    exact: Vec<(u32, f32)>,
}

#[cfg(test)]
thread_local! {
    /// Searches read the vectors of a segment after another, as if they did not fit together.
    pub(crate) static ONE_BY_ONE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A `knn` clause: of the query DSL, or of the top-level `knn` section of a search.
#[derive(Debug, Clone)]
pub struct KnnQ {
    pub field: String,
    /// `query_vector` as given: read against the field of each index
    pub vector: J,
    pub k: Option<usize>,
    /// without a `k`: at least so many
    pub(crate) least: usize,
    pub num_candidates: Option<usize>,
    pub filter: Vec<Q>,
    /// the least similarity (in the terms of the field's similarity) a document must have
    pub similarity: Option<f32>,
    pub boost: f32,
    /// set when the search is profiled: the number of vectors scored, by segment (see `KnnDocs`)
    pub scored: Option<Arc<Mutex<HashMap<usize, u64>>>>,
    /// a clause of the `knn` section: on a field of nested objects it finds the documents of the nearest objects
    /// (a `knn` query does that only inside a `nested` query)
    pub section: bool,
    /// every object with a vector is scored (the `inner_hits` of a search for the nearest objects)
    pub exact: bool,
    /// `inner_hits` of a clause of the `knn` section, as those of a `nested` query (whose path is the field's)
    pub inner: Option<Arc<crate::nested::NestedQ>>,
}

impl KnnQ {
    /// A search for the nearest to `vector`, with the numbers of candidates of the request.
    pub(crate) fn of(vector: J, boost: f32) -> KnnQ {
        KnnQ {
            field: String::new(),
            vector,
            k: None,
            least: SEMANTIC_LEAST,
            num_candidates: None,
            filter: Vec::new(),
            similarity: None,
            boost,
            scored: None,
            section: false,
            exact: false,
            inner: None,
        }
    }
}

/// The nearest documents of a shard to a `knn` clause, per segment: rows ascending, and their scores.
#[derive(Default)]
pub struct ShardHits {
    segs: Vec<(Vec<u32>, Vec<f32>)>,
}

/// kNN state of a shard query: the number of hits the request asks for (the default `k` of a `knn` query)
/// and the clauses already evaluated — a clause is evaluated once per shard, not once per segment.
///
/// The contexts of one shard, those of its nested objects too, share what was found: it is kept by the place of the clause
/// and the path it is asked at.
pub struct KnnCtx {
    pub k: usize,
    hits: Arc<Mutex<HashMap<ClauseAt, Arc<ShardHits>>>>,
}

type ClauseAt = (usize, Option<String>);

impl KnnCtx {
    /// For a search that wants `k` hits.
    pub(crate) fn of(k: usize) -> KnnCtx {
        KnnCtx {
            k,
            ..Default::default()
        }
    }

    /// For another context of the same shard and the same request.
    pub(crate) fn shared(&self) -> KnnCtx {
        KnnCtx {
            k: self.k,
            hits: self.hits.clone(),
        }
    }
}

impl Default for KnnCtx {
    fn default() -> Self {
        KnnCtx {
            k: 10,
            hits: Default::default(),
        }
    }
}

fn query_error(reason: impl std::fmt::Display) -> EsError {
    EsError::new(
        400,
        "query_shard_exception",
        format!("failed to create query: {reason}"),
    )
}

/// Marks a `knn` query as a clause of the `knn` section (between nodes only).
pub const SECTION: &str = "__section";

/// Parses a `knn` clause. `top` — the section of a search (its errors are those of a request, not of a
/// query); returns the `_name` of the clause as well.
pub fn parse_knn(body: &J, top: bool) -> EsResult<(KnnQ, Option<String>)> {
    let o = body
        .as_object()
        .ok_or_else(|| EsError::x_content("[knn] malformed query, expected [START_OBJECT]"))?;
    let mut q = KnnQ {
        field: String::new(),
        vector: J::Null,
        k: None,
        least: 0,
        num_candidates: None,
        filter: Vec::new(),
        similarity: None,
        boost: 1.0,
        scored: None,
        section: top,
        exact: false,
        inner: None,
    };
    let mut inner = None;
    let mut name = None;
    // (a number may come as a text, and a whole one with a fraction, which is cut off)
    let number = |k: &str, x: &J| -> EsResult<f64> {
        let failed = |why: Option<String>| {
            let mut e = EsError::x_content(format!("[knn] failed to parse field [{k}]"));
            let cause = |w: String| json!({"type": "number_format_exception", "reason": w});
            e.extra.extend(why.map(|w| ("caused_by".into(), cause(w))));
            e
        };
        match x {
            J::String(s) => s
                .trim()
                .parse::<f64>()
                .ok()
                .filter(|n| n.is_finite())
                .ok_or_else(|| failed(Some(format!("For input string: \"{}\"", crate::util::shortened(s))))),
            x => x.as_f64().ok_or_else(|| failed(None)),
        }
    };
    let count = |k: &str, x: &J| -> EsResult<usize> {
        match Some(number(k, x)? as i64) {
            Some(n) if n >= 1 => Ok(n as usize),
            Some(_) if top => Err(EsError::illegal(format!("[{k}] must be greater than 0"))),
            Some(_) => Err(EsError::x_content(
                "Failed to build [knn] after last required field arrived",
            )),
            None => Err(EsError::x_content(format!("[knn] failed to parse field [{k}]"))),
        }
    };
    for (k, x) in o {
        match k.as_str() {
            "field" => {
                q.field = x
                    .as_str()
                    .ok_or_else(|| EsError::x_content("[knn] failed to parse field [field]"))?
                    .to_string()
            }
            "query_vector" => q.vector = x.clone(),
            "k" => q.k = Some(count(k, x)?),
            "num_candidates" => q.num_candidates = Some(count(k, x)?),
            "filter" => {
                let parsed: EsResult<Vec<Q>> = match x {
                    J::Array(a) => a.iter().map(crate::query::parse_inner).collect(),
                    one => crate::query::parse_inner(one).map(|q| vec![q]),
                };
                q.filter = parsed.map_err(|e| {
                    if e.typ != "parsing_exception" {
                        return e;
                    }
                    let mut outer = EsError::x_content("[1:1] [knn] failed to parse field [filter]");
                    outer.inner = Some(Box::new(e));
                    outer
                })?
            }
            "similarity" => q.similarity = Some(number(k, x)? as f32),
            "boost" => {
                // (a negative boost of a section is found when the section runs)
                q.boost = crate::query::float_option("knn", body, "boost")?
                    .filter(|b| top || b.is_nan() || *b >= 0.0)
                    .ok_or_else(|| EsError::x_content("[knn] failed to parse field [boost]").at_value("boost"))?;
                crate::query::valid_boost(q.boost.abs(), "knn")?;
            }
            "_name" => name = x.as_str().map(String::from),
            // every vector is scored exactly: there is nothing to score again
            "rescore_vector" => {
                rescore_option(x).map_err(|_| EsError::x_content("[knn] failed to parse field [rescore_vector]"))?;
            }
            "inner_hits" if top => inner = Some(x),
            // (the section of a search in cluster mode is sent to the shards as a query)
            SECTION => q.section = true,
            "query_vector_builder" => return Err(EsError::unsupported("[query_vector_builder] of a knn search")),
            other => return Err(EsError::x_content(format!("[1:1] [knn] unknown field [{other}]"))),
        }
    }
    if q.field.is_empty() {
        return Err(EsError::illegal("Required [field]"));
    }
    if q.vector.is_null() {
        return Err(if top {
            EsError::illegal("either [query_vector_builder] or [query_vector] must be provided")
        } else {
            EsError::x_content("Failed to build [knn] after last required field arrived")
        });
    }
    if let Some(def) = inner {
        q.inner = Some(crate::nested::knn_inner(def, &q)?);
    }
    if !top {
        check_candidates(q.k, q.num_candidates)
            .map_err(|_| EsError::x_content("Failed to build [knn] after last required field arrived"))?;
    }
    Ok((q, name))
}

fn check_candidates(k: Option<usize>, candidates: Option<usize>) -> EsResult<()> {
    if candidates.is_some_and(|c| c > MAX_CANDIDATES) {
        return Err(EsError::illegal(format!(
            "[num_candidates] cannot exceed [{MAX_CANDIDATES}]"
        )));
    }
    // (without a number: half as many again as `k`, and no more than the limit)
    if let Some(k) = k {
        if candidates.unwrap_or(MAX_CANDIDATES) < k {
            return Err(EsError::illegal("[num_candidates] cannot be less than [k]"));
        }
    }
    Ok(())
}

#[cfg(test)]
/// The fields of the searches of a shard for the nearest to a clause, one for each.
pub(crate) static SEARCHED: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Evaluates the `knn` queries on documents within a filter.
fn knn_within(ctx: &ShardCtx<'_>, q: &Q) -> EsResult<()> {
    match q {
        Q::Knn(k) if !ctx.mapping.get(&k.field).is_some_and(crate::semantic::is_semantic) => {
            shard_hits(ctx, k).map(|_| ())
        }
        // (at the level of its objects)
        Q::Nested(_) => Ok(()),
        q => q.children().into_iter().try_for_each(|c| knn_within(ctx, c)),
    }
}

/// The nearest documents of the shard to the clause (evaluated on the first call).
fn shard_hits(ctx: &ShardCtx<'_>, q: &KnnQ) -> EsResult<Arc<ShardHits>> {
    let key = (q as *const KnnQ as usize, ctx.scope_path().map(String::from));
    let cached = ctx.knn.hits.lock().ok().and_then(|m| m.get(&key).cloned());
    if let Some(h) = cached {
        return Ok(h);
    }
    // (the segments are searched side by side, and each asks for the filters: what these find over the whole shard is
    // there before)
    for inner in q.filter.iter().filter(|_| ctx.scope.is_none()) {
        knn_within(ctx, inner)?;
    }
    #[cfg(test)]
    if let Ok(mut all) = SEARCHED.lock() {
        all.push(q.field.clone());
    }
    let h = Arc::new(nearest(ctx, q)?);
    if let Ok(mut m) = ctx.knn.hits.lock() {
        m.insert(key, h.clone());
    }
    Ok(h)
}

fn nearest(ctx: &ShardCtx<'_>, q: &KnnQ) -> EsResult<ShardHits> {
    let segs = &ctx.snap.segs;
    let mut out = ShardHits {
        segs: vec![Default::default(); segs.len()],
    };
    // an unmapped field matches nothing
    let Some(f) = ctx.mapping.get(&q.field) else {
        return Ok(out);
    };
    let FType::DenseVector(spec) = &f.ty else {
        return Err(query_error("[knn] queries are only supported on [dense_vector] fields"));
    };
    let Some(sim) = spec.sim else {
        return Err(query_error(format!(
            "to perform knn search on field [{}], its mapping must have [index] set to [true]",
            q.field
        )));
    };
    if spec.dims == 0 {
        // no document has given the field its dimensions yet
        return Ok(out);
    }
    let now = now_secs();
    if LAST_KNN.load(std::sync::atomic::Ordering::Relaxed) != now {
        LAST_KNN.store(now, std::sync::atomic::Ordering::Relaxed);
    }
    if let Some(path) = &f.nested {
        match ctx.scope_path() {
            Some(p) if p == path => return nearest_objects(ctx, q, f, spec, sim, path),
            None if q.section => return holders(ctx, q, path),
            // (objects of another level than the query's match nothing)
            _ => return Ok(out),
        }
    }
    // (stage timers read the clock only when the request is traced; the segments' jobs run on pool threads)
    let trace = crate::obs::current();
    let t_shard = crate::obs::clock(&trace);
    let qv = QueryVec::new(spec, &q.vector).map_err(query_error)?;
    let k = match (q.k, q.num_candidates) {
        _ if spec.flat => usize::MAX,
        (Some(k), _) => k,
        (None, Some(c)) => c.min(ctx.knn.k),
        (None, None) => ctx.knn.k.max(q.least),
    };
    if k == 0 {
        return Ok(out);
    }
    // candidates of a graph search per segment: `num_candidates`, by default 1.5 `k` as in Elasticsearch
    let ef = q
        .num_candidates
        .unwrap_or_else(|| k.saturating_add(k / 2))
        .max(k)
        .min(MAX_CANDIDATES);
    // candidates found on int8 vectors that are scored exactly: the best `num_candidates` of the shard
    let rescore = ef;
    let threshold = q.similarity.map(|s| score_threshold(spec, sim, s));
    // segments are searched side by side, each keeping its own best `k`; the best `k` of these are the
    // shard's (the order of `Worst` is total: the same documents as one pass over all segments)
    let bases: Vec<i64> = segs
        .iter()
        .scan(0i64, |b, st| {
            let at = *b;
            *b += st.seg.rows as i64;
            Some(at)
        })
        .collect();
    let floor = hnsw::Floor::default();
    // the vectors and graphs of the segments, taken from the structure cache once per search and one after
    // another (the segments' searches side by side would contend for the cache's lock, and a segment searched
    // twice would take them twice)
    let load = |st: &SegState| -> EsResult<(Option<Arc<VecCol>>, Option<Arc<VecGraph>>)> {
        let Some(col) = st.seg.vector_col(f.col)? else {
            return Ok((None, None));
        };
        let graph = match spec.flat {
            true => None,
            false => st.seg.vector_graph(f.col)?,
        };
        Ok((Some(col), graph))
    };
    let t_load = crate::obs::clock(&trace);
    // (vectors still to be read from their files — the first search of the segments — are read side by side)
    let unread: usize = match segs.len() {
        1 => 0,
        _ => segs
            .iter()
            .filter(|st| !st.seg.vector_col_cached(f.col))
            .filter_map(|st| st.seg.vectors.iter().find(|d| d.col == f.col))
            .map(|d| d.len as usize / 4 * 5)
            .sum(),
    };
    // Where they do not fit together a segment is searched after another, and its vectors are let go before those of the
    // next are read: what this search holds itself cannot be taken from the cache to make room.
    let apart = unread > 0 && !crate::memgov::has_room(unread);
    #[cfg(test)]
    let apart = apart || ONE_BY_ONE.get();
    let loaded: Vec<(Option<Arc<VecCol>>, Option<Arc<VecGraph>>)> = match unread > 0 {
        _ if apart => Vec::new(),
        true => {
            use rayon::prelude::*;
            let mode = crate::exec::Mode::current();
            segs.par_iter()
                .map(|st| mode.run(|| load(st)))
                .collect::<EsResult<_>>()?
        }
        false => segs.iter().map(load).collect::<EsResult<_>>()?,
    };
    crate::obs::stage(&trace, 2, "knn.load", t_load, || json!({"segments": segs.len()}));
    // one segment searched for `ef` candidates: its best scored exactly, or — searched on int8 vectors — its
    // candidates by their approximate similarities (comparable across segments), scored after all segments
    let one = |si: usize, ef: usize, floor: Option<&hnsw::Floor>| -> EsResult<Part> {
        let st = &segs[si];
        let (col, graph) = match loaded.get(si) {
            Some(l) => l.clone(),
            None => load(st)?,
        };
        let Some(col) = col else {
            return Ok(Part {
                best: Vec::new(),
                cands: None,
                exact: Vec::new(),
            });
        };
        let t_filter = crate::obs::clock(&trace);
        let mut allowed: Option<RoaringBitmap> = None;
        for fq in &q.filter {
            let docs = crate::exec::filter_docs(ctx, fq, st)?;
            allowed = Some(match allowed {
                Some(a) => a & docs,
                None => docs,
            });
        }
        if let Some(deleted) = &st.deletes {
            allowed = Some(match allowed {
                Some(a) => a - &**deleted,
                None => {
                    let mut live = RoaringBitmap::new();
                    live.insert_range(0..st.seg.rows);
                    live - &**deleted
                }
            });
        }
        if !q.filter.is_empty() || st.deletes.is_some() {
            crate::obs::stage(&trace, 2, "knn.filter", t_filter, || json!({"seg": si}));
        }
        let t_search = crate::obs::clock(&trace);
        let mut top = TopK::new(k);
        let base = bases[si];
        let mut scored = 0u64;
        let mut offer = |row: u32, score: f32| {
            if threshold.is_none_or(|t| score >= t) {
                top.offer(score, base + row as i64, si, row);
            }
        };
        let mut cands = Vec::new();
        let searched = graph.as_ref().and_then(|g| {
            graph_scores(
                &col,
                g,
                spec,
                sim,
                &qv,
                ef,
                allowed.as_ref(),
                floor,
                0,
                &mut cands,
                &mut offer,
            )
        });
        let (cands, quantized) = match searched {
            Some((n, quantized)) => {
                scored = n;
                (Some(cands), quantized)
            }
            None => {
                scan_scores(&col, spec, sim, &qv, allowed.as_ref(), |row, score| {
                    scored += 1;
                    offer(row, score)
                });
                (None, false)
            }
        };
        if let Some(Ok(mut counts)) = q.scored.as_ref().map(|c| c.lock()) {
            *counts.entry(Arc::as_ptr(&st.seg) as usize).or_default() += scored;
        }
        crate::obs::stage(
            &trace,
            2,
            "knn.search",
            t_search,
            || json!({"seg": si, "ef": ef, "scored": scored, "graph": cands.is_some()}),
        );
        let t_exact = crate::obs::clock(&trace);
        let exact = match (&cands, quantized) {
            (Some(c), true) => {
                let scores = exact_scores(&col, spec, sim, &qv, c);
                c.iter().map(|(_, ord)| col.row(*ord as usize)).zip(scores).collect()
            }
            _ => Vec::new(),
        };
        if quantized {
            crate::obs::stage(&trace, 2, "knn.rescore", t_exact, || json!({"seg": si}));
        }
        Ok(Part {
            best: top.heap.into_vec(),
            cands,
            exact,
        })
    };
    let run = |jobs: &[(usize, usize)], floor: &hnsw::Floor| -> Vec<(usize, EsResult<Part>)> {
        // (only a search for all `ef` candidates may raise the floor: its `ef`-th best bounds the shard's)
        let job = |&(i, e): &(usize, usize)| (i, one(i, e, (e == ef).then_some(floor)));
        if jobs.len() <= 1 || apart {
            return jobs.iter().map(job).collect();
        }
        // The jobs are taken from a queue in their order (largest segments first) by as many workers as the
        // pool has threads, the caller among them: a split of the list in halves, as a parallel iterator does,
        // leaves a large segment to wait behind another on the same thread.
        let next = std::sync::atomic::AtomicUsize::new(0);
        let slots: Vec<Mutex<Option<(usize, EsResult<Part>)>>> = jobs.iter().map(|_| Mutex::new(None)).collect();
        let work = || loop {
            let j = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let Some(spec) = jobs.get(j) else { break };
            let done = job(spec);
            if let Ok(mut slot) = slots[j].lock() {
                *slot = Some(done);
            }
        };
        // (the filters of the clause look at the clock of this search, and not at that of one whose thread helps)
        let mode = crate::exec::Mode::current();
        rayon::scope(|s| {
            for _ in 1..jobs.len().min(rayon::current_num_threads()) {
                s.spawn(|_| mode.run(work));
            }
            work();
        });
        slots
            .into_iter()
            .zip(jobs)
            .map(|(slot, &(i, _))| {
                let lost = || {
                    (
                        i,
                        Err(EsError::new(500, "exception", "a kNN segment search did not finish")),
                    )
                };
                slot.into_inner().ok().flatten().unwrap_or_else(lost)
            })
            .collect()
    };
    // As Lucene's optimistic search of many segments: a segment is first searched for its share of the
    // candidates (with a margin), and searched again for all of them only when its last candidate is still
    // among the best `ef` of the shard. Largest segments first: they raise the shared floor that cuts the
    // searches of the others short.
    let total = segs.iter().map(|st| st.seg.rows as f64).sum::<f64>().max(1.0);
    let share = |i: usize| -> usize {
        let p = segs[i].seg.rows as f64 / total;
        let e = ef as f64 * p + 16.0 * (ef as f64 * p * (1.0 - p)).sqrt();
        (e.ceil() as usize).clamp(k.min(ef), ef)
    };
    let mut order: Vec<usize> = (0..segs.len()).collect();
    order.sort_by_key(|&i| std::cmp::Reverse(segs[i].seg.rows));
    // (a segment scanned on its int8 form because its graph is not built yet costs the same for any number
    // of candidates: it is scanned for all of them at once)
    // (and one whose vectors are read for this search alone is not read twice)
    let unbuilt = |i: usize| match loaded.get(i) {
        Some(l) => l.1.as_ref().is_some_and(|g| g.graph.is_none()),
        None => true,
    };
    let first: Vec<(usize, usize)> = order
        .iter()
        .map(|&i| (i, if unbuilt(i) { ef } else { share(i) }))
        .collect();
    let mut parts = run(&first, &floor);
    let mut approx: Vec<f32> = Vec::new();
    for (_, p) in &parts {
        if let Ok(Part { cands: Some(c), .. }) = p {
            approx.extend(c.iter().map(|c| c.0));
        }
    }
    let bar = match approx.len() >= ef {
        true => *approx.select_nth_unstable_by(ef - 1, |a, b| b.total_cmp(a)).1,
        false => f32::NEG_INFINITY,
    };
    let again: Vec<(usize, usize)> = first
        .iter()
        .zip(&parts)
        .filter(|((_, e), (_, p))| {
            *e < ef
                && matches!(p, Ok(Part { cands: Some(c), .. }) if c.len() >= *e && c.last().is_some_and(|w| w.0 >= bar))
        })
        .map(|((i, _), _)| (*i, ef))
        .collect();
    let again_n = again.len();
    if !again.is_empty() {
        floor.raise(bar);
        for (i, p) in run(&again, &floor) {
            if let Some(slot) = parts.iter_mut().find(|q| q.0 == i) {
                slot.1 = p;
            }
        }
    }
    let t_select = crate::obs::clock(&trace);
    parts.sort_by_key(|p| p.0);
    let mut top = TopK::new(k);
    // the candidates found on int8 vectors: the shard's best `rescore` of them by similarity count, with the
    // exact scores their segments' jobs gave them
    let mut approx: Vec<(f32, usize, u32, (u32, f32))> = Vec::new();
    for (si, part) in parts {
        let part = part?;
        for w in part.best {
            top.offer(w.score, w.doc, w.seg, w.row);
        }
        if let (Some(cands), false) = (part.cands, part.exact.is_empty()) {
            approx.extend(cands.into_iter().zip(part.exact).map(|((a, ord), x)| (a, si, ord, x)));
        }
    }
    let cmp = |a: &(f32, usize, u32, (u32, f32)), b: &(f32, usize, u32, (u32, f32))| {
        b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2))
    };
    if approx.len() > rescore {
        approx.select_nth_unstable_by(rescore, cmp);
        approx.truncate(rescore);
    }
    for &(_, si, _, (row, score)) in &approx {
        if threshold.is_none_or(|t| score >= t) {
            top.offer(score, bases[si] + row as i64, si, row);
        }
    }
    let mut found = top.heap.into_vec();
    found.sort_unstable_by_key(|w| (w.seg, w.row));
    crate::memgov::take(found.len() * 8, "<knn>");
    for w in found {
        out.segs[w.seg].0.push(w.row);
        out.segs[w.seg].1.push(w.score);
    }
    crate::obs::stage(&trace, 2, "knn.select", t_select, || J::Null);
    crate::obs::stage(
        &trace,
        1,
        "knn.shard",
        t_shard,
        || json!({"segments": segs.len(), "again": again_n}),
    );
    Ok(out)
}

/// Whether a filter of a search for nearest objects is about the objects of `path` (or those inside them) and
/// not about their documents, as `NestedHelper` of Elasticsearch tells them apart.
fn about_objects(q: &Q, path: &str, mapping: &crate::mapping::Mapping) -> bool {
    let of = |field: &str| mapping.nested_chain(field).contains(&path);
    match q {
        Q::Bool {
            must, filter, should, ..
        } => {
            let about = |q: &Q| about_objects(q, path, mapping);
            match must.is_empty() && filter.is_empty() {
                true => !should.is_empty() && should.iter().all(about),
                false => must.iter().chain(filter).any(about),
            }
        }
        Q::Nested(n) => crate::nested::inside(&n.path, Some(path)),
        Q::Exists { field, .. } => of(field),
        Q::Named { query, .. } | Q::ScriptScore { query, .. } => about_objects(query, path, mapping),
        Q::ConstantScore { filter, .. } => about_objects(filter, path, mapping),
        Q::DisMax { queries, .. } => !queries.is_empty() && queries.iter().all(|q| about_objects(q, path, mapping)),
        other => other.searched_field().is_some_and(of),
    }
}

/// The nearest nested objects of the shard: of every enclosing object (or document) its nearest one, the best
/// `k` of these. With `exact` — every object that has a vector.
#[cold]
#[inline(never)]
fn nearest_objects(
    ctx: &ShardCtx<'_>,
    q: &KnnQ,
    f: &FieldDef,
    spec: &VecSpec,
    sim: Sim,
    path: &str,
) -> EsResult<ShardHits> {
    let segs = &ctx.snap.segs;
    let mut out = ShardHits {
        segs: vec![Default::default(); segs.len()],
    };
    let qv = QueryVec::new(spec, &q.vector).map_err(query_error)?;
    let k = match (q.k, q.num_candidates) {
        _ if spec.flat || q.exact => usize::MAX,
        (Some(k), _) => k,
        (None, Some(c)) => c.min(ctx.knn.k),
        (None, None) => ctx.knn.k.max(q.least),
    };
    if k == 0 {
        return Ok(out);
    }
    let ef = q
        .num_candidates
        .unwrap_or_else(|| k.saturating_add(k / 2))
        .max(k)
        .min(MAX_CANDIDATES);
    let threshold = q.similarity.map(|s| score_threshold(spec, sim, s));
    // the level the objects are gathered to, and where filters on what encloses them are evaluated
    let up = ctx.scope.as_ref().and_then(|s| s.up.as_deref());
    let documents = ShardCtx::new(ctx.index, ctx.root_snap(), ctx.mapping, false)
        .with_names(ctx.names())
        .with_runtime(&ctx.runtime);
    let own: Vec<bool> = q.filter.iter().map(|q| about_objects(q, path, ctx.mapping)).collect();
    let mut base = 0i64;
    let jobs: Vec<(usize, i64)> = segs
        .iter()
        .enumerate()
        .map(|(si, st)| {
            let at = base;
            base += st.seg.rows as i64;
            (si, at)
        })
        .collect();
    let one = |&(si, base): &(usize, i64)| -> EsResult<Vec<Worst>> {
        let st = &segs[si];
        let Some(col) = st.seg.vector_col(f.col)? else {
            return Ok(Vec::new());
        };
        let Some(root) = ctx.root_seg(st) else {
            return Ok(Vec::new());
        };
        let Some(ti) = root.seg.nested.iter().position(|t| Arc::ptr_eq(&t.seg, &st.seg)) else {
            return Ok(Vec::new());
        };
        let parents = crate::nested::join_rows(&root.seg, ti, up)?;
        let mut allowed: Option<RoaringBitmap> = None;
        let mut keep = |rows: RoaringBitmap| {
            allowed = Some(match allowed.take() {
                Some(a) => a & rows,
                None => rows,
            })
        };
        if let Some(deleted) = &root.deletes {
            let of = &root.seg.nested[ti].dir.root;
            keep(
                (0..st.seg.rows)
                    .filter(|r| !deleted.contains(of[*r as usize]))
                    .collect(),
            );
        }
        for (fq, own) in q.filter.iter().zip(&own) {
            if *own {
                keep(crate::exec::filter_docs(ctx, fq, st)?);
                continue;
            }
            let holders = match up {
                None => crate::exec::filter_docs(&documents, fq, root)?,
                Some(p) => match documents.table(p, root)? {
                    Some(t) => crate::exec::filter_docs(&t.ctx, fq, &t.st)?,
                    None => RoaringBitmap::new(),
                },
            };
            keep(
                (0..st.seg.rows)
                    .filter(|r| holders.contains(parents[*r as usize]))
                    .collect(),
            );
        }
        let passes = |score: f32| threshold.is_none_or(|t| score >= t);
        // (told of the segment of the documents, as the profile has those)
        let count = |n: u64| {
            if let Some(Ok(mut counts)) = q.scored.as_ref().map(|c| c.lock()) {
                *counts.entry(Arc::as_ptr(&root.seg) as usize).or_default() += n;
            }
        };
        let of_scan = || match &allowed {
            Some(a) => a.len().min(col.count as u64),
            None => col.count as u64,
        };
        let mut top = TopK::new(k);
        if q.exact {
            count(of_scan());
            scan_scores(&col, spec, sim, &qv, allowed.as_ref(), |row, score| {
                if passes(score) {
                    top.offer(score, base + row as i64, si, row);
                }
            });
            return Ok(top.heap.into_vec());
        }
        // the candidates of the graph: enough when they are of `k` parents, else every object is scored
        let mut found: Vec<(u32, f32)> = Vec::new();
        let graph = match spec.flat {
            true => None,
            false => st.seg.vector_graph(f.col)?,
        };
        // (where one parent has many objects near the vector, more of them are asked for before all are scored)
        let most = MAX_CANDIDATES.min(st.seg.rows as usize / 8);
        let widths = std::iter::successors(Some(ef), |ef| Some(ef * 4).filter(|e| *e <= most));
        let walked = graph.is_some_and(|g| {
            widths.into_iter().any(|ef| {
                found.clear();
                let mut cands = Vec::new();
                let done = graph_scores(
                    &col,
                    &g,
                    spec,
                    sim,
                    &qv,
                    ef,
                    allowed.as_ref(),
                    None,
                    0,
                    &mut cands,
                    |row, score| found.push((row, score)),
                );
                let Some((looked, quantized)) = done else {
                    return false;
                };
                count(looked);
                if quantized {
                    let exact = exact_scores(&col, spec, sim, &qv, &cands);
                    found = cands
                        .iter()
                        .zip(exact)
                        .map(|(c, x)| (col.row(c.1 as usize), x))
                        .collect();
                }
                found.sort_unstable_by_key(|c| c.0);
                let mut distinct: Vec<u32> = found.iter().map(|c| parents[c.0 as usize]).collect();
                distinct.dedup();
                distinct.len() >= k
            })
        });
        // rows come in order, the objects of one parent together
        let mut best: Option<(u32, u32, f32)> = None;
        let mut take = |row: u32, score: f32| {
            let parent = parents[row as usize];
            match &mut best {
                Some((p, r, s)) if *p == parent => {
                    if score > *s {
                        (*r, *s) = (row, score);
                    }
                }
                other => {
                    if let Some((_, r, s)) = other.replace((parent, row, score)) {
                        if passes(s) {
                            top.offer(s, base + r as i64, si, r);
                        }
                    }
                }
            }
        };
        match walked {
            true => found.iter().for_each(|(row, score)| take(*row, *score)),
            false => {
                count(of_scan());
                scan_scores(&col, spec, sim, &qv, allowed.as_ref(), take)
            }
        }
        if let Some((_, r, s)) = best.filter(|b| passes(b.2)) {
            top.offer(s, base + r as i64, si, r);
        }
        Ok(top.heap.into_vec())
    };
    let parts: Vec<Vec<Worst>> = {
        use rayon::prelude::*;
        let mode = crate::exec::Mode::current();
        jobs.par_iter().map(|j| mode.run(|| one(j))).collect::<EsResult<_>>()?
    };
    let mut top = TopK::new(k);
    for w in parts.into_iter().flatten() {
        top.offer(w.score, w.doc, w.seg, w.row);
    }
    let mut found = top.heap.into_vec();
    found.sort_unstable_by_key(|w| (w.seg, w.row));
    crate::memgov::take(found.len() * 8, "<knn>");
    for w in found {
        out.segs[w.seg].0.push(w.row);
        out.segs[w.seg].1.push(w.score);
    }
    Ok(out)
}

/// The documents of the nearest nested objects of `path` (a clause of the `knn` section on a nested field).
#[cold]
#[inline(never)]
fn holders(ctx: &ShardCtx<'_>, q: &KnnQ, path: &str) -> EsResult<ShardHits> {
    let mut out = ShardHits {
        segs: vec![Default::default(); ctx.snap.segs.len()],
    };
    let Some(objects) = ctx.child_ctx(path) else {
        return Ok(out);
    };
    let hits = shard_hits(&objects, q)?;
    for (st, to) in ctx.snap.segs.iter().zip(&mut out.segs) {
        let Some(ti) = st.seg.nested.iter().position(|t| t.dir.path == path) else {
            continue;
        };
        let table = &st.seg.nested[ti];
        let si = objects.snap.segs.iter().position(|s| Arc::ptr_eq(&s.seg, &table.seg));
        let Some((rows, scores)) = si.and_then(|i| hits.segs.get(i)) else {
            continue;
        };
        *to = (
            rows.iter().map(|r| table.dir.root[*r as usize]).collect(),
            scores.clone(),
        );
    }
    Ok(out)
}

/// The rows of a segment among nearest documents, as the result of a query on the segment.
fn seg_res(hits: Option<&(Vec<u32>, Vec<f32>)>, rows: u32, boost: f32, need: bool) -> Res {
    let Some((found, scores)) = hits else {
        return Res {
            docs: RoaringBitmap::new(),
            scores: need.then(|| vec![0.0; rows as usize]),
        };
    };
    let docs = RoaringBitmap::from_sorted_iter(found.iter().copied()).unwrap_or_default();
    let scores = need.then(|| {
        let mut s = vec![0f32; rows as usize];
        for (r, x) in found.iter().zip(scores) {
            s[*r as usize] = x * boost;
        }
        s
    });
    Res { docs, scores }
}

/// Evaluates a `knn` query on a segment: the segment's share of the nearest documents of the shard.
#[cold]
#[inline(never)]
pub fn eval_knn(ctx: &ShardCtx<'_>, q: &KnnQ, st: &SegState, need: bool) -> EsResult<Res> {
    let hits = shard_hits(ctx, q)?;
    let si = ctx.snap.segs.iter().position(|s| Arc::ptr_eq(&s.seg, &st.seg));
    Ok(seg_res(si.and_then(|i| hits.segs.get(i)), st.seg.rows, q.boost, need))
}

/// The nearest documents of the whole search to one clause of its `knn` section, by segment: found by a
/// first pass over the shards, matched (with their scores) by the search proper.
#[derive(Debug, Default)]
pub struct KnnDocs {
    segs: HashMap<usize, (Vec<u32>, Vec<f32>)>,
}

/// The rows of a segment among the nearest documents of a `knn` section, ascending, with the scores
/// [`eval_docs`] gives them (for the scorers of `exec::wand`).
pub fn seg_docs(d: &KnnDocs, st: &SegState) -> (Vec<u32>, Vec<f32>) {
    match d.segs.get(&(Arc::as_ptr(&st.seg) as usize)) {
        Some((rows, scores)) => (rows.clone(), scores.iter().map(|x| x * 1.0).collect()),
        None => (Vec::new(), Vec::new()),
    }
}

/// The rows of a segment among the nearest documents of the shard to a `knn` query, ascending, with the
/// scores [`eval_knn`] gives them (for the scorers of `exec::wand`).
pub fn seg_knn(ctx: &ShardCtx<'_>, q: &KnnQ, st: &SegState) -> EsResult<(Vec<u32>, Vec<f32>)> {
    let hits = shard_hits(ctx, q)?;
    let si = ctx.snap.segs.iter().position(|s| Arc::ptr_eq(&s.seg, &st.seg));
    Ok(match si.and_then(|i| hits.segs.get(i)) {
        Some((rows, scores)) => (rows.clone(), scores.iter().map(|x| x * q.boost).collect()),
        None => (Vec::new(), Vec::new()),
    })
}

#[cold]
#[inline(never)]
pub fn eval_docs(d: &KnnDocs, st: &SegState, need: bool) -> Res {
    seg_res(d.segs.get(&(Arc::as_ptr(&st.seg) as usize)), st.seg.rows, 1.0, need)
}

/// The hits of a shard for a query that is a `knn` clause, or the nearest documents of a `knn` section, as
/// they are: scored documents of each segment, without the dense score arrays the generic evaluation fills
/// (`None` — another query). The scores and the total are those of the evaluation ([`seg_res`]).
pub(crate) fn knn_topk(
    ctx: &ShardCtx<'_>,
    segs: &[SegState],
    shard_idx: usize,
    req: &SearchReq,
    k: usize,
) -> EsResult<Option<crate::exec::wand::TopScored>> {
    if req.knn.is_some() || req.rank.is_some() || req.dfs_collect.is_some() {
        return Ok(None);
    }
    let per_seg: Vec<Option<(&[u32], &[f32])>>;
    let hits;
    let boost = match &req.query {
        // (another query stands for it)
        Q::Knn(q) if !q.section && ctx.mapping.get(&q.field).is_some_and(crate::semantic::is_semantic) => {
            return Ok(None)
        }
        Q::Knn(q) => {
            hits = shard_hits(ctx, q)?;
            per_seg = segs
                .iter()
                .map(|st| {
                    let si = ctx.snap.segs.iter().position(|s| Arc::ptr_eq(&s.seg, &st.seg))?;
                    hits.segs.get(si).map(|(r, s)| (&r[..], &s[..]))
                })
                .collect();
            q.boost
        }
        Q::KnnDocs(d) => {
            per_seg = segs
                .iter()
                .map(|st| {
                    d.segs
                        .get(&(Arc::as_ptr(&st.seg) as usize))
                        .map(|(r, s)| (&r[..], &s[..]))
                })
                .collect();
            1.0
        }
        _ => return Ok(None),
    };
    let mut top = TopK::new(k);
    let mut found_n = 0u64;
    let mut max_score = f32::NEG_INFINITY;
    let mut doc_base = 0i64;
    for (si, (st, found)) in segs.iter().zip(per_seg).enumerate() {
        for (&row, &score) in found.into_iter().flat_map(|(r, s)| r.iter().zip(s)) {
            if !st.live(row) {
                continue;
            }
            let score = score * boost;
            max_score = max_score.max(score);
            found_n += 1;
            top.offer(score, doc_base + row as i64, si, row);
        }
        doc_base += st.seg.rows as i64;
    }
    let total = match req.track_total {
        Some(cap) => found_n.min(cap.saturating_add(1)),
        None => 0,
    };
    let cands = top
        .heap
        .into_iter()
        .map(|w| crate::search::Cand {
            keys: vec![crate::search::SK::Score(w.score)],
            shard_idx,
            seg: w.seg,
            row: w.row,
            score: w.score,
            doc: w.doc,
        })
        .collect();
    Ok(Some(crate::exec::wand::TopScored {
        total,
        cands,
        max_score,
    }))
}

/// The `knn` section of a search request.
#[derive(Debug)]
pub struct KnnSearch {
    /// clauses with their `_name`
    clauses: Vec<(Arc<KnnQ>, Option<String>)>,
    /// the request has a `query` as well: its score is added to those of the clauses
    with_query: bool,
}

/// Parses the `knn` section (an object or an array of them). `size` — of the request: the default `k`.
pub fn parse_section(v: &J, size: usize, with_query: bool) -> EsResult<Option<Arc<KnnSearch>>> {
    let items: Vec<&J> = match v {
        J::Array(a) => a.iter().collect(),
        J::Null => vec![],
        one => vec![one],
    };
    let mut clauses = Vec::with_capacity(items.len());
    let mut counted = 0;
    for item in items {
        let (mut q, name) = parse_knn(item, true)?;
        let k = q.k.unwrap_or(size);
        if k == 0 {
            return Err(EsError::illegal("[k] must be greater than 0"));
        }
        check_candidates(Some(k), q.num_candidates)?;
        q.k = Some(k);
        let q = Arc::new(q);
        // (the filters, as those of a `knn` query)
        crate::query::check_limits(&Q::Knn(q.clone()), 0, &mut counted)?;
        clauses.push((q, name));
    }
    Ok((!clauses.is_empty()).then(|| Arc::new(KnnSearch { clauses, with_query })))
}

/// Ranked documents of a first pass over the shards, with their scores, for the search proper to match.
pub(crate) fn docs_of(exec: &dyn ShardExec, page: &[crate::search::Cand]) -> EsResult<KnnDocs> {
    let mut docs = KnnDocs::default();
    for c in page {
        let seg = exec.seg_key(c.shard_idx, c.seg).ok_or_else(|| {
            EsError::unsupported(
                "the [knn] section of a search in cluster mode (the [knn] query of the query DSL is supported)",
            )
        })?;
        let e = docs.segs.entry(seg).or_default();
        e.0.push(c.row);
        e.1.push(c.score);
    }
    for (rows, scores) in docs.segs.values_mut() {
        let mut order: Vec<usize> = (0..rows.len()).collect();
        order.sort_unstable_by_key(|i| rows[*i]);
        *rows = order.iter().map(|i| rows[*i]).collect();
        *scores = order.iter().map(|i| scores[*i]).collect();
    }
    Ok(docs)
}

/// A search with a `knn` section. Each clause first finds its `k` nearest documents over all shards (every
/// shard returns its own nearest `k`, the best `k` of them remain); the search proper then matches these
/// documents with their similarity scores — together with the documents of `query`, whose scores add up.
#[cold]
#[inline(never)]
pub fn search(
    exec: &dyn ShardExec,
    req: &SearchReq,
    knn: &KnnSearch,
    pool: &rayon::ThreadPool,
    allow_partial: bool,
) -> EsResult<(J, Vec<crate::search::Cand>)> {
    let unsupported = || {
        EsError::unsupported(
            "the [knn] section of a search in cluster mode (the [knn] query of the query DSL is supported)",
        )
    };
    if !exec.pins_segments() {
        return Err(unsupported());
    }
    let mut should = Vec::with_capacity(knn.clauses.len() + 1);
    let passes = Some(req.passes.clone().unwrap_or_default());
    // of a profiled search: per clause, the first pass's answer and the vectors it scored by segment
    let mut profiles = Vec::new();
    for (clause, name) in &knn.clauses {
        if clause.boost < 0.0 {
            return Err(EsError::illegal(
                "negative [boost] are not allowed in [knn], use a value between 0 and 1 to deboost",
            ));
        }
        let k = clause.k.unwrap_or(req.size);
        let mut first = SearchReq::parse(&json!({"size": k, "_source": false, "track_total_hits": false}), &[])?;
        let scored = req.profile.then(|| Arc::new(Mutex::new(HashMap::new())));
        first.query = Q::Knn(match &scored {
            None => clause.clone(),
            Some(_) => Arc::new(KnnQ {
                scored: scored.clone(),
                ..(**clause).clone()
            }),
        });
        first.profile = req.profile;
        // (the first pass's response is read only when profiling)
        first.page_only = !req.profile;
        first.deadline = req.deadline;
        first.until = req.until;
        first.passes = passes.clone();
        // (the boosts of the indices are of the query these documents go into)
        first.runtime = req.runtime.clone();
        let trace = crate::obs::current();
        let t_first = crate::obs::clock(&trace);
        let (first_out, nearest) = crate::search::search_with(exec, &first, pool, allow_partial)?;
        crate::obs::stage(&trace, 1, "knn.first_pass", t_first, || json!({"hits": nearest.len()}));
        if let Some(scored) = scored {
            profiles.push((clause.clone(), first_out, scored));
        }
        let docs = docs_of(exec, &nearest)?;
        let q = Q::KnnDocs(Arc::new(docs));
        should.push(match name {
            Some(name) => Q::Named {
                name: name.clone(),
                query: Box::new(q),
            },
            None => q,
        });
    }
    if knn.with_query {
        should.push(req.query.clone());
    }
    let mut second = req.clone();
    second.knn = None;
    second.passes = passes;
    for inner in knn.clauses.iter().filter_map(|(c, _)| c.inner.as_ref()) {
        second.inner.push(inner.clone());
        second.has_nested = true;
    }
    // a search with a `knn` section scores its text queries with the statistics of all shards
    second.dfs = exec.all_segments().map(Arc::new);
    second.query = if should.len() == 1 {
        should.pop().unwrap_or(Q::MatchNone)
    } else {
        Q::Bool {
            must: vec![],
            filter: vec![],
            should,
            must_not: vec![],
            msm: None,
            boost: 1.0,
        }
    };
    let trace = crate::obs::current();
    let t_second = crate::obs::clock(&trace);
    let (mut out, page) = crate::search::search_with(exec, &second, pool, allow_partial)?;
    crate::obs::stage(&trace, 1, "knn.second_pass", t_second, || json!({"hits": page.len()}));
    if let Some(shards) = out.pointer_mut("/profile/shards").and_then(|s| s.as_array_mut()) {
        for (i, shard) in shards.iter_mut().enumerate() {
            let clauses: Vec<J> = profiles
                .iter()
                .map(|(clause, first_out, scored)| {
                    // the segments of the shard are numbered from 0 without gaps
                    let counts = scored.lock().map(|c| c.clone()).unwrap_or_default();
                    let operations: u64 = (0..)
                        .map_while(|seg| exec.seg_key(i, seg))
                        .filter_map(|key| counts.get(&key))
                        .sum();
                    let nanos = first_out
                        .pointer(&format!("/profile/shards/{i}/searches/0/query/0/time_in_nanos"))
                        .cloned()
                        .unwrap_or(json!(0));
                    let mut query = first_out
                        .pointer(&format!("/profile/shards/{i}/searches/0/query/0"))
                        .cloned()
                        .unwrap_or(json!({}));
                    query["type"] = json!("KnnVectorQuery");
                    query["description"] = json!(format!("the nearest vectors of [{}]", clause.field));
                    json!({
                        "vector_operations_count": operations,
                        "query": [query],
                        "rewrite_time": 0,
                        "collector": [{"name": "TopScoreDocCollector", "reason": "search_top_hits", "time_in_nanos": nanos}]
                    })
                })
                .collect();
            let dfs = json!({
                "statistics": {
                    "type": "statistics", "description": "collect term statistics", "time_in_nanos": 0,
                    "breakdown": {
                        "term_statistics": 0, "collection_statistics": 0, "collection_statistics_count": 0,
                        "create_weight": 0, "term_statistics_count": 0, "rewrite_count": 0,
                        "create_weight_count": 1, "rewrite": 0
                    }
                },
                "knn": clauses
            });
            // printed before the searches, as Elasticsearch does
            if let Some(o) = shard.as_object_mut() {
                let rest: Vec<(String, J)> = ["searches", "aggregations"]
                    .iter()
                    .filter_map(|k| o.remove(*k).map(|v| (k.to_string(), v)))
                    .collect();
                o.insert("dfs".into(), dfs);
                o.extend(rest);
            }
        }
    }
    Ok((out, page))
}

// ------------------------------------------------------------------ what a vector field refuses

/// The error of a query kind that has no meaning on a vector field.
#[cold]
#[inline(never)]
pub fn no_query(f: &FieldDef, kind: &str) -> EsError {
    let reason = match kind {
        "term" => format!("Field [{}] of type [dense_vector] doesn't support term queries", f.path),
        "prefix" | "wildcard" => {
            return EsError::new(
                400,
                "query_shard_exception",
                format!(
                    "Can only use {kind} queries on keyword, text and wildcard fields - not on [{}] which is of type \
                     [dense_vector]",
                    f.path
                ),
            )
        }
        "regexp" => {
            return EsError::new(
                400,
                "query_shard_exception",
                format!(
                    "Can only use regexp queries on keyword and text fields - not on [{}] which is of type \
                     [dense_vector]",
                    f.path
                ),
            )
        }
        "fuzzy" => format!(
            "Can only use fuzzy queries on keyword and text fields - not on [{}] which is of type [dense_vector]",
            f.path
        ),
        other => format!(
            "Field [{}] of type [dense_vector] does not support {other} queries",
            f.path
        ),
    };
    query_error(reason)
}

#[cold]
#[inline(never)]
pub fn no_sort(field: &str) -> EsError {
    EsError::illegal(format!("Field [{field}] of type [dense_vector] doesn't support sort"))
}

#[cold]
#[inline(never)]
pub fn no_agg(field: &str, agg: &str, agg_name: &str) -> EsError {
    EsError::illegal(match agg {
        "cardinality" => format!("Cardinality aggregation [{agg_name}] does not support vector fields"),
        "terms" | "value_count" | "missing" | "rare_terms" | "significant_terms" | "composite" | "multi_terms" => {
            "String representation of doc values for vector fields is not supported".to_string()
        }
        other => format!("Field [{field}] of type [dense_vector] is not supported for aggregation [{other}]"),
    })
}

// ------------------------------------------------------------------ scripts

/// A vector function of a script: `cosineSimilarity(params.q, 'field')` and the like.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VecFn {
    Cosine,
    Dot,
    L1,
    L2,
    Hamming,
}

impl VecFn {
    pub fn parse(name: &str) -> Option<VecFn> {
        Some(match name {
            "cosineSimilarity" => VecFn::Cosine,
            "dotProduct" => VecFn::Dot,
            "l1norm" => VecFn::L1,
            "l2norm" => VecFn::L2,
            "hamming" => VecFn::Hamming,
            _ => return None,
        })
    }
}

/// The vectors of a field in one segment, as a script reads them.
pub struct ScriptVec {
    path: String,
    spec: VecSpec,
    col: Option<Arc<VecCol>>,
}

/// A single-precision result as the number a script goes on with: the double that prints like the float
/// (Elasticsearch returns a float here, and prints it as one).
fn float_value(x: f32) -> f64 {
    crate::util_fmt::float_digits(x)
}

/// The reason of the error a vector function gets in a script that does not compute a score.
pub const NOT_A_SCORE_SCRIPT: &str = "compile error: vector functions are only available in score scripts";

/// Scripts are compiled on the shards in Elasticsearch: the refusal of a vector function comes back as a
/// shard failure, not as an error of the request.
#[cold]
#[inline(never)]
pub fn request_error(e: EsError, index: Option<&str>) -> EsError {
    if e.typ == "script_exception" && e.reason == NOT_A_SCORE_SCRIPT {
        return EsError::shard_failure(e, index.unwrap_or("_all"));
    }
    e
}

fn script_error(reason: impl std::fmt::Display) -> EsError {
    EsError::new(400, "script_exception", format!("runtime error: {reason}"))
}

impl ScriptVec {
    pub fn new(f: &FieldDef, spec: &VecSpec, st: &SegState) -> EsResult<ScriptVec> {
        Ok(ScriptVec {
            path: f.path.clone(),
            spec: spec.clone(),
            col: st.seg.vector_col(f.col)?,
        })
    }

    /// Whether the row has a vector.
    pub fn has(&self, row: u32) -> bool {
        self.col.as_ref().is_some_and(|c| c.ord(row).is_some())
    }

    /// The vectors, for a compiled script ([`FastVec`]).
    pub fn fast_col(&self) -> Option<Arc<VecCol>> {
        self.col.clone()
    }

    /// The vector of a row as a script has it, and whether its elements are floats (0), bytes (1) or bits (2).
    pub fn values(&self, row: u32) -> Option<(Vec<f32>, u8)> {
        let c = self.col.as_ref()?;
        let o = c.ord(row)?;
        let at = o * c.width..(o + 1) * c.width;
        Some(match &c.data {
            // the stored vector times its length is the vector the document gave
            VecData::F32(v) => (v[at].iter().map(|x| x * c.mag(o)).collect(), 0),
            VecData::I8(v) => (v[at].iter().map(|x| *x as f32).collect(), 1),
            VecData::Bits(v) => (v[at].iter().map(|x| *x as i8 as f32).collect(), 2),
        })
    }

    fn at(&self, row: u32) -> EsResult<(&VecCol, usize)> {
        self.col
            .as_deref()
            .and_then(|c| c.ord(row).map(|o| (c, o)))
            .ok_or_else(|| {
                script_error(format!(
                    "A document doesn't have a value for a vector field! Use doc[<field>].size()==0 to check if a \
                     document is missing a field! [{}]",
                    self.path
                ))
            })
    }

    /// `doc['field'].magnitude`
    pub fn magnitude(&self, row: u32) -> EsResult<f64> {
        let (c, o) = self.at(row)?;
        let at = o * c.width..(o + 1) * c.width;
        Ok(float_value(match &c.data {
            // a normalised vector has its length stored; one stored as given counts as a unit vector
            VecData::F32(_) if self.spec.sim == Some(Sim::Cosine) => c.mag(o),
            VecData::F32(v) => (dot(&v[at.clone()], &v[at]) as f64).sqrt() as f32,
            VecData::I8(v) => (dot_i8(&v[at.clone()], &v[at]) as f64).sqrt() as f32,
            VecData::Bits(v) => (v[at].iter().map(|b| b.count_ones()).sum::<u32>() as f64).sqrt() as f32,
        }))
    }

    /// `doc['field'].vectorValue[i]`
    pub fn element(&self, row: u32, i: f64) -> EsResult<f64> {
        let (c, o) = self.at(row)?;
        if i < 0.0 || i.fract() != 0.0 || i as usize >= c.width {
            return Err(script_error(format!("Index {i} out of bounds for length {}", c.width)));
        }
        let at = o * c.width + i as usize;
        Ok(match &c.data {
            VecData::F32(v) => float_value(v[at] * c.mag(o)),
            VecData::I8(v) => v[at] as f64,
            VecData::Bits(v) => v[at] as i8 as f64,
        })
    }

    /// A vector function over the vector of the row and the query vector `q` (a list of numbers, or the
    /// hexadecimal form of bytes).
    pub fn call(&self, func: VecFn, row: u32, q: &crate::script::Val) -> EsResult<f64> {
        use crate::script::Val as S;
        let (c, o) = self.at(row)?;
        let w = c.width;
        let at = o * w..(o + 1) * w;
        let bits = if self.spec.elem == Elem::Bit { 8 } else { 1 };
        let dims = |got: usize| -> EsResult<()> {
            if got != w {
                return Err(script_error(format!(
                    "The query vector has a different number of dimensions [{}] than the document vectors [{}].",
                    got * bits,
                    w * bits
                )));
            }
            Ok(())
        };
        match &c.data {
            VecData::F32(data) => {
                let S::List(q) = q else {
                    return Err(script_error(
                        "the query vector of a float field must be a list of numbers",
                    ));
                };
                dims(q.len())?;
                if func == VecFn::Hamming {
                    return Err(script_error(
                        "hamming distance is only supported for byte or bit vectors",
                    ));
                }
                // the stored vector times its length is the vector the document gave
                let mag = c.mag(o);
                let doc = data[at].iter().map(|x| x * mag);
                let pairs = q.iter().map(|x| *x as f32).zip(doc);
                Ok(match func {
                    VecFn::Dot => pairs.fold(0f32, |s, (a, b)| s + a * b) as f64,
                    VecFn::Cosine => {
                        let q = unit(&q.iter().map(|x| *x as f32).collect::<Vec<_>>());
                        let (mut ab, mut bb) = (0f32, 0f32);
                        for (a, (_, b)) in q.iter().zip(pairs) {
                            ab += a * b;
                            bb += b * b;
                        }
                        ab as f64 / ((bb as f64).sqrt() as f32) as f64
                    }
                    VecFn::L1 => pairs.fold(0f64, |s, (a, b)| s + (a - b).abs() as f64),
                    VecFn::L2 => (pairs.fold(0f32, |s, (a, b)| s + (a - b) * (a - b)) as f64).sqrt(),
                    VecFn::Hamming => 0.0,
                })
            }
            VecData::I8(_) | VecData::Bits(_) => {
                // the query as bytes
                let mut qb: Vec<u8> = Vec::new();
                match q {
                    S::List(l) => {
                        for x in l.iter() {
                            if x.fract() != 0.0 || !(-128.0..=127.0).contains(x) {
                                return Err(script_error(format!(
                                    "element_type [{}] vectors only support integers between [-128, 127] but found \
                                     [{x}]",
                                    self.spec.elem.name()
                                )));
                            }
                            qb.push(*x as i8 as u8);
                        }
                    }
                    S::Str(s) => {
                        qb = hex(s).map_err(|_| {
                            script_error(format!("failed to parse hex string [{}]", crate::util::shortened(s)))
                        })?
                    }
                    _ => {
                        return Err(script_error(
                            "the query vector must be a list of numbers or a hex string",
                        ))
                    }
                }
                dims(qb.len())?;
                let owned: Vec<u8>;
                let doc: &[u8] = match &c.data {
                    VecData::Bits(v) => &v[at],
                    VecData::I8(v) => {
                        owned = v[at].iter().map(|x| *x as u8).collect();
                        &owned
                    }
                    VecData::F32(_) => return Ok(0.0),
                };
                let ham = hamming(&qb, doc) as f64;
                if func == VecFn::Hamming {
                    return Ok(ham);
                }
                if self.spec.elem == Elem::Bit {
                    return match func {
                        VecFn::L1 => Ok(ham),
                        VecFn::L2 => Ok(ham.sqrt()),
                        _ => Err(script_error("this vector function is not supported for bit vectors")),
                    };
                }
                let pairs = qb
                    .iter()
                    .map(|x| *x as i8 as i32)
                    .zip(doc.iter().map(|x| *x as i8 as i32));
                Ok(match func {
                    VecFn::Dot => pairs.map(|(a, b)| a * b).sum::<i32>() as f64,
                    VecFn::Cosine => {
                        let (mut ab, mut aa, mut bb) = (0i32, 0i32, 0i32);
                        for (a, b) in pairs {
                            ab += a * b;
                            aa += a * a;
                            bb += b * b;
                        }
                        ab as f64 / ((aa as f64).sqrt() as f32 * (bb as f64).sqrt() as f32) as f64
                    }
                    VecFn::L1 => pairs.map(|(a, b)| (a - b).abs()).sum::<i32>() as f64,
                    VecFn::L2 => (pairs.map(|(a, b)| (a - b) * (a - b)).sum::<i32>() as f64).sqrt(),
                    VecFn::Hamming => ham,
                })
            }
        }
    }
}

/// A query vector of `cosineSimilarity` with the length 1, in the single precision Elasticsearch computes it in.
pub fn unit(q: &[f32]) -> Vec<f32> {
    let len = q.iter().map(|x| *x as f64 * *x as f64).sum::<f64>().sqrt() as f32;
    q.iter().map(|x| x / len).collect()
}

/// A vector function of a constant query vector over the float vectors of a segment, for a compiled script:
/// the numbers of [`ScriptVec::call`] — the same single-precision sums in the same order — computed for a batch
/// of rows at once (several rows interleaved, so that the sums of different rows proceed side by side).
pub struct FastVec {
    func: VecFn,
    q: Vec<f32>,
    col: Arc<VecCol>,
}

impl FastVec {
    /// `None` — not a float field, another number of dimensions, or a function `call` refuses: the interpreter
    /// runs the script and gives the error.
    pub fn new(func: VecFn, q: &[f64], col: Arc<VecCol>) -> Option<FastVec> {
        if !matches!(col.data, VecData::F32(_)) || q.len() != col.width || func == VecFn::Hamming {
            return None;
        }
        let q: Vec<f32> = q.iter().map(|x| *x as f32).collect();
        let q = if func == VecFn::Cosine { unit(&q) } else { q };
        Some(FastVec { func, q, col })
    }

    /// The function for one row; `None` — the row has no vector.
    pub fn at(&self, row: u32) -> Option<f64> {
        let ord = self.col.ord(row)?;
        let mut out = [0f64];
        self.score(&[ord], &mut out);
        Some(out[0])
    }

    /// The function for many rows; a row without a vector is marked not `ok`.
    pub fn many(&self, rows: &[u32], ok: &mut [bool]) -> Vec<f64> {
        let mut out = vec![0f64; rows.len()];
        let mut ords = Vec::with_capacity(rows.len());
        let mut at = Vec::with_capacity(rows.len());
        for (i, r) in rows.iter().enumerate() {
            match self.col.ord(*r) {
                Some(o) => {
                    ords.push(o);
                    at.push(i);
                }
                None => ok[i] = false,
            }
        }
        if at.len() == rows.len() {
            self.score(&ords, &mut out);
        } else {
            let mut part = vec![0f64; ords.len()];
            self.score(&ords, &mut part);
            for (i, x) in at.into_iter().zip(part) {
                out[i] = x;
            }
        }
        out
    }

    fn score(&self, ords: &[usize], out: &mut [f64]) {
        let VecData::F32(data) = &self.col.data else { return };
        let w = self.col.width;
        let q = &self.q[..];
        let scaled = self.col.mags.is_some();
        const LANES: usize = 8;
        for (os, outs) in ords.chunks(LANES).zip(out.chunks_mut(LANES)) {
            let n = os.len();
            let mut docs: [&[f32]; LANES] = [&[]; LANES];
            let mut mags = [1f32; LANES];
            for j in 0..n {
                docs[j] = &data[os[j] * w..(os[j] + 1) * w];
                mags[j] = self.col.mag(os[j]);
            }
            for j in n..LANES {
                docs[j] = docs[0];
            }
            // (slices of known length: the loops below index without bounds checks)
            let docs = docs.map(|d| &d[..w]);
            let q = &q[..w];
            // the element of the document as `call` reads it: times its length when it was normalised
            let el = |j: usize, i: usize| if scaled { docs[j][i] * mags[j] } else { docs[j][i] };
            match self.func {
                VecFn::Dot => {
                    let mut s = [0f32; LANES];
                    for i in 0..w {
                        for j in 0..LANES {
                            s[j] += q[i] * el(j, i);
                        }
                    }
                    for j in 0..n {
                        outs[j] = s[j] as f64;
                    }
                }
                VecFn::Cosine => {
                    let (mut ab, mut bb) = ([0f32; LANES], [0f32; LANES]);
                    for i in 0..w {
                        for j in 0..LANES {
                            let b = el(j, i);
                            ab[j] += q[i] * b;
                            bb[j] += b * b;
                        }
                    }
                    for j in 0..n {
                        outs[j] = ab[j] as f64 / ((bb[j] as f64).sqrt() as f32) as f64;
                    }
                }
                VecFn::L1 => {
                    let mut s = [0f64; LANES];
                    for i in 0..w {
                        for j in 0..LANES {
                            s[j] += (q[i] - el(j, i)).abs() as f64;
                        }
                    }
                    outs[..n].copy_from_slice(&s[..n]);
                }
                VecFn::L2 => {
                    let mut s = [0f32; LANES];
                    for i in 0..w {
                        for j in 0..LANES {
                            let d = q[i] - el(j, i);
                            s[j] += d * d;
                        }
                    }
                    for j in 0..n {
                        outs[j] = (s[j] as f64).sqrt();
                    }
                }
                VecFn::Hamming => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(dims: u32, elem: Elem, sim: Option<Sim>) -> VecSpec {
        VecSpec {
            dims,
            elem,
            sim,
            default_options: true,
            flat: false,
        }
    }

    #[test]
    fn distances() {
        let a: Vec<f32> = (0..19).map(|i| i as f32 * 0.5).collect();
        let b: Vec<f32> = (0..19).map(|i| 3.0 - i as f32).collect();
        let naive_dot: f32 = a.iter().zip(&b).map(|(x, y)| x * y).sum();
        let naive_l2: f32 = a.iter().zip(&b).map(|(x, y)| (x - y) * (x - y)).sum();
        assert_eq!(dot(&a, &b), naive_dot);
        assert_eq!(square_distance(&a, &b), naive_l2);
        assert_eq!(
            dot_i8(&[1, -2, 127, -128], &[3, 4, 127, -128]),
            3 - 8 + 127 * 127 + 128 * 128
        );
        assert_eq!(square_distance_i8(&[1, -2, 127], &[3, 4, -128]), 4 + 36 + 255 * 255);
        assert_eq!(hamming(&[0xff, 0x00, 0x0f], &[0x00, 0x00, 0xff]), 12);
        let long: Vec<u8> = (0..21).collect();
        let other: Vec<u8> = (0..21).map(|i| i ^ 0b101).collect();
        assert_eq!(hamming(&long, &other), 42);
        assert_eq!(scale_inner_product(3.0), 4.0);
        assert_eq!(scale_inner_product(-3.0), 0.25);
    }

    /// Scores of the similarities, against values Elasticsearch 9.5.7 returns.
    #[test]
    fn byte_kernels_are_exact() {
        let mut x = 3u64;
        let mut r = || {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (x >> 56) as u8 as i8
        };
        for n in [0usize, 1, 15, 16, 17, 32, 48, 80, 96, 100, 1024] {
            let mut a: Vec<i8> = (0..n).map(|_| r()).collect();
            let b: Vec<i8> = (0..n).map(|_| r()).collect();
            if n > 0 {
                a[0] = -128;
            }
            let dot: i32 = a.iter().zip(&b).map(|(x, y)| *x as i32 * *y as i32).sum();
            let l2: i32 = a.iter().zip(&b).map(|(x, y)| (*x as i32 - *y as i32).pow(2)).sum();
            assert_eq!(dot_i8(&a, &b), dot, "{n}");
            assert_eq!(square_distance_i8(&a, &b), l2, "{n}");
            assert_eq!(dot_i8(&a, &a), a.iter().map(|x| *x as i32 * *x as i32).sum::<i32>());
        }
    }

    #[test]
    fn graph_search_finds_what_the_scan_finds() {
        let (n, w) = (6000usize, 16usize);
        let mut x = 7u64;
        let mut r = || {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as f32) / (1u64 << 31) as f32 - 0.5
        };
        let floats: Vec<f32> = (0..n * w).map(|_| r()).collect();
        let col = VecCol {
            width: w,
            count: n,
            data: VecData::F32(floats.clone()),
            rows: None,
            mags: None,
        };
        for sim in [Sim::DotProduct, Sim::L2Norm] {
            let s = spec(w as u32, Elem::Float, Some(sim));
            // as a segment builds and reads it: on the int8 form of the vectors
            let (scale, q8) = quantize(&floats, w);
            let space = FieldSpace::new(SpaceData::I8(&q8), w, n, quantized_sim(sim));
            let graph = VecGraph {
                graph: Some(hnsw::build(
                    &space,
                    hnsw::Params {
                        m: 16,
                        ef_construction: 100,
                    },
                    1,
                )),
                quant: Some((scale, q8.clone())),
            };
            let (mut hits, mut total) = (0, 0);
            for qi in 0..40 {
                let qv: Vec<f32> = (0..w).map(|_| r()).collect();
                let q = QueryVec::F32(qv);
                let mut exact = Vec::new();
                scan_scores(&col, &s, sim, &q, None, |row, sc| exact.push((sc, row)));
                exact.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
                let mut found = Vec::new();
                let allowed: RoaringBitmap = (0..n as u32).filter(|r| qi % 2 == 0 || r % 3 != 0).collect();
                let filter = (qi % 2 == 1).then_some(&allowed);
                // (a search of 300 candidates scans these 6000 vectors on their int8 form)
                let ef = if qi % 4 < 2 { 50 } else { 300 };
                graph_scores(
                    &col,
                    &graph,
                    &s,
                    sim,
                    &q,
                    ef,
                    filter,
                    None,
                    30,
                    &mut Vec::new(),
                    |row, sc| found.push((sc, row)),
                )
                .unwrap();
                assert!(found.len() <= 30);
                let want: Vec<(f32, u32)> = exact
                    .into_iter()
                    .filter(|(_, row)| filter.is_none_or(|a| a.contains(*row)))
                    .take(10)
                    .collect();
                for (sc, row) in &found {
                    // a document found through the graph scores what the scan gives it
                    if let Some(e) = want.iter().find(|e| e.1 == *row) {
                        assert_eq!(e.0, *sc);
                    }
                    assert!(filter.is_none_or(|a| a.contains(*row)));
                }
                hits += want.iter().filter(|e| found.iter().any(|f| f.1 == e.1)).count();
                total += want.len();
            }
            assert!(hits * 100 >= total * 97, "{sim:?}: recall {hits}/{total}");
            // the file form
            let mut bytes = Vec::new();
            graph.graph.as_ref().unwrap().encode(&mut bytes);
            assert_eq!(hnsw::Graph::decode(&bytes).map(|g| g.len()), Some(n));
        }
    }

    /// A segment whose graph is not built yet is scanned on the int8 form of its vectors: its best are what an
    /// exact scan finds, scored exactly; vectors of another element type are left to the exact scan.
    #[test]
    fn a_segment_without_its_graph_yet_is_scanned_on_its_int8_form() {
        let (n, w) = (5000usize, 32usize);
        let mut x = 11u64;
        let mut r = || {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as f32) / (1u64 << 31) as f32 - 0.5
        };
        let floats: Vec<f32> = (0..n * w).map(|_| r()).collect();
        let col = VecCol {
            width: w,
            count: n,
            data: VecData::F32(floats.clone()),
            rows: None,
            mags: None,
        };
        let form = scan_form(Some(&col));
        assert!(form.graph.is_none());
        assert_eq!(
            form.quant.clone(),
            Some(quantize(&floats, w)),
            "the form the graph will have"
        );
        for sim in [Sim::DotProduct, Sim::L2Norm] {
            let s = spec(w as u32, Elem::Float, Some(sim));
            let (mut hits, mut total) = (0, 0);
            for _ in 0..20 {
                let q = QueryVec::F32((0..w).map(|_| r()).collect());
                let mut exact = Vec::new();
                scan_scores(&col, &s, sim, &q, None, |row, sc| exact.push((sc, row)));
                exact.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
                let (mut found, mut cands) = (Vec::new(), Vec::new());
                let (scored, quantized) =
                    graph_scores(&col, &form, &s, sim, &q, 100, None, None, 100, &mut cands, |row, sc| {
                        found.push((sc, row))
                    })
                    .unwrap();
                assert!(quantized);
                assert_eq!(scored, n as u64, "every vector is scanned");
                assert_eq!(cands.len(), 100);
                for (sc, row) in &found {
                    let e = exact.iter().find(|e| e.1 == *row).unwrap();
                    assert_eq!(e.0, *sc, "scored exactly");
                }
                hits += exact[..10].iter().filter(|e| found.iter().any(|f| f.1 == e.1)).count();
                total += 10;
            }
            assert!(hits * 100 >= total * 99, "{sim:?}: recall {hits}/{total}");
        }
        let bytes = VecCol {
            width: w,
            count: n,
            data: VecData::I8(vec![1; n * w]),
            rows: None,
            mags: None,
        };
        let form = scan_form(Some(&bytes));
        let s = spec(w as u32, Elem::Byte, Some(Sim::DotProduct));
        let q = QueryVec::new(&s, &json!(vec![1; w])).unwrap();
        assert!(graph_scores(
            &bytes,
            &form,
            &s,
            Sim::DotProduct,
            &q,
            10,
            None,
            None,
            10,
            &mut Vec::new(),
            |_, _| {}
        )
        .is_none());
    }

    #[test]
    fn vectors_leave_the_source_and_come_back() {
        let src = br#"{"a": "x\"}", "v" : [1.5, -2, 3e-1], "n": {"v": [1]}, "z": null}"#;
        let found = top_members(src, &["v", "z"]).unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(&src[found[0].1.clone()], b"[1.5, -2, 3e-1]");
        assert_eq!(&src[found[1].1.clone()], b"null");
        assert_eq!(top_members(b"{}", &["v"]), Some(vec![]));
        assert_eq!(top_members(b"[1]", &["v"]), None);
        assert_eq!(top_members(br#"{"v": [1}"#, &["v"]), None);
    }

    #[test]
    fn scores_match_the_reference() {
        let score = |spec: &VecSpec, doc: J, query: J| -> f32 {
            let raw = parse_raw(spec.elem, Some(spec.width()), &doc).unwrap();
            let mut buf = FieldBuf::new(1, spec.elem, spec.width());
            buf.push(0, &stored_form(spec, raw, |_| String::new()).unwrap());
            let col = VecCol {
                width: buf.width,
                count: 1,
                data: match spec.elem {
                    Elem::Float => VecData::F32(buf.floats.clone()),
                    Elem::Byte => VecData::I8(buf.bytes.iter().map(|b| *b as i8).collect()),
                    Elem::Bit => VecData::Bits(buf.bytes.clone()),
                },
                rows: None,
                mags: None,
            };
            let q = QueryVec::new(spec, &query).unwrap();
            let mut got = f32::NAN;
            scan_scores(&col, spec, spec.sim.unwrap(), &q, None, |_, s| got = s);
            got
        };
        let l2 = spec(3, Elem::Float, Some(Sim::L2Norm));
        assert_eq!(score(&l2, json!([1, 2, 3]), json!([1, 2, 5])), 0.2);
        let cos = spec(2, Elem::Float, Some(Sim::Cosine));
        assert_eq!(score(&cos, json!([3, 0]), json!([0, 2])), 0.5);
        assert_eq!(score(&cos, json!([3, 0]), json!([5, 0])), 1.0);
        let mip = spec(2, Elem::Float, Some(Sim::MaxInnerProduct));
        assert_eq!(score(&mip, json!([3, 1]), json!([2, 1])), 8.0);
        assert_eq!(score(&mip, json!([3, 1]), json!([-2, -1])), 0.125);
        let bdot = spec(4, Elem::Byte, Some(Sim::DotProduct));
        assert_eq!(
            score(&bdot, json!([1, 2, 3, 4]), json!([4, 3, 2, 1])),
            0.5 + 20.0 / (4.0 * 32768.0)
        );
        let bcos = spec(2, Elem::Byte, Some(Sim::Cosine));
        assert_eq!(score(&bcos, json!([3, 0]), json!([0, 2])), 0.5);
        let bl2 = spec(2, Elem::Byte, Some(Sim::L2Norm));
        assert_eq!(score(&bl2, json!([3, 0]), json!([0, 4])), 1.0 / 26.0);
        let bit = spec(16, Elem::Bit, Some(Sim::L2Norm));
        assert_eq!(score(&bit, json!([-1, 0]), json!("0f00")), 12.0 / 16.0);
        assert_eq!(score_threshold(&l2, Sim::L2Norm, 2.0), 0.2);
        assert_eq!(score_threshold(&cos, Sim::Cosine, 0.5), 0.75);
        assert_eq!(score_threshold(&bit, Sim::L2Norm, 4.0), 0.75);
    }

    #[test]
    fn values_are_read_in_every_form() {
        let bytes = |elem, width, v: J| match parse_raw(elem, width, &v) {
            Ok(Raw::B(b)) => Ok(b.iter().map(|x| *x as i8).collect::<Vec<i8>>()),
            Ok(Raw::F(_)) => Err("floats".to_string()),
            Err(e) => Err(e),
        };
        assert_eq!(bytes(Elem::Byte, Some(3), json!([1, -2, 127.0])), Ok(vec![1, -2, 127]));
        assert!(bytes(Elem::Byte, Some(3), json!([1.5, 0, 0])).is_err());
        assert!(bytes(Elem::Byte, Some(3), json!([128, 0, 0])).is_err());
        // hexadecimal when base64 does not give the expected length, base64 when it does
        assert_eq!(bytes(Elem::Byte, Some(3), json!("010203")), Ok(vec![1, 2, 3]));
        assert_eq!(bytes(Elem::Byte, Some(3), json!("0102")), Ok(vec![-45, 93, 54]));
        assert_eq!(bytes(Elem::Byte, Some(3), json!("AQID")), Ok(vec![1, 2, 3]));
        assert_eq!(bytes(Elem::Byte, Some(4), json!("AQIDBA")), Ok(vec![1, 2, 3, 4]));
        assert_eq!(bytes(Elem::Bit, Some(1), json!("0a")), Ok(vec![-47]));
        assert_eq!(bytes(Elem::Bit, Some(2), json!("0a0b")), Ok(vec![10, 11]));
        assert_eq!(bytes(Elem::Byte, None, json!("0102")), Ok(vec![-45, 93, 54]));
        assert!(bytes(Elem::Byte, Some(3), json!("0102030")).is_err());
        let floats = |width, v: J| match parse_raw(Elem::Float, width, &v) {
            Ok(Raw::F(f)) => Ok(f),
            Ok(Raw::B(_)) => Err("bytes".to_string()),
            Err(e) => Err(e),
        };
        assert_eq!(floats(Some(3), json!([1, 2.5, -3])), Ok(vec![1.0, 2.5, -3.0]));
        assert_eq!(floats(Some(3), json!("P4AAAEAAAABAQAAA")), Ok(vec![1.0, 2.0, 3.0]));
        assert_eq!(floats(Some(3), json!("P4BAAEBA")), Ok(vec![1.0, 2.0, 3.0]));
        assert!(floats(Some(3), json!("P4AAAEAAAAA=")).is_err());
        assert!(floats(Some(3), json!([1, "a", 3])).is_err());
        assert!(floats(Some(3), json!([1e39, 1, 1])).is_err());
        assert!(floats(Some(3), json!(1)).is_err());
    }

    #[test]
    fn floats_are_printed_as_java_prints_them() {
        for (x, want) in [
            (0.0, "0.0"),
            (1.5, "1.5"),
            (1e20, "1.0E20"),
            (-2.5e-7, "-2.5E-7"),
            (1e7, "1.0E7"),
            (9999999.0, "9999999.0"),
        ] {
            assert_eq!(float_text(x), want);
        }
    }

    #[test]
    fn similarities_constrain_the_length() {
        let stored = |s: &VecSpec, v: J| stored_form(s, parse_raw(s.elem, None, &v).unwrap(), |n| format!("dims {n}"));
        let cos = spec(3, Elem::Float, Some(Sim::Cosine));
        assert!(stored(&cos, json!([0, 0, 0])).is_err());
        assert_eq!(stored(&cos, json!([1, 2])), Err("dims 2".to_string()));
        // normalised with the length kept; a unit vector is stored as given
        let Ok(VecVal::F32 { v, mag }) = stored(&cos, json!([3, 0, 4])) else {
            panic!()
        };
        assert_eq!((&*v, mag), (&[0.6f32, 0.0, 0.8][..], 5.0));
        let Ok(VecVal::F32 { mag, .. }) = stored(&cos, json!([0.6, 0.8, 0.0])) else {
            panic!()
        };
        assert_eq!(mag, 1.0);
        let dp = spec(3, Elem::Float, Some(Sim::DotProduct));
        assert!(stored(&dp, json!([1, 2, 3])).is_err());
        assert!(stored(&dp, json!([0.6, 0.8, 0.001])).is_ok());
        assert!(stored(&spec(3, Elem::Float, Some(Sim::L2Norm)), json!([0, 0, 0])).is_ok());
        assert!(stored(&spec(3, Elem::Float, None), json!([0, 0, 0])).is_ok());
        assert!(stored(&spec(3, Elem::Byte, Some(Sim::Cosine)), json!([0, 0, 0])).is_err());
        assert!(stored(&spec(3, Elem::Byte, Some(Sim::DotProduct)), json!([0, 0, 0])).is_ok());
        // a cosine vector reads back as the normalised vector times its length, in single precision
        let v = json!([-2.813_929_6, 2.193_163_4, -0.163_505_46, 1.312_943_6, 2.272_876_7]);
        let back = rehydrate(&spec(5, Elem::Float, Some(Sim::Cosine)), &v).unwrap();
        assert_eq!(back[0], json!(-2.8139298));
        assert_eq!(back[3], json!(1.3129435));
        assert_eq!(
            rehydrate(&spec(3, Elem::Byte, None), &json!("01ff7f")),
            Some(json!([1, -1, 127]))
        );
    }

    #[test]
    fn mapping_definitions() {
        let parse = |v: J| parse_spec("x", &v).and_then(|s| printed("x", &s, v.as_object().unwrap()));
        let shown = |v: J| J::Object(parse(v).unwrap().into_iter().collect());
        assert_eq!(
            shown(json!({"type": "dense_vector"})),
            json!({"index": true, "similarity": "cosine"})
        );
        assert_eq!(
            shown(json!({"type": "dense_vector", "dims": 3})),
            json!({"dims": 3, "index": true, "similarity": "cosine",
                   "index_options": {"type": "int8_hnsw", "m": 16, "ef_construction": 100}})
        );
        assert_eq!(
            shown(json!({"type": "dense_vector", "dims": 384}))["index_options"],
            json!({"type": "bbq_hnsw", "m": 16, "ef_construction": 100, "rescore_vector": {"oversample": 3.0}})
        );
        assert_eq!(
            shown(json!({"type": "dense_vector", "dims": 8, "element_type": "bit"})),
            json!({"dims": 8, "element_type": "bit", "index": true, "similarity": "l2_norm"})
        );
        assert_eq!(
            shown(json!({"type": "dense_vector", "dims": 3, "index": "false"})),
            json!({"dims": 3, "index": false})
        );
        assert_eq!(
            shown(json!({"type": "dense_vector", "dims": 3, "index_options": {"type": "hnsw", "m": 4}}))
                ["index_options"],
            json!({"type": "hnsw", "m": 4, "ef_construction": 100})
        );
        for bad in [
            json!({"type": "dense_vector", "dims": 0}),
            json!({"type": "dense_vector", "dims": 4097}),
            json!({"type": "dense_vector", "dims": "3"}),
            json!({"type": "dense_vector", "dims": 12, "element_type": "bit"}),
            json!({"type": "dense_vector", "element_type": "double"}),
            json!({"type": "dense_vector", "similarity": "foo"}),
            json!({"type": "dense_vector", "index": false, "similarity": "cosine"}),
            json!({"type": "dense_vector", "element_type": "bit", "similarity": "cosine"}),
            json!({"type": "dense_vector", "index_options": {"m": 4}}),
            json!({"type": "dense_vector", "index_options": {"type": "foo"}}),
            json!({"type": "dense_vector", "dims": 3, "index_options": {"type": "int4_flat"}}),
            json!({"type": "dense_vector", "dims": 3, "index_options": {"type": "bbq_flat"}}),
            json!({"type": "dense_vector", "dims": 3, "index_options": {"type": "hnsw", "foo": 1}}),
            json!({"type": "dense_vector", "element_type": "byte", "index_options": {"type": "int8_hnsw"}}),
            json!({"type": "dense_vector", "dims": 3, "store": true}),
        ] {
            assert!(parse(bad.clone()).is_err(), "{bad}");
        }
    }

    /// A storage in memory, for the round trip of a `.vec` file.
    fn mem() -> Arc<dyn Storage> {
        Arc::new(rdb_format::storage::MemStorage::default())
    }

    #[test]
    fn vector_file_round_trip() {
        let st = mem();
        let mut w = VecWriter::new(&*st, "s/seg-1");
        // a sparse normalised float field, a dense byte field, a bit field
        let mut a = FieldBuf::new(3, Elem::Float, 2);
        a.push(
            1,
            &VecVal::F32 {
                v: vec![0.6, 0.8].into(),
                mag: 5.0,
            },
        );
        a.push(
            4,
            &VecVal::F32 {
                v: vec![1.0, 0.0].into(),
                mag: 1.0,
            },
        );
        let mut b = FieldBuf::new(5, Elem::Byte, 3);
        for row in 0..5u32 {
            b.push(row, &VecVal::Bytes(vec![row as u8, 0xff, 1].into()));
        }
        let mut c = FieldBuf::new(7, Elem::Bit, 1);
        c.push(2, &VecVal::Bytes(vec![0xa5].into()));
        // (a value of the wrong shape is left out)
        c.push(3, &VecVal::Bytes(vec![1, 2].into()));
        w.add(&a, 5).unwrap();
        w.add(&b, 5).unwrap();
        w.add(&c, 5).unwrap();
        w.add(&FieldBuf::new(9, Elem::Float, 2), 5).unwrap();
        let dirs = w.finish().unwrap();
        assert_eq!(
            dirs.iter()
                .map(|d| (d.col, d.count, d.dense, d.mags))
                .collect::<Vec<_>>(),
            vec![(3, 2, false, true), (5, 5, true, false), (7, 1, false, false)]
        );
        let a = read_col(&*st, "s/seg-1", &dirs[0]).unwrap();
        assert_eq!((a.ord(0), a.ord(1), a.ord(4), a.ord(5)), (None, Some(0), Some(1), None));
        assert_eq!((a.mag(0), a.mag(1), a.row(1)), (5.0, 1.0, 4));
        assert!(matches!(&a.data, VecData::F32(v) if v == &[0.6, 0.8, 1.0, 0.0]));
        let b = read_col(&*st, "s/seg-1", &dirs[1]).unwrap();
        assert_eq!((b.ord(4), b.ord(5), b.row(3)), (Some(4), None, 3));
        assert!(matches!(&b.data, VecData::I8(v) if v[3..6] == [1, -1, 1]));
        let c = read_col(&*st, "s/seg-1", &dirs[2]).unwrap();
        assert!(matches!(&c.data, VecData::Bits(v) if v == &[0xa5]));
        // a directory that does not fit the file is refused
        let mut wrong = dirs[1].clone();
        wrong.count += 1;
        assert!(read_col(&*st, "s/seg-1", &wrong).is_err());
    }

    #[test]
    fn top_k_keeps_the_best_and_the_earliest_of_equals() {
        let mut top = TopK::new(2);
        for (score, doc) in [(0.5, 0), (0.9, 1), (0.9, 2), (0.7, 3), (0.9, 4)] {
            top.offer(score, doc, 0, doc as u32);
        }
        let mut docs: Vec<i64> = top.heap.into_iter().map(|w| w.doc).collect();
        docs.sort_unstable();
        assert_eq!(docs, vec![1, 2]);
    }

    #[test]
    fn fast_script_functions_sum_row_by_row() {
        // every row's sums taken element by element as `ScriptVec::call` takes them, whatever the batching
        let mut x = 11u64;
        let mut r = || {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 40) as f32 / (1u64 << 24) as f32) - 0.5
        };
        for w in [1usize, 3, 4, 7, 8, 96, 97] {
            let count = 37;
            let data: Vec<f32> = (0..count * w).map(|_| r()).collect();
            let mags: Vec<f32> = (0..count).map(|_| r() + 1.0).collect();
            let q: Vec<f64> = (0..w).map(|_| r() as f64).collect();
            for scaled in [false, true] {
                let col = Arc::new(VecCol {
                    width: w,
                    count,
                    data: VecData::F32(data.clone()),
                    rows: None,
                    mags: scaled.then(|| mags.clone()),
                });
                for func in [VecFn::Dot, VecFn::Cosine, VecFn::L1, VecFn::L2] {
                    let f = FastVec::new(func, &q, col.clone()).unwrap();
                    let rows: Vec<u32> = (0..count as u32).rev().collect();
                    let mut ok = vec![true; rows.len()];
                    let got = f.many(&rows, &mut ok);
                    let qf: Vec<f32> = q.iter().map(|v| *v as f32).collect();
                    let of = unit(&qf);
                    for (row, g) in rows.iter().zip(&got) {
                        let o = *row as usize;
                        let el = |i: usize| match scaled {
                            true => data[o * w + i] * mags[o],
                            false => data[o * w + i],
                        };
                        let want = match func {
                            VecFn::Dot => (0..w).fold(0f32, |s, i| s + qf[i] * el(i)) as f64,
                            VecFn::Cosine => {
                                let ab = (0..w).fold(0f32, |s, i| s + of[i] * el(i));
                                let bb = (0..w).fold(0f32, |s, i| s + el(i) * el(i));
                                ab as f64 / ((bb as f64).sqrt() as f32) as f64
                            }
                            VecFn::L1 => (0..w).fold(0f64, |s, i| s + (qf[i] - el(i)).abs() as f64),
                            _ => ((0..w).fold(0f32, |s, i| {
                                let d = qf[i] - el(i);
                                s + d * d
                            }) as f64)
                                .sqrt(),
                        };
                        assert_eq!(g.to_bits(), want.to_bits(), "{func:?} w {w} scaled {scaled} row {row}");
                    }
                }
            }
        }
    }

    /// A `knn` section with a `query`: the nearest documents scored by the scorers of `exec::wand` (their rows
    /// and scores given in advance) next to the query's give the hits, scores and totals of the legacy
    /// evaluation, over several shards and segments, with deleted documents.
    #[test]
    fn knn_with_a_query_scores_as_the_legacy_evaluation() {
        use crate::oracle::{http, server};
        let s = server();
        let body = json!({"settings": {"number_of_shards": 2},
            "mappings": {"properties": {"v": {"type": "dense_vector", "dims": 4, "similarity": "l2_norm"},
                "tag": {"type": "keyword"}, "t": {"type": "text"}}}});
        let (st, r) = http(&s, "PUT", "/kq", body.to_string().as_bytes());
        assert_eq!(st, 200, "{r}");
        for part in 0..3u32 {
            let mut bulk = String::new();
            for i in part * 300..(part + 1) * 300 {
                bulk.push_str(&format!("{{\"index\":{{\"_id\":\"{i}\"}}}}\n"));
                let v: Vec<f32> = (0..4).map(|d| ((i * 7 + d * 13) % 101) as f32 / 10.0).collect();
                let doc = json!({"v": v, "tag": format!("t{}", i % 7), "t": format!("w{} w{}", i % 5, i % 11)});
                bulk.push_str(&doc.to_string());
                bulk.push('\n');
            }
            let (st, r) = http(&s, "POST", "/kq/_bulk?refresh=true", bulk.as_bytes());
            assert_eq!(st, 200, "{r}");
        }
        let (st, r) = http(
            &s,
            "POST",
            "/kq/_delete_by_query?refresh=true",
            br#"{"query":{"term":{"tag":"t3"}}}"#,
        );
        assert_eq!(st, 200, "{r}");
        let knn = json!({"field": "v", "query_vector": [1.0, 2.5, 0.5, 7.0], "k": 25, "num_candidates": 60});
        // the `knn` query inside a `bool`, next to other queries
        for query in [
            json!({"bool": {"should": [{"knn": knn}, {"term": {"tag": "t2"}}]}}),
            json!({"bool": {"should": [{"knn": {"field": "v", "query_vector": [3.0, 1.0, 9.0, 2.0], "k": 15,
                "num_candidates": 40, "boost": 2.5, "filter": {"term": {"tag": "t4"}}}}, {"match": {"t": "w1"}}]}}),
            json!({"bool": {"must": [{"match": {"t": "w6"}}], "should": [{"knn": knn}]}}),
        ] {
            for size in [3, 10, 40] {
                let body = json!({"query": query, "size": size, "_source": false});
                let b = body.to_string();
                let (st, new) = http(&s, "POST", "/kq/_search", b.as_bytes());
                assert_eq!(st, 200, "{new}");
                let (_, old) = crate::exec::with_legacy(true, || http(&s, "POST", "/kq/_search", b.as_bytes()));
                assert_eq!(new["hits"], old["hits"], "{body}");
                assert!(new["hits"]["hits"].as_array().is_some_and(|h| !h.is_empty()), "{body}");
            }
        }
        for query in [
            json!({"term": {"tag": {"value": "t2", "boost": 0.1}}}),
            json!({"match": {"t": "w3 w7"}}),
            json!({"bool": {"should": [{"term": {"tag": "t1"}}, {"match": {"t": "w4"}}]}}),
            json!({"bool": {"must": [{"match": {"t": "w2"}}], "filter": [{"term": {"tag": "t5"}}]}}),
        ] {
            for size in [3, 10, 40] {
                let body = json!({"knn": knn, "query": query, "size": size, "_source": false});
                let b = body.to_string();
                let (st, new) = http(&s, "POST", "/kq/_search", b.as_bytes());
                assert_eq!(st, 200, "{new}");
                let (_, old) = crate::exec::with_legacy(true, || http(&s, "POST", "/kq/_search", b.as_bytes()));
                assert_eq!(new["hits"], old["hits"], "{body}");
                assert!(new["hits"]["hits"].as_array().is_some_and(|h| !h.is_empty()), "{body}");
            }
        }
    }

    #[test]
    fn scan_follows_the_filter() {
        let col = VecCol {
            width: 1,
            count: 40,
            data: VecData::F32((0..40).map(|i| i as f32).collect()),
            rows: Some((0..40).map(|i| i * 2).collect()),
            mags: None,
        };
        let l2 = spec(1, Elem::Float, Some(Sim::L2Norm));
        let q = QueryVec::new(&l2, &json!([10])).unwrap();
        let run = |allowed: Option<&RoaringBitmap>| {
            let mut out = Vec::new();
            scan_scores(&col, &l2, Sim::L2Norm, &q, allowed, |row, s| {
                if s == 1.0 {
                    out.push(row)
                }
            });
            out
        };
        assert_eq!(run(None), vec![20]);
        // few rows allowed (followed row by row) and many (scanned)
        let few: RoaringBitmap = [3, 20, 21].into_iter().collect();
        assert_eq!(run(Some(&few)), vec![20]);
        let many: RoaringBitmap = (0..80).filter(|r| *r != 20).collect();
        assert_eq!(run(Some(&many)), Vec::<u32>::new());
        let many: RoaringBitmap = (0..80).collect();
        assert_eq!(run(Some(&many)), vec![20]);
    }

    #[test]
    fn knn_clauses_are_validated() {
        let top = |v: J| parse_section(&v, 10, false).map(|s| s.map(|s| s.clauses[0].0.k));
        assert_eq!(top(json!({"field": "f", "query_vector": [1]})).unwrap(), Some(Some(10)));
        assert_eq!(top(json!([])).unwrap(), None);
        for bad in [
            json!({"field": "f"}),
            json!({"query_vector": [1]}),
            json!({"field": "f", "query_vector": [1], "k": 0}),
            json!({"field": "f", "query_vector": [1], "k": 3, "num_candidates": 2}),
            json!({"field": "f", "query_vector": [1], "num_candidates": 5}),
            json!({"field": "f", "query_vector": [1], "num_candidates": 10001}),
            json!({"field": "f", "query_vector": [1], "foo": 1}),
        ] {
            assert!(top(bad.clone()).is_err(), "{bad}");
        }
        assert!(parse_knn(
            &json!({"field": "f", "query_vector": [1], "k": 3, "num_candidates": 2}),
            false
        )
        .is_err());
        assert!(parse_knn(&json!({"field": "f", "query_vector": [1], "num_candidates": 5}), false).is_ok());
        assert!(parse_knn(&json!({"field": "f", "query_vector": [1], "inner_hits": {}}), false).is_err());
    }
}
