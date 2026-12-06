//! The `dense_vector` field type and k-nearest-neighbour search.
//!
//! Vectors of a segment live in its `.vec` file: per field one contiguous array of the vectors the segment
//! has, in row order (`f32` little-endian, or bytes), preceded by the rows that have a vector when not every
//! row does. The directory of the file is part of the segment meta. A field also has an ordinary column that
//! marks the rows with a vector, so `exists` and merges treat it like any other field.
//!
//! Search is exact: a query scores every vector of the shard that passes the filter (one pass over the
//! contiguous array, no allocation per document) and keeps the best `k`. Elasticsearch searches an HNSW graph,
//! which is approximate; with enough candidates both return the same documents. Scores follow Lucene: float
//! arithmetic, the same transformation of a similarity into a `_score`.
//!
//! `cosine` float vectors are stored normalised with their length, as Elasticsearch does, and read back as
//! the product of the two — which is also what `fields` and a rehydrated `_source` print.
use crate::error::{EsError, EsResult};
use crate::index::{Index, ParsedDoc, SegState, Val};
use crate::mapping::{FType, FieldDef};
use crate::query::{Res, ShardCtx, Q};
use crate::search::{SearchReq, ShardExec, SourceFilter};
use cdb_format::storage::Storage;
use roaring::RoaringBitmap;
use serde_json::{json, Map, Value as J};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// Largest `dims` of a float or byte vector, and of a bit vector.
const MAX_DIMS: u32 = 4096;
const MAX_BIT_DIMS: u32 = 4096 * 8;
/// How far the squared length of a vector may be from 1 to count as a unit vector.
const UNIT_EPS: f32 = 1e-3;
/// `num_candidates` limit of a kNN search.
const MAX_CANDIDATES: usize = 10_000;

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
    match v {
        J::String(s) => s.clone(),
        other => other.to_string(),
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
    if over != 0.0 && !(1.0..=10.0).contains(&over) {
        return Err(EsError::mapper_parsing(
            "Failed to parse mapping: Invalid oversample value. Must be either 0 or between 1 and 10",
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
fn printed(path: &str, spec: &VecSpec, o: &Map<String, J>) -> EsResult<std::collections::BTreeMap<String, J>> {
    let mut extra = std::collections::BTreeMap::new();
    for (k, x) in o {
        match k.as_str() {
            "type" | "dims" | "element_type" | "index" | "similarity" | "index_options" => {}
            "meta" => {
                extra.insert(k.clone(), x.clone());
            }
            "fields" | "copy_to" => {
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

pub fn no_multifield(name: &str) -> EsError {
    EsError::mapper_parsing(format!(
        "Failed to parse mapping: Field [{name}] of type [dense_vector] can't be used in multifields"
    ))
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
            Raw::F(v) => v.iter().take(5).map(|x| format!("{x:?}")).collect(),
            Raw::B(v) => v.iter().take(5).map(|x| (*x as i8).to_string()).collect(),
        };
        let more = if self.len() > 5 { ", ..." } else { "" };
        format!("[{}{more}]", items.join(", "))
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

fn token_name(v: &J) -> &'static str {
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
            let bytes = base64(s).ok_or_else(|| format!("Failed to parse object: illegal base64 value [{s}]"))?;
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
            Ok(Raw::F(if half {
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
            }))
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
                    .ok_or_else(|| format!("not a hexadecimal digit in [{s}]")),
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
        let mut m = index
            .mapping
            .write()
            .map_err(|_| EsError::new(500, "exception", "mapping lock"))?;
        if let Some(def) = m.fields.get_mut(&f.path) {
            if matches!(&def.ty, FType::DenseVector(s) if s.dims == 0) {
                set_dims(def, (raw.len() * bits) as u32)?;
            }
            if let FType::DenseVector(s) = &def.ty {
                spec = std::borrow::Cow::Owned(s.clone());
            }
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

fn f32_json(x: f32) -> J {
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

/// The value at a field path of `_source`, whichever way the path is spelled (nested objects, dotted keys,
/// single objects wrapped in arrays). The value itself is not descended into.
fn source_value<'a>(v: &'a J, path: &str) -> Option<&'a J> {
    match v {
        J::Object(o) => {
            if let Some(x) = o.get(path) {
                return Some(x);
            }
            path.match_indices('.')
                .find_map(|(i, _)| source_value(o.get(&path[..i])?, &path[i + 1..]))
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
            for (i, _) in path.match_indices('.') {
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
    if kept_in_source && exclude != Some(true) {
        return Ok(None);
    }
    let fields: Vec<(&FieldDef, &VecSpec)> = mapping
        .fields
        .values()
        .filter_map(|f| match &f.ty {
            FType::DenseVector(spec) if f.alias_of.is_none() => Some((f, spec)),
            _ => None,
        })
        .collect();
    if fields.is_empty() {
        return Ok(None);
    }
    let mut src: J = serde_json::from_slice(raw).map_err(|e| EsError::new(500, "exception", e.to_string()))?;
    let includes: &[String] = match filter {
        SourceFilter::Filter { includes, .. } => includes,
        _ => &[],
    };
    for (f, spec) in fields {
        let named = includes
            .iter()
            .any(|p| crate::util::wildcard(p, &f.path) || f.path.starts_with(&format!("{p}.")));
        let strip = exclude.unwrap_or(true) && !named;
        // a vector that is not indexed, or of an index that keeps vectors, is in `_source` as written
        let as_written = kept_in_source || spec.sim.is_none();
        edit_source(&mut src, &f.path, &mut |o, key| {
            let value = if strip || as_written {
                None
            } else {
                o.get(key).and_then(|v| rehydrate(spec, v))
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
    w: Option<Box<dyn cdb_format::storage::StorageWrite>>,
    pos: u64,
    dirs: Vec<VecDir>,
}

impl<'a> VecWriter<'a> {
    fn new(storage: &'a dyn Storage, base: &str) -> VecWriter<'a> {
        VecWriter {
            storage,
            path: format!("{base}.vec"),
            w: None,
            pos: 0,
            dirs: Vec::new(),
        }
    }

    fn add(&mut self, buf: FieldBuf, seg_rows: usize) -> EsResult<()> {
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
        let mut put = |bytes: &mut dyn Iterator<Item = [u8; 4]>, pos: &mut u64| -> EsResult<()> {
            for b in bytes {
                chunk.extend_from_slice(&b);
                if chunk.len() >= 1 << 16 {
                    w.write_all(&chunk)?;
                    *pos += chunk.len() as u64;
                    chunk.clear();
                }
            }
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
        w.write_all(&buf.bytes)?;
        self.pos += buf.bytes.len() as u64;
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

    fn finish(self) -> EsResult<Vec<VecDir>> {
        if let Some(w) = self.w {
            w.finish()?;
        }
        Ok(self.dirs)
    }
}

/// Writes the vectors of a segment built from documents. `fields` — per vector field its column, element
/// type and the values of the rows.
pub fn write_built(
    storage: &dyn Storage,
    base: &str,
    rows: usize,
    fields: &[(&FieldDef, &Vec<Option<&Val>>)],
) -> EsResult<Vec<VecDir>> {
    let mut w = VecWriter::new(storage, base);
    for (def, vals) in fields {
        let FType::DenseVector(spec) = &def.ty else { continue };
        // (the shape of the first vector stands in for dimensions the mapping copy does not have yet)
        let width = match vals.iter().flatten().find_map(|v| match v {
            Val::Vector(x) => Some(x),
            _ => None,
        }) {
            Some(first) => match &**first {
                VecVal::F32 { v, .. } => v.len(),
                VecVal::Bytes(b) => b.len(),
            },
            None => continue,
        };
        let mut buf = FieldBuf::new(def.col, spec.elem, width);
        for (row, v) in vals.iter().enumerate() {
            if let Some(Val::Vector(x)) = v {
                buf.push(row as u32, x);
            }
        }
        w.add(buf, rows)?;
    }
    w.finish()
}

/// Writes the vectors of a merged segment: `rows` — (input segment, row) of every row of the new one.
pub fn write_merged(
    storage: &dyn Storage,
    base: &str,
    segs: &[SegState],
    rows: &[(u32, u32)],
    cols: &[u32],
) -> EsResult<Vec<VecDir>> {
    let mut w = VecWriter::new(storage, base);
    for &col in cols {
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
        for (row, &(si, r)) in rows.iter().enumerate() {
            let Some(c) = &inputs[si as usize] else { continue };
            let Some(ord) = c.ord(r) else { continue };
            if c.width != width {
                continue;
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
        w.add(buf, rows.len())?;
    }
    w.finish()
}

/// Reads the vectors of one field of a segment.
pub fn read_col(storage: &dyn Storage, base: &str, d: &VecDir) -> EsResult<VecCol> {
    let corrupt = || EsError::new(500, "corrupt_index_exception", format!("vector file [{base}.vec]"));
    let raw = storage.read_at(&format!("{base}.vec"), d.off, d.len as usize)?;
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

#[inline]
pub fn dot_i8(a: &[i8], b: &[i8]) -> i32 {
    a.iter().zip(b).map(|(x, y)| *x as i32 * *y as i32).sum()
}

#[inline]
pub fn square_distance_i8(a: &[i8], b: &[i8]) -> i32 {
    a.iter()
        .zip(b)
        .map(|(x, y)| {
            let d = *x as i32 - *y as i32;
            d * d
        })
        .sum()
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
                Err(_) => return Err(format!("failed to parse the query vector [{s}]")),
            },
            (_, other) => return Err(format!("[query_vector] must be an array or a string, found [{other}]")),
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
    #[inline]
    fn offer(&mut self, score: f32, doc: i64, seg: usize, row: u32) {
        let cand = Worst { score, doc, seg, row };
        if self.heap.len() < self.k {
            self.heap.push(cand);
        } else if let Some(mut top) = self.heap.peek_mut() {
            if cand < *top {
                *top = cand;
            }
        }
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
            for row in rows {
                if let Some(ord) = col.ord(row) {
                    emit(row, score(ord));
                }
            }
        }
        Some(rows) => {
            for ord in 0..col.count {
                let row = col.row(ord);
                if rows.contains(row) {
                    emit(row, score(ord));
                }
            }
        }
        None => {
            for ord in 0..col.count {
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

// ------------------------------------------------------------------ kNN query

/// A `knn` clause: of the query DSL, or of the top-level `knn` section of a search.
#[derive(Debug)]
pub struct KnnQ {
    pub field: String,
    /// `query_vector` as given: read against the field of each index
    pub vector: J,
    pub k: Option<usize>,
    pub num_candidates: Option<usize>,
    pub filter: Vec<Q>,
    /// the least similarity (in the terms of the field's similarity) a document must have
    pub similarity: Option<f32>,
    pub boost: f32,
    /// set when the search is profiled: the number of vectors scored, by segment (see `KnnDocs`)
    pub scored: Option<Arc<Mutex<HashMap<usize, u64>>>>,
}

/// The nearest documents of a shard to a `knn` clause, per segment: rows ascending, and their scores.
#[derive(Default)]
pub struct ShardHits {
    segs: Vec<(Vec<u32>, Vec<f32>)>,
}

/// kNN state of a shard query: the number of hits the request asks for (the default `k` of a `knn` query)
/// and the clauses already evaluated — a clause is evaluated once per shard, not once per segment.
pub struct KnnCtx {
    pub k: usize,
    hits: Mutex<HashMap<usize, Arc<ShardHits>>>,
}

impl Default for KnnCtx {
    fn default() -> Self {
        KnnCtx {
            k: 10,
            hits: Mutex::new(HashMap::new()),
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
        num_candidates: None,
        filter: Vec::new(),
        similarity: None,
        boost: 1.0,
        scored: None,
    };
    let mut name = None;
    let count = |k: &str, x: &J| -> EsResult<usize> {
        match x.as_i64() {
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
            "similarity" => {
                q.similarity = Some(
                    x.as_f64()
                        .ok_or_else(|| EsError::x_content("[knn] failed to parse field [similarity]"))?
                        as f32,
                )
            }
            "boost" => {
                q.boost = x
                    .as_f64()
                    // (a negative boost of a section is found when the section runs)
                    .filter(|b| top || *b >= 0.0)
                    .ok_or_else(|| EsError::x_content("[knn] failed to parse field [boost]"))?
                    as f32
            }
            "_name" => name = x.as_str().map(String::from),
            // every vector is scored exactly: there is nothing to score again
            "rescore_vector" => {
                rescore_option(x).map_err(|e| EsError::illegal(e.reason))?;
            }
            // (without nested fields a nearest document has no inner hits)
            "inner_hits" if top => {}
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
    if let (Some(k), Some(c)) = (k, candidates) {
        if c < k {
            return Err(EsError::illegal("[num_candidates] cannot be less than [k]"));
        }
    }
    Ok(())
}

/// The nearest documents of the shard to the clause (evaluated on the first call).
fn shard_hits(ctx: &ShardCtx<'_>, q: &KnnQ) -> EsResult<Arc<ShardHits>> {
    let key = q as *const KnnQ as usize;
    let cached = ctx.knn.hits.lock().ok().and_then(|m| m.get(&key).cloned());
    if let Some(h) = cached {
        return Ok(h);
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
    let qv = QueryVec::new(spec, &q.vector).map_err(query_error)?;
    let k = match (q.k, q.num_candidates) {
        _ if spec.flat => usize::MAX,
        (Some(k), _) => k,
        (None, Some(c)) => c.min(ctx.knn.k),
        (None, None) => ctx.knn.k,
    };
    if k == 0 {
        return Ok(out);
    }
    let threshold = q.similarity.map(|s| score_threshold(spec, sim, s));
    let mut top = TopK {
        k,
        heap: std::collections::BinaryHeap::with_capacity(k.min(1 << 16) + 1),
    };
    let mut base = 0i64;
    for (si, st) in segs.iter().enumerate() {
        if let Some(col) = st.seg.vector_col(f.col)? {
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
            let mut scored = 0u64;
            scan_scores(&col, spec, sim, &qv, allowed.as_ref(), |row, score| {
                scored += 1;
                if threshold.is_none_or(|t| score >= t) {
                    top.offer(score, base + row as i64, si, row);
                }
            });
            if let Some(Ok(mut counts)) = q.scored.as_ref().map(|c| c.lock()) {
                *counts.entry(Arc::as_ptr(&st.seg) as usize).or_default() += scored;
            }
        }
        base += st.seg.rows as i64;
    }
    let mut found = top.heap.into_vec();
    found.sort_unstable_by_key(|w| (w.seg, w.row));
    for w in found {
        out.segs[w.seg].0.push(w.row);
        out.segs[w.seg].1.push(w.score);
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

#[cold]
#[inline(never)]
pub fn eval_docs(d: &KnnDocs, st: &SegState, need: bool) -> Res {
    seg_res(d.segs.get(&(Arc::as_ptr(&st.seg) as usize)), st.seg.rows, 1.0, need)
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
    for item in items {
        let (mut q, name) = parse_knn(item, true)?;
        let k = q.k.unwrap_or(size);
        if k == 0 {
            return Err(EsError::illegal("[k] must be greater than 0"));
        }
        check_candidates(Some(k), q.num_candidates)?;
        q.k = Some(k);
        clauses.push((Arc::new(q), name));
    }
    Ok((!clauses.is_empty()).then(|| Arc::new(KnnSearch { clauses, with_query })))
}

/// A `retriever` as the `query` and the `knn` section it stands for. Only the two plain retrievers exist
/// here; the ones that combine result lists are refused.
pub fn parse_retriever(r: &J, request: &Map<String, J>) -> EsResult<(Option<J>, Option<J>)> {
    for other in [
        "query",
        "knn",
        "search_after",
        "terminate_after",
        "sort",
        "rescore",
        "min_score",
    ] {
        if request.contains_key(other) {
            return Err(EsError::new(
                400,
                "action_request_validation_exception",
                format!("Validation Failed: 1: cannot specify [retriever] and [{other}];"),
            ));
        }
    }
    let o = r
        .as_object()
        .filter(|o| o.len() == 1)
        .ok_or_else(|| EsError::x_content("[retriever] must be an object with one retriever"))?;
    let (kind, body) = o.iter().next().map(|(k, v)| (k.as_str(), v)).unwrap_or(("", &J::Null));
    match kind {
        "standard" => {
            let body = body
                .as_object()
                .ok_or_else(|| EsError::x_content("[standard] retriever must be an object"))?;
            if let Some(k) = body.keys().find(|k| !matches!(k.as_str(), "query" | "filter")) {
                return Err(EsError::unsupported(format!("[{k}] of a [standard] retriever")));
            }
            let query = body.get("query").cloned().unwrap_or(json!({"match_all": {}}));
            Ok((
                Some(match body.get("filter") {
                    Some(f) => json!({"bool": {"must": [query], "filter": f}}),
                    None => query,
                }),
                None,
            ))
        }
        "knn" => Ok((None, Some(body.clone()))),
        other => Err(EsError::unsupported(format!("retriever [{other}]"))),
    }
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
    // of a profiled search: per clause, the first pass's answer and the vectors it scored by segment
    let mut profiles = Vec::new();
    for (clause, name) in &knn.clauses {
        if clause.boost < 0.0 {
            return Err(EsError::illegal("negative [boost] are not allowed in [knn]"));
        }
        let k = clause.k.unwrap_or(req.size);
        let mut first = SearchReq::parse(&json!({"size": k, "_source": false, "track_total_hits": false}), &[])?;
        let scored = req.profile.then(|| Arc::new(Mutex::new(HashMap::new())));
        first.query = Q::Knn(match &scored {
            None => clause.clone(),
            Some(_) => Arc::new(KnnQ {
                field: clause.field.clone(),
                vector: clause.vector.clone(),
                k: clause.k,
                num_candidates: clause.num_candidates,
                filter: clause.filter.clone(),
                similarity: clause.similarity,
                boost: clause.boost,
                scored: scored.clone(),
            }),
        });
        first.profile = req.profile;
        first.deadline = req.deadline;
        first.indices_boost = req.indices_boost.clone();
        let (first_out, nearest) = crate::search::search_with(exec, &first, pool, allow_partial)?;
        if let Some(scored) = scored {
            profiles.push((clause.clone(), first_out, scored));
        }
        let mut docs = KnnDocs::default();
        for c in &nearest {
            let seg = exec.seg_key(c.shard_idx, c.seg).ok_or_else(unsupported)?;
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
    let (mut out, page) = crate::search::search_with(exec, &second, pool, allow_partial)?;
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
                    query["type"] = json!("ExactKnnQuery");
                    query["description"] = json!(format!("exact scan of the vectors of [{}]", clause.field));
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
    x.to_string().parse().unwrap_or(x as f64)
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
                        let (mut ab, mut aa, mut bb) = (0f32, 0f32, 0f32);
                        for (a, b) in pairs {
                            ab += a * b;
                            aa += a * a;
                            bb += b * b;
                        }
                        (ab as f64) / ((aa as f64).sqrt() * (bb as f64).sqrt())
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
                    S::Str(s) => qb = hex(s).map_err(|_| script_error(format!("failed to parse hex string [{s}]")))?,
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
                        (ab as f32 / ((aa as f64).sqrt() as f32 * (bb as f64).sqrt() as f32)) as f64
                    }
                    VecFn::L1 => pairs.map(|(a, b)| (a - b).abs()).sum::<i32>() as f64,
                    VecFn::L2 => (pairs.map(|(a, b)| (a - b) * (a - b)).sum::<i32>() as f64).sqrt(),
                    VecFn::Hamming => ham,
                })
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
        Arc::new(cdb_format::storage::MemStorage::default())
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
        w.add(a, 5).unwrap();
        w.add(b, 5).unwrap();
        w.add(c, 5).unwrap();
        w.add(FieldBuf::new(9, Elem::Float, 2), 5).unwrap();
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
        let mut top = TopK {
            k: 2,
            heap: Default::default(),
        };
        for (score, doc) in [(0.5, 0), (0.9, 1), (0.9, 2), (0.7, 3), (0.9, 4)] {
            top.offer(score, doc, 0, doc as u32);
        }
        let mut docs: Vec<i64> = top.heap.into_iter().map(|w| w.doc).collect();
        docs.sort_unstable();
        assert_eq!(docs, vec![1, 2]);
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
